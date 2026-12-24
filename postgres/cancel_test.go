package postgres

import (
	"context"
	"database/sql"
	"database/sql/driver"
	"errors"
	"fmt"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/concertalis/persistence"
	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/stdlib"
)

const cancelLongQuerySQL = "WITH RECURSIVE numbers(n) AS (SELECT 1 UNION ALL SELECT n + 1 FROM numbers WHERE n < 1000000000) SELECT COUNT(*) FROM numbers"

type sliceCancelCause []string

func (c sliceCancelCause) Error() string { return strings.Join([]string(c), ",") }

type boxCancelCause struct{ v any }

func (c boxCancelCause) Error() string { return fmt.Sprint(c.v) }

type cancelCauseCase struct {
	cause error
	name  string
}

func cancelCauseCases() []cancelCauseCase {
	return []cancelCauseCase{
		{name: "plain", cause: errors.New("cancel-cause-marker")},
		{name: "slice", cause: sliceCancelCause{"cancel-cause-marker"}},
		{name: "box", cause: boxCancelCause{v: []string{"cancel-cause-marker"}}},
	}
}

func assertPostgresCancellationError(t *testing.T, err error, ctx context.Context, tc cancelCauseCase) {
	t.Helper()
	if err == nil {
		t.Fatal("error is nil, want cancellation error")
	}
	if ctx.Err() == nil {
		t.Fatal("context is not done")
	}
	if !errors.Is(err, ctx.Err()) {
		t.Errorf("error %v does not satisfy errors.Is(err, ctx.Err() = %v)", err, ctx.Err())
	}
	switch tc.name {
	case "slice":
		if _, ok := errors.AsType[sliceCancelCause](err); !ok {
			t.Errorf("error %v does not satisfy errors.As for slice cause", err)
		}
	case "box":
		if _, ok := errors.AsType[boxCancelCause](err); !ok {
			t.Errorf("error %v does not satisfy errors.As for boxed cause", err)
		}
	default:
		if !errors.Is(err, tc.cause) {
			t.Errorf("error %v does not satisfy errors.Is(err, cause)", err)
		}
	}
	if got := strings.Count(err.Error(), "cancel-cause-marker"); got != 1 {
		t.Errorf("cause appears %d times in %q, want once", got, err.Error())
	}
	if got := strings.Count(err.Error(), ctx.Err().Error()); got != 1 {
		t.Errorf("context error appears %d times in %q, want once", got, err.Error())
	}
}

func insertCancelItem(ctx context.Context, tx *persistence.Tx, id int) error {
	_, err := tx.ExecContext(ctx, fmt.Sprintf("INSERT INTO pg_cancel_items (id, value) VALUES (%d, %d)", id, id))
	return err
}

func assertPostgresRowsRolledBackAndUsable(t *testing.T, db *sql.DB, runner *persistence.Runner) {
	t.Helper()
	if count := countRows(t, db, "pg_cancel_items"); count != 0 {
		t.Errorf("rows after cancellation = %d, want 0", count)
	}
	err := runner.Run(context.Background(), sql.TxOptions{}, func(ctx context.Context, tx *persistence.Tx) error {
		return insertCancelItem(ctx, tx, 7)
	})
	if err != nil {
		t.Fatalf("next Run on the same database: %v", err)
	}
	if count := countRows(t, db, "pg_cancel_items"); count != 1 {
		t.Errorf("rows after next Run = %d, want 1", count)
	}
}

func TestCancellationCausesReportContextOnceOnEveryPath(t *testing.T) {
	dsn := requirePostgres(t)
	for _, tc := range cancelCauseCases() {
		t.Run(tc.name, func(t *testing.T) {
			t.Run("before_start", func(t *testing.T) {
				db := openTestDB(t, dsn)
				resetTable(t, db, "pg_cancel_items")
				runner, err := persistence.NewRunner(db, Dialect())
				if err != nil {
					t.Fatalf("NewRunner: %v", err)
				}
				ctx, cancel := context.WithCancelCause(context.Background())
				cancel(tc.cause)
				err = runner.Run(ctx, sql.TxOptions{}, func(context.Context, *persistence.Tx) error {
					t.Error("callback ran after cancellation before start")
					return nil
				})
				assertPostgresCancellationError(t, err, ctx, tc)
				assertPostgresRowsRolledBackAndUsable(t, db, runner)
			})

			t.Run("during_statement", func(t *testing.T) {
				db := openTestDB(t, dsn)
				resetTable(t, db, "pg_cancel_items")
				runner, err := persistence.NewRunner(db, Dialect())
				if err != nil {
					t.Fatalf("NewRunner: %v", err)
				}
				ctx, cancel := context.WithCancelCause(context.Background())
				started := make(chan struct{})
				go func() {
					<-started
					time.Sleep(20 * time.Millisecond)
					cancel(tc.cause)
				}()
				var queryErr error
				err = runner.Run(ctx, sql.TxOptions{}, func(callbackCtx context.Context, tx *persistence.Tx) error {
					close(started)
					var count int
					queryErr = tx.QueryRowContext(callbackCtx, cancelLongQuerySQL).Scan(&count)
					return queryErr
				})
				assertPostgresCancellationError(t, err, ctx, tc)
				if queryErr != nil && !errors.Is(queryErr, ctx.Err()) && !errors.Is(err, queryErr) {
					t.Errorf("error %v does not contain driver error %v", err, queryErr)
				}
				assertPostgresRowsRolledBackAndUsable(t, db, runner)
			})

			t.Run("in_savepoint", func(t *testing.T) {
				db := openTestDB(t, dsn)
				resetTable(t, db, "pg_cancel_items")
				runner, err := persistence.NewRunner(db, Dialect())
				if err != nil {
					t.Fatalf("NewRunner: %v", err)
				}
				ctx, cancel := context.WithCancelCause(context.Background())
				var saveErr error
				err = runner.Run(ctx, sql.TxOptions{}, func(callbackCtx context.Context, tx *persistence.Tx) error {
					saveErr = tx.Savepoint(callbackCtx, func(innerCtx context.Context, inner *persistence.Tx) error {
						cancel(tc.cause)
						return insertCancelItem(innerCtx, inner, 1)
					})
					return saveErr
				})
				assertPostgresCancellationError(t, saveErr, ctx, tc)
				assertPostgresCancellationError(t, err, ctx, tc)
				assertPostgresRowsRolledBackAndUsable(t, db, runner)
			})

			t.Run("in_nested_savepoint", func(t *testing.T) {
				db := openTestDB(t, dsn)
				resetTable(t, db, "pg_cancel_items")
				runner, err := persistence.NewRunner(db, Dialect())
				if err != nil {
					t.Fatalf("NewRunner: %v", err)
				}
				ctx, cancel := context.WithCancelCause(context.Background())
				var outerErr, innerErr error
				err = runner.Run(ctx, sql.TxOptions{}, func(callbackCtx context.Context, tx *persistence.Tx) error {
					outerErr = tx.Savepoint(callbackCtx, func(outerCtx context.Context, outer *persistence.Tx) error {
						innerErr = outer.Savepoint(outerCtx, func(innerCtx context.Context, inner *persistence.Tx) error {
							cancel(tc.cause)
							return insertCancelItem(innerCtx, inner, 1)
						})
						return innerErr
					})
					return outerErr
				})
				assertPostgresCancellationError(t, innerErr, ctx, tc)
				assertPostgresCancellationError(t, outerErr, ctx, tc)
				assertPostgresCancellationError(t, err, ctx, tc)
				assertPostgresRowsRolledBackAndUsable(t, db, runner)
			})

			t.Run("on_commit", func(t *testing.T) {
				ctx, cancel := context.WithCancelCause(context.Background())
				var once sync.Once
				connConfig, err := pgx.ParseConfig(dsn)
				if err != nil {
					t.Fatalf("ParseConfig: %v", err)
				}
				db := sql.OpenDB(cancelCommitConnector{base: stdlib.GetConnector(*connConfig), cancel: func() {
					once.Do(func() { cancel(tc.cause) })
				}})
				t.Cleanup(func() {
					if closeErr := db.Close(); closeErr != nil {
						t.Errorf("Close: %v", closeErr)
					}
				})
				resetTable(t, db, "pg_cancel_items")
				runner, err := persistence.NewRunner(db, Dialect())
				if err != nil {
					t.Fatalf("NewRunner: %v", err)
				}
				err = runner.Run(ctx, sql.TxOptions{}, func(callbackCtx context.Context, tx *persistence.Tx) error {
					return insertCancelItem(callbackCtx, tx, 1)
				})
				assertPostgresCancellationError(t, err, ctx, tc)
				if !errors.Is(err, persistence.ErrCommit) {
					t.Errorf("error %v does not wrap ErrCommit", err)
				}
				assertPostgresRowsRolledBackAndUsable(t, db, runner)
			})

			t.Run("callback_returns_cause", func(t *testing.T) {
				db := openTestDB(t, dsn)
				resetTable(t, db, "pg_cancel_items")
				runner, err := persistence.NewRunner(db, Dialect())
				if err != nil {
					t.Fatalf("NewRunner: %v", err)
				}
				ctx, cancel := context.WithCancelCause(context.Background())
				err = runner.Run(ctx, sql.TxOptions{}, func(callbackCtx context.Context, tx *persistence.Tx) error {
					if insertErr := insertCancelItem(callbackCtx, tx, 1); insertErr != nil {
						return insertErr
					}
					cancel(tc.cause)
					return tc.cause
				})
				assertPostgresCancellationError(t, err, ctx, tc)
				assertPostgresRowsRolledBackAndUsable(t, db, runner)
			})
		})
	}
}

type cancelCommitConnector struct {
	base   driver.Connector
	cancel func()
}

func (c cancelCommitConnector) Connect(ctx context.Context) (driver.Conn, error) {
	conn, err := c.base.Connect(ctx)
	if err != nil {
		return nil, err
	}
	return &cancelCommitConn{Conn: conn, cancel: c.cancel}, nil
}

func (c cancelCommitConnector) Driver() driver.Driver { return c.base.Driver() }

type cancelCommitConn struct {
	driver.Conn
	cancel func()
}

func (c *cancelCommitConn) BeginTx(ctx context.Context, opts driver.TxOptions) (driver.Tx, error) {
	beginner, ok := c.Conn.(driver.ConnBeginTx)
	if !ok {
		return nil, errors.New("postgres: driver connection does not support transactions")
	}
	tx, err := beginner.BeginTx(ctx, opts)
	if err != nil {
		return nil, err
	}
	return &cancelCommitTx{Tx: tx, cancel: c.cancel}, nil
}

func (c *cancelCommitConn) ExecContext(ctx context.Context, query string, args []driver.NamedValue) (driver.Result, error) {
	execer, ok := c.Conn.(driver.ExecerContext)
	if !ok {
		return nil, driver.ErrSkip
	}
	return execer.ExecContext(ctx, query, args)
}

func (c *cancelCommitConn) QueryContext(ctx context.Context, query string, args []driver.NamedValue) (driver.Rows, error) {
	queryer, ok := c.Conn.(driver.QueryerContext)
	if !ok {
		return nil, driver.ErrSkip
	}
	return queryer.QueryContext(ctx, query, args)
}

func (c *cancelCommitConn) PrepareContext(ctx context.Context, query string) (driver.Stmt, error) {
	preparer, ok := c.Conn.(driver.ConnPrepareContext)
	if !ok {
		return c.Prepare(query)
	}
	return preparer.PrepareContext(ctx, query)
}

type cancelCommitTx struct {
	driver.Tx
	cancel func()
}

func (t *cancelCommitTx) Commit() error {
	t.cancel()
	return t.Tx.Commit()
}
