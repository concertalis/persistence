package sqlite

import (
	"context"
	"database/sql"
	"database/sql/driver"
	"errors"
	"fmt"
	"path/filepath"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/concertalis/persistence"
	modernsqlite "modernc.org/sqlite"
)

const cancelLongQuery = "WITH RECURSIVE numbers(n) AS (SELECT 1 UNION ALL SELECT n + 1 FROM numbers WHERE n < 1000000000) SELECT COUNT(*) FROM numbers"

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

func assertSQLiteCancellationError(t *testing.T, err error, ctx context.Context, tc cancelCauseCase) {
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

func assertSQLiteRowsRolledBackAndUsable(t *testing.T, db *sql.DB, runner *persistence.Runner, wantCause bool) {
	t.Helper()
	if ids := readItemIDs(t, db); len(ids) != 0 {
		t.Errorf("rows after cancellation = %v, want none", ids)
	}
	err := runner.Run(context.Background(), sql.TxOptions{}, func(ctx context.Context, tx *persistence.Tx) error {
		return insertID(ctx, tx, 7)
	})
	if err != nil {
		t.Fatalf("next Run on the same database: %v", err)
	}
	if ids := readItemIDs(t, db); len(ids) != 1 || ids[0] != 7 {
		t.Errorf("rows after next Run = %v, want [7]", ids)
	}
}

func TestCancellationCausesReportContextOnceOnEveryPath(t *testing.T) {
	for _, tc := range cancelCauseCases() {
		t.Run(tc.name, func(t *testing.T) {
			t.Run("before_start", func(t *testing.T) {
				db, runner := openLostTest(t)
				ctx, cancel := context.WithCancelCause(context.Background())
				cancel(tc.cause)
				err := runner.Run(ctx, sql.TxOptions{}, func(context.Context, *persistence.Tx) error {
					t.Error("callback ran after cancellation before start")
					return nil
				})
				assertSQLiteCancellationError(t, err, ctx, tc)
				assertSQLiteRowsRolledBackAndUsable(t, db, runner, true)
			})

			t.Run("during_statement", func(t *testing.T) {
				db, runner := openLostTest(t)
				ctx, cancel := context.WithCancelCause(context.Background())
				started := make(chan struct{})
				go func() {
					<-started
					time.Sleep(20 * time.Millisecond)
					cancel(tc.cause)
				}()
				var queryErr error
				err := runner.Run(ctx, sql.TxOptions{}, func(callbackCtx context.Context, tx *persistence.Tx) error {
					close(started)
					var count int
					queryErr = tx.QueryRowContext(callbackCtx, cancelLongQuery).Scan(&count)
					return queryErr
				})
				assertSQLiteCancellationError(t, err, ctx, tc)
				if queryErr != nil && !errors.Is(queryErr, ctx.Err()) && !errors.Is(err, queryErr) {
					t.Errorf("error %v does not contain driver error %v", err, queryErr)
				}
				assertSQLiteRowsRolledBackAndUsable(t, db, runner, true)
			})

			t.Run("in_savepoint", func(t *testing.T) {
				db, runner := openLostTest(t)
				ctx, cancel := context.WithCancelCause(context.Background())
				var saveErr error
				err := runner.Run(ctx, sql.TxOptions{}, func(callbackCtx context.Context, tx *persistence.Tx) error {
					saveErr = tx.Savepoint(callbackCtx, func(innerCtx context.Context, inner *persistence.Tx) error {
						cancel(tc.cause)
						return insertID(innerCtx, inner, 1)
					})
					return saveErr
				})
				assertSQLiteCancellationError(t, saveErr, ctx, tc)
				assertSQLiteCancellationError(t, err, ctx, tc)
				assertSQLiteRowsRolledBackAndUsable(t, db, runner, true)
			})

			t.Run("in_nested_savepoint", func(t *testing.T) {
				db, runner := openLostTest(t)
				ctx, cancel := context.WithCancelCause(context.Background())
				var outerErr, innerErr error
				err := runner.Run(ctx, sql.TxOptions{}, func(callbackCtx context.Context, tx *persistence.Tx) error {
					outerErr = tx.Savepoint(callbackCtx, func(outerCtx context.Context, outer *persistence.Tx) error {
						innerErr = outer.Savepoint(outerCtx, func(innerCtx context.Context, inner *persistence.Tx) error {
							cancel(tc.cause)
							return insertID(innerCtx, inner, 1)
						})
						return innerErr
					})
					return outerErr
				})
				assertSQLiteCancellationError(t, innerErr, ctx, tc)
				assertSQLiteCancellationError(t, outerErr, ctx, tc)
				assertSQLiteCancellationError(t, err, ctx, tc)
				assertSQLiteRowsRolledBackAndUsable(t, db, runner, true)
			})

			t.Run("on_commit", func(t *testing.T) {
				path := filepath.Join(t.TempDir(), "cancel-commit.db")
				ctx, cancel := context.WithCancelCause(context.Background())
				var once sync.Once
				base, err := modernsqlite.NewConnector(fileDSN(path, true, true))
				if err != nil {
					t.Fatalf("NewConnector: %v", err)
				}
				db := sql.OpenDB(cancelCommitConnector{base: base, cancel: func() {
					once.Do(func() { cancel(tc.cause) })
				}})
				t.Cleanup(func() {
					if closeErr := db.Close(); closeErr != nil {
						t.Errorf("Close: %v", closeErr)
					}
				})
				if _, execErr := db.ExecContext(context.Background(), "CREATE TABLE items (id INTEGER PRIMARY KEY)"); execErr != nil {
					t.Fatalf("create table: %v", execErr)
				}
				runner, err := persistence.NewRunner(db, Dialect())
				if err != nil {
					t.Fatalf("NewRunner: %v", err)
				}
				err = runner.Run(ctx, sql.TxOptions{}, func(callbackCtx context.Context, tx *persistence.Tx) error {
					return insertID(callbackCtx, tx, 1)
				})
				assertSQLiteCancellationError(t, err, ctx, tc)
				if !errors.Is(err, persistence.ErrCommit) {
					t.Errorf("error %v does not wrap ErrCommit", err)
				}
				assertSQLiteRowsRolledBackAndUsable(t, db, runner, true)
			})

			t.Run("callback_returns_cause", func(t *testing.T) {
				db, runner := openLostTest(t)
				ctx, cancel := context.WithCancelCause(context.Background())
				err := runner.Run(ctx, sql.TxOptions{}, func(callbackCtx context.Context, tx *persistence.Tx) error {
					if insertErr := insertID(callbackCtx, tx, 1); insertErr != nil {
						return insertErr
					}
					cancel(tc.cause)
					return tc.cause
				})
				assertSQLiteCancellationError(t, err, ctx, tc)
				assertSQLiteRowsRolledBackAndUsable(t, db, runner, true)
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
		return nil, errors.New("sqlite: driver connection does not support transactions")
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

func assertSQLiteJoinedErrorKept(t *testing.T, err, joined error, parts ...error) {
	t.Helper()
	if err == nil {
		t.Fatal("error is nil, want joined error")
	}
	if !errors.Is(err, joined) {
		t.Errorf("error %v does not satisfy errors.Is(err, joined)", err)
	}
	for _, part := range parts {
		if !errors.Is(err, part) {
			t.Errorf("error %v does not satisfy errors.Is for part %v", err, part)
		}
		if got := strings.Count(err.Error(), part.Error()); got != 1 {
			t.Errorf("part %q appears %d times in %q, want once", part.Error(), got, err.Error())
		}
	}
	if got := strings.Count(err.Error(), joined.Error()); got != 1 {
		t.Errorf("joined error appears %d times in %q, want once", got, err.Error())
	}
}

func TestCallerJoinedErrorsKeepIdentity(t *testing.T) {
	first := errors.New("first-joined-part")
	second := errors.New("second-joined-part")

	t.Run("returned", func(t *testing.T) {
		joined := errors.Join(first, second)
		db, runner := openLostTest(t)
		err := runner.Run(context.Background(), sql.TxOptions{}, func(callbackCtx context.Context, tx *persistence.Tx) error {
			if insertErr := insertID(callbackCtx, tx, 1); insertErr != nil {
				return insertErr
			}
			return joined
		})
		assertSQLiteJoinedErrorKept(t, err, joined, first, second)
		assertSQLiteRowsRolledBackAndUsable(t, db, runner, false)
	})

	t.Run("in_savepoint", func(t *testing.T) {
		joined := errors.Join(first, second)
		db, runner := openLostTest(t)
		var saveErr error
		err := runner.Run(context.Background(), sql.TxOptions{}, func(callbackCtx context.Context, tx *persistence.Tx) error {
			saveErr = tx.Savepoint(callbackCtx, func(innerCtx context.Context, inner *persistence.Tx) error {
				if insertErr := insertID(innerCtx, inner, 1); insertErr != nil {
					return insertErr
				}
				return joined
			})
			return saveErr
		})
		assertSQLiteJoinedErrorKept(t, saveErr, joined, first, second)
		assertSQLiteJoinedErrorKept(t, err, joined, first, second)
		assertSQLiteRowsRolledBackAndUsable(t, db, runner, false)
	})

	t.Run("after_cancellation", func(t *testing.T) {
		joined := errors.Join(first, second)
		db, runner := openLostTest(t)
		ctx, cancel := context.WithCancel(context.Background())
		err := runner.Run(ctx, sql.TxOptions{}, func(callbackCtx context.Context, tx *persistence.Tx) error {
			if insertErr := insertID(callbackCtx, tx, 1); insertErr != nil {
				return insertErr
			}
			cancel()
			return joined
		})
		assertSQLiteJoinedErrorKept(t, err, joined, first, second)
		if !errors.Is(err, context.Canceled) {
			t.Errorf("error %v does not satisfy errors.Is(err, context.Canceled)", err)
		}
		if got := strings.Count(err.Error(), context.Canceled.Error()); got != 1 {
			t.Errorf("context error appears %d times in %q, want once", got, err.Error())
		}
		assertSQLiteRowsRolledBackAndUsable(t, db, runner, false)
	})

	t.Run("as_cancellation_cause", func(t *testing.T) {
		joined := errors.Join(first, second)
		db, runner := openLostTest(t)
		ctx, cancel := context.WithCancelCause(context.Background())
		cancel(joined)
		err := runner.Run(ctx, sql.TxOptions{}, func(context.Context, *persistence.Tx) error {
			t.Error("callback ran after cancellation before start")
			return nil
		})
		assertSQLiteJoinedErrorKept(t, err, joined, first, second)
		if !errors.Is(err, context.Canceled) {
			t.Errorf("error %v does not satisfy errors.Is(err, context.Canceled)", err)
		}
		if got := strings.Count(err.Error(), context.Canceled.Error()); got != 1 {
			t.Errorf("context error appears %d times in %q, want once", got, err.Error())
		}
		assertSQLiteRowsRolledBackAndUsable(t, db, runner, false)
	})

	t.Run("contains_cancellation_cause", func(t *testing.T) {
		cause := errors.New("cancel-cause-marker")
		joined := errors.Join(cause, second)
		db, runner := openLostTest(t)
		ctx, cancel := context.WithCancelCause(context.Background())
		err := runner.Run(ctx, sql.TxOptions{}, func(callbackCtx context.Context, tx *persistence.Tx) error {
			if insertErr := insertID(callbackCtx, tx, 1); insertErr != nil {
				return insertErr
			}
			cancel(cause)
			return joined
		})
		assertSQLiteJoinedErrorKept(t, err, joined, cause, second)
		if !errors.Is(err, context.Canceled) {
			t.Errorf("error %v does not satisfy errors.Is(err, context.Canceled)", err)
		}
		if got := strings.Count(err.Error(), context.Canceled.Error()); got != 1 {
			t.Errorf("context error appears %d times in %q, want once", got, err.Error())
		}
		assertSQLiteRowsRolledBackAndUsable(t, db, runner, false)
	})
}
