// Package conformance checks a Persistence database adapter against its public
// contract. An adapter supplies a function that opens an empty database, its
// Dialect, and a Behaviour declaration for the differences between databases.
//
// The suite runs every check for both answers of each declared difference and
// never skips a check silently. A missing declaration fails the check that
// needs it.
package conformance

import (
	"context"
	"database/sql"
	"errors"
	"fmt"
	"runtime"
	"sort"
	"testing"
	"time"

	"github.com/concertalis/persistence"
)

// OpenFunc opens an empty database for one check. The suite closes it when the
// check finishes.
type OpenFunc func() (*sql.DB, error)

// Behaviour declares the differences between database adapters. Each boolean
// is checked in both directions by the suite.
type Behaviour struct {
	// Conflict produces a real conflict error for this database and returns
	// it. It is required; the suite checks that Runner.IsConflict reports it
	// as a conflict and rejects an unrelated error. The scenario may create
	// its own table on db and use runner.
	Conflict func(t *testing.T, db *sql.DB, runner *persistence.Runner) error
	// AcceptedIsolation lists the isolation levels accepted in addition to
	// sql.LevelDefault. Any other level must be refused by CheckOptions.
	AcceptedIsolation []sql.IsolationLevel
	// ReadOnly reports whether the adapter supports read-only transactions.
	// When true, inserts in a read-only transaction are refused by the
	// database; when false, CheckOptions refuses ReadOnly before BeginTx.
	ReadOnly bool
	// IgnoredStatementErrorKeepsRows reports whether the database commits the
	// other rows when the application ignores a statement error. SQLite keeps
	// them; PostgreSQL aborts and refuses to commit.
	IgnoredStatementErrorKeepsRows bool
	// SavepointTimeoutEndsTransaction reports whether a read cancelled by its
	// own shorter context inside a savepoint loses the whole transaction.
	// PostgreSQL loses it; SQLite can roll back to the savepoint and continue.
	// A cancelled write loses it in both.
	SavepointTimeoutEndsTransaction bool
}

const createTableSQL = "CREATE TABLE conformance_items (id INTEGER PRIMARY KEY, value TEXT NOT NULL)"

const longQuery = "WITH RECURSIVE conformance_numbers(n) AS (SELECT 1 UNION ALL SELECT n + 1 FROM conformance_numbers WHERE n < 1000000000) SELECT COUNT(*) FROM conformance_numbers"

// longWrite is a write that runs until its context ends. Its rows start at
// 1000 so they never collide with the rows of a check.
const longWrite = "INSERT INTO conformance_items (id, value) WITH RECURSIVE conformance_numbers(n) AS (SELECT 1000 UNION ALL SELECT n + 1 FROM conformance_numbers WHERE n < 1000000000) SELECT n, 'slow' FROM conformance_numbers"

// Run runs every conformance check against the adapter. It fails when any
// check fails, including a missing Behaviour declaration.
func Run(t *testing.T, open OpenFunc, dialect persistence.Dialect, behaviour Behaviour) {
	t.Helper()
	if open == nil {
		t.Fatal("conformance: nil OpenFunc")
	}
	if dialect == nil {
		t.Fatal("conformance: nil Dialect")
	}
	t.Run("commit", func(t *testing.T) {
		t.Helper()
		checkCommit(t, open, dialect)
	})
	t.Run("rollback_on_error", func(t *testing.T) {
		t.Helper()
		checkRollbackOnError(t, open, dialect)
	})
	t.Run("rollback_on_panic", func(t *testing.T) {
		t.Helper()
		checkRollbackOnPanic(t, open, dialect)
	})
	t.Run("rollback_on_goexit", func(t *testing.T) {
		t.Helper()
		checkRollbackOnGoexit(t, open, dialect)
	})
	t.Run("nested_savepoints", func(t *testing.T) {
		t.Helper()
		checkNestedSavepoints(t, open, dialect)
	})
	t.Run("cancellation", func(t *testing.T) {
		t.Helper()
		checkCancellation(t, open, dialect)
	})
	t.Run("read_only", func(t *testing.T) {
		t.Helper()
		checkReadOnly(t, open, dialect, behaviour)
	})
	t.Run("isolation", func(t *testing.T) {
		t.Helper()
		checkIsolation(t, open, dialect, behaviour)
	})
	t.Run("ignored_statement_error", func(t *testing.T) {
		t.Helper()
		checkIgnoredStatementError(t, open, dialect, behaviour)
	})
	t.Run("savepoint_timeout", func(t *testing.T) {
		t.Helper()
		checkSavepointTimeout(t, open, dialect, behaviour)
	})
	t.Run("write_timeout", func(t *testing.T) {
		t.Helper()
		checkWriteTimeout(t, open, dialect)
	})
	t.Run("conflict_detection", func(t *testing.T) {
		t.Helper()
		checkConflict(t, open, dialect, behaviour)
	})
}

func testContext(t *testing.T) context.Context {
	t.Helper()
	ctx, cancel := context.WithTimeout(context.Background(), 20*time.Second)
	t.Cleanup(cancel)
	return ctx
}

func openDB(t *testing.T, open OpenFunc) *sql.DB {
	t.Helper()
	db, err := open()
	if err != nil {
		t.Fatalf("Open: %v", err)
	}
	if db == nil {
		t.Fatal("Open returned a nil database and nil error")
	}
	t.Cleanup(func() {
		if closeErr := db.Close(); closeErr != nil {
			t.Errorf("Close: %v", closeErr)
		}
	})
	return db
}

func setupSchema(t *testing.T, db *sql.DB, ctx context.Context) {
	t.Helper()
	if _, err := db.ExecContext(ctx, createTableSQL); err != nil {
		t.Fatalf("create table: %v", err)
	}
}

func newRunner(t *testing.T, db *sql.DB, dialect persistence.Dialect) *persistence.Runner {
	t.Helper()
	runner, err := persistence.NewRunner(db, dialect)
	if err != nil {
		t.Fatalf("NewRunner: %v", err)
	}
	return runner
}

func insertItem(ctx context.Context, tx *persistence.Tx, id int) error {
	query := fmt.Sprintf("INSERT INTO conformance_items (id, value) VALUES (%d, 'v%d')", id, id)
	_, err := tx.ExecContext(ctx, query)
	return err
}

func readIDs(t *testing.T, db *sql.DB, ctx context.Context) []int {
	t.Helper()
	rows, err := db.QueryContext(ctx, "SELECT id FROM conformance_items ORDER BY id")
	if err != nil {
		t.Fatalf("read rows: %v", err)
	}
	defer func() {
		if closeErr := rows.Close(); closeErr != nil {
			t.Errorf("rows.Close: %v", closeErr)
		}
	}()
	var ids []int
	for rows.Next() {
		var id int
		if scanErr := rows.Scan(&id); scanErr != nil {
			t.Fatalf("scan id: %v", scanErr)
		}
		ids = append(ids, id)
	}
	if rowsErr := rows.Err(); rowsErr != nil {
		t.Fatalf("rows: %v", rowsErr)
	}
	return ids
}

func assertIDs(t *testing.T, got []int, want ...int) {
	t.Helper()
	sortedWant := append([]int(nil), want...)
	sort.Ints(sortedWant)
	if len(got) != len(sortedWant) {
		t.Fatalf("row IDs = %v, want %v", got, sortedWant)
	}
	for index := range sortedWant {
		if got[index] != sortedWant[index] {
			t.Fatalf("row IDs = %v, want %v", got, sortedWant)
		}
	}
}

func checkCommit(t *testing.T, open OpenFunc, dialect persistence.Dialect) {
	t.Helper()
	ctx := testContext(t)
	db := openDB(t, open)
	setupSchema(t, db, ctx)
	runner := newRunner(t, db, dialect)
	err := runner.Run(ctx, sql.TxOptions{}, func(callbackCtx context.Context, tx *persistence.Tx) error {
		return insertItem(callbackCtx, tx, 1)
	})
	if err != nil {
		t.Fatalf("Run: %v", err)
	}
	assertIDs(t, readIDs(t, db, ctx), 1)
}

func checkRollbackOnError(t *testing.T, open OpenFunc, dialect persistence.Dialect) {
	t.Helper()
	ctx := testContext(t)
	db := openDB(t, open)
	setupSchema(t, db, ctx)
	runner := newRunner(t, db, dialect)
	callbackErr := errors.New("conformance callback error")
	err := runner.Run(ctx, sql.TxOptions{}, func(callbackCtx context.Context, tx *persistence.Tx) error {
		if insertErr := insertItem(callbackCtx, tx, 1); insertErr != nil {
			return insertErr
		}
		return callbackErr
	})
	if !errors.Is(err, callbackErr) {
		t.Errorf("Run error = %v, want callback error", err)
	}
	assertIDs(t, readIDs(t, db, ctx))
}

func checkRollbackOnPanic(t *testing.T, open OpenFunc, dialect persistence.Dialect) {
	t.Helper()
	ctx := testContext(t)
	db := openDB(t, open)
	setupSchema(t, db, ctx)
	runner := newRunner(t, db, dialect)
	panicMarker := &struct{ name string }{name: "conformance panic"}
	var recovered any
	func() {
		defer func() { recovered = recover() }()
		_ = runner.Run(ctx, sql.TxOptions{}, func(callbackCtx context.Context, tx *persistence.Tx) error {
			if insertErr := insertItem(callbackCtx, tx, 1); insertErr != nil {
				return insertErr
			}
			panic(panicMarker)
		})
	}()
	if recovered != panicMarker {
		t.Fatalf("recovered panic = %v, want original value", recovered)
	}
	assertIDs(t, readIDs(t, db, ctx))
}

func checkRollbackOnGoexit(t *testing.T, open OpenFunc, dialect persistence.Dialect) {
	t.Helper()
	ctx := testContext(t)
	db := openDB(t, open)
	setupSchema(t, db, ctx)
	runner := newRunner(t, db, dialect)
	done := make(chan struct{})
	go func() {
		defer close(done)
		_ = runner.Run(ctx, sql.TxOptions{}, func(callbackCtx context.Context, tx *persistence.Tx) error {
			_ = insertItem(callbackCtx, tx, 1)
			runtime.Goexit()
			return nil
		})
	}()
	select {
	case <-done:
	case <-time.After(10 * time.Second):
		t.Fatal("callback with runtime.Goexit did not finish")
	}
	assertIDs(t, readIDs(t, db, ctx))
}

func checkNestedSavepoints(t *testing.T, open OpenFunc, dialect persistence.Dialect) {
	t.Helper()
	ctx := testContext(t)
	db := openDB(t, open)
	setupSchema(t, db, ctx)
	runner := newRunner(t, db, dialect)
	innerErr := errors.New("conformance inner savepoint failure")
	outerErr := errors.New("conformance outer savepoint failure")
	err := runner.Run(ctx, sql.TxOptions{}, func(callbackCtx context.Context, tx *persistence.Tx) error {
		if insertErr := insertItem(callbackCtx, tx, 1); insertErr != nil {
			return insertErr
		}
		if saveErr := tx.Savepoint(callbackCtx, func(saveCtx context.Context, outer *persistence.Tx) error {
			if insertErr := insertItem(saveCtx, outer, 2); insertErr != nil {
				return insertErr
			}
			innerSaveErr := outer.Savepoint(saveCtx, func(innerCtx context.Context, inner *persistence.Tx) error {
				if insertErr := insertItem(innerCtx, inner, 3); insertErr != nil {
					return insertErr
				}
				return innerErr
			})
			if !errors.Is(innerSaveErr, innerErr) {
				return fmt.Errorf("inner savepoint error = %w, want %q", innerSaveErr, innerErr.Error())
			}
			if insertErr := insertItem(saveCtx, outer, 4); insertErr != nil {
				return insertErr
			}
			return nil
		}); saveErr != nil {
			return saveErr
		}
		failErr := tx.Savepoint(callbackCtx, func(saveCtx context.Context, savepoint *persistence.Tx) error {
			if insertErr := insertItem(saveCtx, savepoint, 5); insertErr != nil {
				return insertErr
			}
			return outerErr
		})
		if !errors.Is(failErr, outerErr) {
			return fmt.Errorf("outer savepoint error = %w, want %q", failErr, outerErr.Error())
		}
		return nil
	})
	if err != nil {
		t.Fatalf("Run: %v", err)
	}
	assertIDs(t, readIDs(t, db, ctx), 1, 2, 4)
}

func checkCancellation(t *testing.T, open OpenFunc, dialect persistence.Dialect) {
	t.Helper()
	db := openDB(t, open)
	ctx, cancel := context.WithCancelCause(context.Background())
	defer cancel(nil)
	if _, execErr := db.ExecContext(context.Background(), createTableSQL); execErr != nil {
		t.Fatalf("create table: %v", execErr)
	}
	runner := newRunner(t, db, dialect)
	cause := errors.New("conformance cancellation cause")
	err := runner.Run(ctx, sql.TxOptions{}, func(callbackCtx context.Context, tx *persistence.Tx) error {
		if insertErr := insertItem(callbackCtx, tx, 1); insertErr != nil {
			return insertErr
		}
		cancel(cause)
		return nil
	})
	if !errors.Is(err, context.Canceled) {
		t.Errorf("Run error = %v, want context.Canceled", err)
	}
	if !errors.Is(err, cause) {
		t.Errorf("Run error = %v, want context cause", err)
	}
	if errors.Is(err, sql.ErrTxDone) {
		t.Errorf("Run error = %v, must not report sql.ErrTxDone", err)
	}
	assertIDs(t, readIDs(t, db, context.Background()))
}

func checkReadOnly(t *testing.T, open OpenFunc, dialect persistence.Dialect, behaviour Behaviour) {
	t.Helper()
	ctx := testContext(t)
	db := openDB(t, open)
	setupSchema(t, db, ctx)
	runner := newRunner(t, db, dialect)
	if behaviour.ReadOnly {
		if err := dialect.CheckOptions(sql.TxOptions{ReadOnly: true}); err != nil {
			t.Fatalf("CheckOptions(ReadOnly) = %v, want nil", err)
		}
		var insertErr error
		err := runner.Run(ctx, sql.TxOptions{ReadOnly: true}, func(callbackCtx context.Context, tx *persistence.Tx) error {
			var count int
			if queryErr := tx.QueryRowContext(callbackCtx, "SELECT COUNT(*) FROM conformance_items").Scan(&count); queryErr != nil {
				return queryErr
			}
			insertErr = insertItem(callbackCtx, tx, 1)
			return insertErr
		})
		if insertErr == nil || !errors.Is(err, insertErr) {
			t.Fatalf("read-only Run = %v, insert = %v; want a refused insert after a successful read and its error returned by Run", err, insertErr)
		}
		assertIDs(t, readIDs(t, db, ctx))
		return
	}
	if err := dialect.CheckOptions(sql.TxOptions{ReadOnly: true}); err == nil {
		t.Fatal("CheckOptions accepted ReadOnly, want refused")
	}
	ran := false
	err := runner.Run(ctx, sql.TxOptions{ReadOnly: true}, func(context.Context, *persistence.Tx) error {
		ran = true
		return nil
	})
	if err == nil {
		t.Fatal("Run accepted ReadOnly, want refused")
	}
	if ran {
		t.Fatal("callback ran after refused ReadOnly option")
	}
}

func checkIsolation(t *testing.T, open OpenFunc, dialect persistence.Dialect, behaviour Behaviour) {
	t.Helper()
	ctx := testContext(t)
	db := openDB(t, open)
	setupSchema(t, db, ctx)
	runner := newRunner(t, db, dialect)
	accepted := map[sql.IsolationLevel]bool{sql.LevelDefault: true}
	for _, level := range behaviour.AcceptedIsolation {
		accepted[level] = true
	}
	levels := []sql.IsolationLevel{
		sql.LevelDefault,
		sql.LevelReadUncommitted,
		sql.LevelReadCommitted,
		sql.LevelWriteCommitted,
		sql.LevelRepeatableRead,
		sql.LevelSnapshot,
		sql.LevelSerializable,
		sql.LevelLinearizable,
	}
	var wantIDs []int
	for _, level := range levels {
		if accepted[level] {
			if err := dialect.CheckOptions(sql.TxOptions{Isolation: level}); err != nil {
				t.Errorf("CheckOptions accepted level %v = %v, want nil", level, err)
			}
			id := int(level) + 100
			runErr := runner.Run(ctx, sql.TxOptions{Isolation: level}, func(callbackCtx context.Context, tx *persistence.Tx) error {
				return insertItem(callbackCtx, tx, id)
			})
			if runErr != nil {
				t.Errorf("Run at isolation %v = %v, want nil", level, runErr)
			} else {
				wantIDs = append(wantIDs, id)
			}
			continue
		}
		if err := dialect.CheckOptions(sql.TxOptions{Isolation: level}); err == nil {
			t.Errorf("CheckOptions accepted unsupported isolation %v", level)
		}
		ran := false
		err := runner.Run(ctx, sql.TxOptions{Isolation: level}, func(context.Context, *persistence.Tx) error {
			ran = true
			return nil
		})
		if err == nil {
			t.Errorf("Run accepted unsupported isolation %v", level)
		}
		if ran {
			t.Errorf("callback ran for unsupported isolation %v", level)
		}
	}
	assertIDs(t, readIDs(t, db, ctx), wantIDs...)
}

func checkIgnoredStatementError(t *testing.T, open OpenFunc, dialect persistence.Dialect, behaviour Behaviour) {
	t.Helper()
	ctx := testContext(t)
	db := openDB(t, open)
	setupSchema(t, db, ctx)
	runner := newRunner(t, db, dialect)
	var secondErr error
	err := runner.Run(ctx, sql.TxOptions{}, func(callbackCtx context.Context, tx *persistence.Tx) error {
		_, _ = tx.ExecContext(callbackCtx, "INSERT INTO missing_table (id) VALUES (99)")
		secondErr = insertItem(callbackCtx, tx, 1)
		return nil
	})
	if behaviour.IgnoredStatementErrorKeepsRows {
		if err != nil {
			t.Fatalf("Run after an ignored statement error = %v, want commit", err)
		}
		if secondErr != nil {
			t.Errorf("statement after ignored error = %v, want nil", secondErr)
		}
		assertIDs(t, readIDs(t, db, ctx), 1)
		return
	}
	if secondErr == nil {
		t.Error("statement after ignored error succeeded, want failure")
	}
	if err == nil {
		t.Fatal("Run after ignored statement error = nil, want commit failure")
	}
	assertIDs(t, readIDs(t, db, ctx))
}

func checkSavepointTimeout(t *testing.T, open OpenFunc, dialect persistence.Dialect, behaviour Behaviour) {
	t.Helper()
	db := openDB(t, open)
	outerCtx, cancelOuter := context.WithTimeout(context.Background(), 15*time.Second)
	defer cancelOuter()
	setupSchema(t, db, outerCtx)
	runner := newRunner(t, db, dialect)
	var saveErr, laterErr error
	err := runner.Run(outerCtx, sql.TxOptions{}, func(callbackCtx context.Context, tx *persistence.Tx) error {
		if insertErr := insertItem(callbackCtx, tx, 1); insertErr != nil {
			return insertErr
		}
		innerCtx, cancelInner := context.WithTimeout(callbackCtx, 50*time.Millisecond)
		defer cancelInner()
		saveErr = tx.Savepoint(innerCtx, func(innerCallbackCtx context.Context, inner *persistence.Tx) error {
			var count int
			return inner.QueryRowContext(innerCallbackCtx, longQuery).Scan(&count)
		})
		_, laterErr = tx.ExecContext(callbackCtx, "INSERT INTO conformance_items (id, value) VALUES (2, 'v2')")
		return nil
	})
	if saveErr == nil {
		t.Fatal("timed-out query inside a savepoint succeeded, want error")
	}
	if behaviour.SavepointTimeoutEndsTransaction {
		if laterErr == nil {
			t.Error("outer statement succeeded after the transaction was lost")
		}
		if err == nil {
			t.Fatal("Run succeeded after the transaction was lost, want error")
		}
		assertIDs(t, readIDs(t, db, outerCtx))
		return
	}
	if laterErr != nil {
		t.Errorf("outer statement after savepoint timeout = %v, want nil", laterErr)
	}
	if err != nil {
		t.Fatalf("Run after savepoint timeout = %v, want commit", err)
	}
	assertIDs(t, readIDs(t, db, outerCtx), 1, 2)
}

// checkWriteTimeout ignores a timed-out write and carries on. A database may
// keep the transaction or lose it, but it must save all the other rows when
// Run succeeds and none when Run fails.
func checkWriteTimeout(t *testing.T, open OpenFunc, dialect persistence.Dialect) {
	t.Helper()
	slowWrite := func(ctx context.Context, t *testing.T, tx *persistence.Tx) {
		t.Helper()
		short, cancel := context.WithTimeout(ctx, 100*time.Millisecond)
		defer cancel()
		if _, err := tx.ExecContext(short, longWrite); err == nil {
			t.Error("timed-out write succeeded, want error")
		}
	}
	callbackErr := errors.New("conformance callback error")
	cases := []struct {
		callback func(context.Context, *testing.T, *persistence.Tx) error
		name     string
		want     []int
	}{
		{name: "then_statement", want: []int{1, 2}, callback: func(ctx context.Context, t *testing.T, tx *persistence.Tx) error {
			t.Helper()
			slowWrite(ctx, t, tx)
			_ = insertItem(ctx, tx, 2)
			return nil
		}},
		{name: "then_savepoint_and_error", callback: func(ctx context.Context, t *testing.T, tx *persistence.Tx) error {
			t.Helper()
			slowWrite(ctx, t, tx)
			_ = tx.Savepoint(ctx, func(saveCtx context.Context, inner *persistence.Tx) error {
				return insertItem(saveCtx, inner, 2)
			})
			return callbackErr
		}},
		{name: "inside_savepoint", want: []int{1, 2, 3}, callback: func(ctx context.Context, t *testing.T, tx *persistence.Tx) error {
			t.Helper()
			_ = tx.Savepoint(ctx, func(saveCtx context.Context, inner *persistence.Tx) error {
				slowWrite(saveCtx, t, inner)
				_ = insertItem(saveCtx, inner, 2)
				return nil
			})
			_ = insertItem(ctx, tx, 3)
			return nil
		}},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			t.Helper()
			ctx := testContext(t)
			db := openDB(t, open)
			setupSchema(t, db, ctx)
			runner := newRunner(t, db, dialect)
			err := runner.Run(ctx, sql.TxOptions{}, func(callbackCtx context.Context, tx *persistence.Tx) error {
				if insertErr := insertItem(callbackCtx, tx, 1); insertErr != nil {
					return insertErr
				}
				return tc.callback(callbackCtx, t, tx)
			})
			if err != nil {
				t.Logf("Run: %v", err)
				assertIDs(t, readIDs(t, db, ctx))
				return
			}
			if tc.want == nil {
				t.Fatal("Run succeeded although the callback returned an error")
			}
			assertIDs(t, readIDs(t, db, ctx), tc.want...)
		})
	}
}

func checkConflict(t *testing.T, open OpenFunc, dialect persistence.Dialect, behaviour Behaviour) {
	t.Helper()
	if behaviour.Conflict == nil {
		t.Fatal("conformance: Behaviour.Conflict is required")
	}
	ctx := testContext(t)
	db := openDB(t, open)
	_ = ctx
	runner := newRunner(t, db, dialect)
	err := behaviour.Conflict(t, db, runner)
	if err == nil {
		t.Fatal("conflict scenario returned nil error")
	}
	if !runner.IsConflict(err) {
		t.Errorf("Runner.IsConflict(%v) = false, want true", err)
	}
	if runner.IsConflict(errors.New("conformance: not a conflict")) {
		t.Error("Runner.IsConflict reported an unrelated error as a conflict")
	}
	if runner.IsConflict(nil) {
		t.Error("Runner.IsConflict(nil) = true")
	}
}
