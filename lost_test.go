package persistence

import (
	"context"
	"database/sql"
	"errors"
	"slices"
	"testing"
)

func TestTransactionIsCheckedOnlyWhenSuspect(t *testing.T) {
	t.Parallel()
	failed := errors.New("statement failed")
	cases := map[string]struct {
		callback func(context.Context, *Tx)
		want     int
	}{
		"statements that worked": {want: 0, callback: func(ctx context.Context, tx *Tx) {
			_, _ = tx.ExecContext(ctx, "INSERT 1")
			_, _ = tx.ExecContext(ctx, "INSERT 2")
		}},
		"failed statement": {want: 2, callback: func(ctx context.Context, tx *Tx) {
			_, _ = tx.ExecContext(ctx, "FAIL")
			_, _ = tx.ExecContext(ctx, "INSERT 1")
		}},
		"query": {want: 1, callback: func(ctx context.Context, tx *Tx) {
			_ = tx.QueryRowContext(ctx, "SELECT 1").Scan(new(int))
		}},
	}
	for name, tc := range cases {
		t.Run(name, func(t *testing.T) {
			t.Parallel()
			fake, db := newFakeDB(t)
			fake.setExecHook(func(_ context.Context, query string) error {
				if query == "FAIL" {
					return failed
				}
				return nil
			})
			checks := 0
			dialect := &fakeDialect{name: "fake", check: func(context.Context, *sql.Tx) error {
				checks++
				return nil
			}}
			err := newTestRunner(t, db, dialect).Run(t.Context(), sql.TxOptions{}, func(ctx context.Context, tx *Tx) error {
				tc.callback(ctx, tx)
				return nil
			})
			if err != nil {
				t.Fatalf("Run: %v", err)
			}
			if checks != tc.want {
				t.Errorf("checks = %d, want %d", checks, tc.want)
			}
		})
	}
}

func TestLostTransactionStopsEverything(t *testing.T) {
	t.Parallel()
	fake, db := newFakeDB(t)
	failed := errors.New("statement failed")
	gone := errors.New("gone")
	fake.setExecHook(func(_ context.Context, query string) error {
		if query == "FAIL" {
			return failed
		}
		return nil
	})
	observer := &recordingObserver{}
	dialect := &fakeDialect{name: "fake", check: func(context.Context, *sql.Tx) error { return gone }}
	err := newTestRunner(t, db, dialect, WithObserver(observer)).Run(t.Context(), sql.TxOptions{}, func(ctx context.Context, tx *Tx) error {
		saveErr := tx.Savepoint(ctx, func(ctx context.Context, inner *Tx) error {
			_, execErr := inner.ExecContext(ctx, "FAIL")
			return execErr
		})
		if !errors.Is(saveErr, ErrTxLost) || !errors.Is(saveErr, failed) {
			t.Errorf("Savepoint = %v, want ErrTxLost and the statement error", saveErr)
		}
		if _, execErr := tx.ExecContext(ctx, "LATER"); !errors.Is(execErr, ErrTxLost) {
			t.Errorf("ExecContext = %v, want ErrTxLost", execErr)
		}
		queryExpectError(t, tx, ctx, "LATER", ErrTxLost)
		canceled, cancel := context.WithCancel(ctx)
		cancel()
		if scanErr := tx.QueryRowContext(canceled, "LATER").Scan(new(int)); !errors.Is(scanErr, ErrTxLost) {
			t.Errorf("QueryRowContext = %v, want ErrTxLost", scanErr)
		}
		if nextErr := tx.Savepoint(ctx, func(context.Context, *Tx) error { return nil }); !errors.Is(nextErr, ErrTxLost) {
			t.Errorf("Savepoint = %v, want ErrTxLost", nextErr)
		}
		return nil
	})
	if !errors.Is(err, ErrTxLost) || !errors.Is(err, gone) {
		t.Errorf("Run = %v, want ErrTxLost and the dialect's error", err)
	}
	statements, _, commits, rollbacks := fake.snapshot()
	if want := []string{"SAVEPOINT sp_1", "FAIL"}; !slices.Equal(statements, want) {
		t.Errorf("statements = %v, want %v", statements, want)
	}
	if commits != 0 || rollbacks != 1 {
		t.Errorf("commits = %d, rollbacks = %d; want 0 and 1", commits, rollbacks)
	}
	for _, obs := range observer.snapshot() {
		if (obs.Event == EventSavepointRollback || obs.Event == EventTransactionRollback) && obs.ErrorKind != ErrorLost {
			t.Errorf("%s kind = %q, want lost", obs.Event, obs.ErrorKind)
		}
	}
}

func TestCheckAfterContextEndedReportsOnlyTheContext(t *testing.T) {
	t.Parallel()
	_, db := newFakeDB(t)
	ctx, cancel := context.WithCancelCause(t.Context())
	defer cancel(nil)
	cause := errors.New("shutdown during check")
	dialect := &fakeDialect{name: "fake", check: func(checkCtx context.Context, tx *sql.Tx) error {
		cancel(cause)
		_, err := tx.ExecContext(checkCtx, "CHECK")
		return err
	}}
	err := newTestRunner(t, db, dialect).Run(ctx, sql.TxOptions{}, func(ctx context.Context, tx *Tx) error {
		_ = tx.QueryRowContext(ctx, "SELECT 1").Scan(new(int))
		_, err := tx.ExecContext(context.WithoutCancel(ctx), "LATER")
		assertContextError(t, err, ctx)
		return nil
	})
	if !errors.Is(err, context.Canceled) || errors.Is(err, ErrTxLost) || errors.Is(err, sql.ErrTxDone) {
		t.Errorf("Run = %v, want only context.Canceled", err)
	}
}

func TestCanceledTransactionRefusesDetachedCalls(t *testing.T) {
	t.Parallel()
	fake, db := newFakeDB(t)
	ctx, cancel := context.WithCancelCause(t.Context())
	defer cancel(nil)
	checks := 0
	dialect := &fakeDialect{check: func(context.Context, *sql.Tx) error {
		checks++
		return nil
	}}
	err := newTestRunner(t, db, dialect).Run(ctx, sql.TxOptions{}, func(ctx context.Context, tx *Tx) error {
		_ = tx.QueryRowContext(ctx, "FIRST").Scan(new(int))
		cancel(errors.New("transaction canceled"))
		detached := context.WithoutCancel(ctx)
		_, err := tx.ExecContext(detached, "LATER")
		assertContextError(t, err, ctx)
		queryExpectError(t, tx, detached, "LATER", context.Cause(ctx))
		assertContextError(t, tx.QueryRowContext(detached, "LATER").Scan(new(int)), ctx)
		assertContextError(t, tx.Savepoint(detached, func(context.Context, *Tx) error {
			t.Error("savepoint callback ran after cancellation")
			return nil
		}), ctx)
		return nil
	})
	assertContextError(t, err, ctx)
	statements, _, _, _ := fake.snapshot()
	if checks != 0 || !slices.Equal(statements, []string{"FIRST"}) {
		t.Errorf("checks = %d, statements = %v; want no checks and only FIRST", checks, statements)
	}
}
