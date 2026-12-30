package persistence

import (
	"context"
	"database/sql"
	"errors"
	"runtime"
	"slices"
	"strings"
	"testing"
	"time"
)

func TestSavepointSuccessAndNesting(t *testing.T) {
	t.Parallel()
	fake, db := newFakeDB(t)
	observer := &recordingObserver{}
	runner := newTestRunner(t, db, nil, WithObserver(observer))
	err := runner.Run(context.Background(), sql.TxOptions{}, func(ctx context.Context, tx *Tx) error {
		if _, execErr := tx.ExecContext(ctx, "INSERT 1"); execErr != nil {
			return execErr
		}
		if saveErr := tx.Savepoint(ctx, func(innerCtx context.Context, inner *Tx) error {
			if _, execErr := inner.ExecContext(innerCtx, "INSERT 2"); execErr != nil {
				return execErr
			}
			return inner.Savepoint(innerCtx, func(deepCtx context.Context, deep *Tx) error {
				_, execErr := deep.ExecContext(deepCtx, "INSERT 3")
				return execErr
			})
		}); saveErr != nil {
			return saveErr
		}
		_, execErr := tx.ExecContext(ctx, "INSERT 4")
		return execErr
	})
	if err != nil {
		t.Fatalf("Run: %v", err)
	}
	statements, _, commits, _ := fake.snapshot()
	want := []string{
		"INSERT 1",
		"SAVEPOINT sp_1",
		"INSERT 2",
		"SAVEPOINT sp_2",
		"INSERT 3",
		"RELEASE SAVEPOINT sp_2",
		"RELEASE SAVEPOINT sp_1",
		"INSERT 4",
	}
	if len(statements) != len(want) {
		t.Fatalf("statements = %v, want %v", statements, want)
	}
	for i := range want {
		if statements[i] != want[i] {
			t.Fatalf("statements[%d] = %q, want %q (all: %v)", i, statements[i], want[i], statements)
		}
	}
	if commits != 1 {
		t.Fatalf("commits = %d, want 1", commits)
	}
	observations := observer.snapshot()
	var savepointStarts, savepointReleases int
	for _, obs := range observations {
		switch obs.Event {
		case EventSavepointStart:
			savepointStarts++
			if obs.Depth != 1 && obs.Depth != 2 {
				t.Errorf("savepoint start depth = %d, want 1 or 2", obs.Depth)
			}
			if obs.ErrorKind != ErrorNone {
				t.Errorf("savepoint start error kind = %q, want none", obs.ErrorKind)
			}
		case EventSavepointRelease:
			savepointReleases++
			if obs.Depth != 1 && obs.Depth != 2 {
				t.Errorf("savepoint release depth = %d, want 1 or 2", obs.Depth)
			}
			if obs.ErrorKind != ErrorNone {
				t.Errorf("savepoint release error kind = %q, want none", obs.ErrorKind)
			}
		case EventSavepointRollback:
			t.Errorf("unexpected savepoint rollback event: %+v", obs)
		}
	}
	if savepointStarts != 2 || savepointReleases != 2 {
		t.Fatalf("savepoint starts=%d releases=%d, want 2,2; observations=%v", savepointStarts, savepointReleases, observations)
	}
}

func TestSavepointErrorRollsBackAndOuterContinues(t *testing.T) {
	t.Parallel()
	fake, db := newFakeDB(t)
	observer := &recordingObserver{}
	runner := newTestRunner(t, db, nil, WithObserver(observer))
	callbackErr := errors.New("inner failed")
	var savepointErr error
	err := runner.Run(context.Background(), sql.TxOptions{}, func(ctx context.Context, tx *Tx) error {
		if _, execErr := tx.ExecContext(ctx, "INSERT 1"); execErr != nil {
			return execErr
		}
		savepointErr = tx.Savepoint(ctx, func(innerCtx context.Context, inner *Tx) error {
			if _, execErr := inner.ExecContext(innerCtx, "INSERT 2"); execErr != nil {
				return execErr
			}
			return callbackErr
		})
		if !errors.Is(savepointErr, callbackErr) {
			t.Errorf("Savepoint error = %v, want callback error", savepointErr)
		}
		if _, execErr := tx.ExecContext(ctx, "INSERT 3"); execErr != nil {
			return execErr
		}
		return nil
	})
	if err != nil {
		t.Fatalf("Run: %v", err)
	}
	statements, _, commits, _ := fake.snapshot()
	want := []string{
		"INSERT 1",
		"SAVEPOINT sp_1",
		"INSERT 2",
		"ROLLBACK TO SAVEPOINT sp_1",
		"RELEASE SAVEPOINT sp_1",
		"INSERT 3",
	}
	if len(statements) != len(want) {
		t.Fatalf("statements = %v, want %v", statements, want)
	}
	for i := range want {
		if statements[i] != want[i] {
			t.Fatalf("statements[%d] = %q, want %q", i, statements[i], want[i])
		}
	}
	if commits != 1 {
		t.Fatalf("commits = %d, want 1", commits)
	}
	var rollbackObserved bool
	for _, obs := range observer.snapshot() {
		if obs.Event == EventSavepointRollback {
			rollbackObserved = true
			if obs.Depth != 1 || obs.ErrorKind != ErrorCallback {
				t.Errorf("savepoint rollback observation = %+v", obs)
			}
		}
	}
	if !rollbackObserved {
		t.Fatal("no savepoint rollback observation")
	}
}

func TestSavepointPanicRollsBackAndRepanicsOriginalValue(t *testing.T) {
	t.Parallel()
	fake, db := newFakeDB(t)
	runner := newTestRunner(t, db, nil)
	panicValue := &struct{ marker string }{marker: "savepoint panic"}
	var recovered any
	func() {
		defer func() { recovered = recover() }()
		_ = runner.Run(context.Background(), sql.TxOptions{}, func(ctx context.Context, tx *Tx) error {
			return tx.Savepoint(ctx, func(context.Context, *Tx) error {
				panic(panicValue)
			})
		})
	}()
	if recovered != panicValue {
		t.Fatalf("recovered = %v, want original panic value %v", recovered, panicValue)
	}
	statements, _, commits, rollbacks := fake.snapshot()
	if commits != 0 || rollbacks != 1 {
		t.Fatalf("commits=%d rollbacks=%d, want 0,1", commits, rollbacks)
	}
	want := []string{
		"SAVEPOINT sp_1",
		"ROLLBACK TO SAVEPOINT sp_1",
		"RELEASE SAVEPOINT sp_1",
	}
	if len(statements) != len(want) {
		t.Fatalf("statements = %v, want %v", statements, want)
	}
	for i := range want {
		if statements[i] != want[i] {
			t.Fatalf("statements[%d] = %q, want %q", i, statements[i], want[i])
		}
	}
}

func TestSavepointGoexitRollsBackAndEndsTransaction(t *testing.T) {
	t.Parallel()
	fake, db := newFakeDB(t)
	runner := newTestRunner(t, db, nil)
	done := make(chan struct{})
	go func() {
		defer close(done)
		_ = runner.Run(context.Background(), sql.TxOptions{}, func(ctx context.Context, tx *Tx) error {
			return tx.Savepoint(ctx, func(context.Context, *Tx) error {
				runtime.Goexit()
				return nil
			})
		})
	}()
	select {
	case <-done:
	case <-time.After(5 * time.Second):
		t.Fatal("Goexit savepoint callback did not end")
	}
	statements, _, commits, rollbacks := fake.snapshot()
	if commits != 0 || rollbacks != 1 {
		t.Fatalf("commits=%d rollbacks=%d, want 0,1", commits, rollbacks)
	}
	want := []string{
		"SAVEPOINT sp_1",
		"ROLLBACK TO SAVEPOINT sp_1",
		"RELEASE SAVEPOINT sp_1",
	}
	if len(statements) != len(want) {
		t.Fatalf("statements = %v, want %v", statements, want)
	}
	for i := range want {
		if statements[i] != want[i] {
			t.Fatalf("statements[%d] = %q, want %q", i, statements[i], want[i])
		}
	}
}

func TestSavepointUsesOuterContextForRollbackAndRelease(t *testing.T) {
	t.Parallel()
	fake, db := newFakeDB(t)
	runner := newTestRunner(t, db, nil)
	innerErr := errors.New("inner statement failed")
	fake.setExecHook(func(ctx context.Context, query string) error {
		if strings.HasPrefix(query, "ROLLBACK TO SAVEPOINT") || strings.HasPrefix(query, "RELEASE SAVEPOINT") {
			if ctx.Err() != nil {
				return ctx.Err()
			}
			return nil
		}
		return nil
	})
	var savepointErr error
	err := runner.Run(context.Background(), sql.TxOptions{}, func(ctx context.Context, tx *Tx) error {
		innerCtx, cancelInner := context.WithCancel(ctx)
		savepointErr = tx.Savepoint(innerCtx, func(callbackCtx context.Context, inner *Tx) error {
			cancelInner()
			if _, execErr := inner.ExecContext(callbackCtx, "SELECT 1"); execErr == nil {
				return errors.New("statement with expired context succeeded")
			}
			return innerErr
		})
		if !errors.Is(savepointErr, innerErr) {
			t.Errorf("Savepoint error = %v, want inner error", savepointErr)
		}
		_, execErr := tx.ExecContext(ctx, "INSERT AFTER SAVEPOINT")
		return execErr
	})
	if err != nil {
		t.Fatalf("Run: %v", err)
	}
	statements, _, commits, _ := fake.snapshot()
	if commits != 1 {
		t.Fatalf("commits = %d, want 1", commits)
	}
	if got := statementsContaining(statements, "ROLLBACK TO SAVEPOINT"); len(got) != 1 {
		t.Fatalf("rollback statements = %v, all = %v", got, statements)
	}
	if got := statementsContaining(statements, "RELEASE SAVEPOINT"); len(got) != 1 {
		t.Fatalf("release statements = %v, all = %v", got, statements)
	}
	if got := statementsContaining(statements, "INSERT AFTER SAVEPOINT"); len(got) != 1 {
		t.Fatalf("outer statement after savepoint not executed: %v", statements)
	}
}

func TestSavepointRollbackFailureLosesWholeTransaction(t *testing.T) {
	t.Parallel()
	fake, db := newFakeDB(t)
	observer := &recordingObserver{}
	runner := newTestRunner(t, db, nil, WithObserver(observer))
	connectionLost := errors.New("connection lost inside savepoint")
	innerErr := errors.New("inner failed")
	fake.setExecHook(func(_ context.Context, query string) error {
		if strings.HasPrefix(query, "ROLLBACK TO SAVEPOINT") {
			return connectionLost
		}
		return nil
	})
	var outerTx *Tx
	var laterErr error
	err := runner.Run(context.Background(), sql.TxOptions{}, func(ctx context.Context, tx *Tx) error {
		outerTx = tx
		savepointErr := tx.Savepoint(ctx, func(context.Context, *Tx) error {
			return innerErr
		})
		if !errors.Is(savepointErr, innerErr) || !errors.Is(savepointErr, connectionLost) {
			t.Errorf("Savepoint error = %v, want inner error and connection lost", savepointErr)
		}
		_, laterErr = tx.ExecContext(ctx, "INSERT AFTER FAILED ROLLBACK")
		if !errors.Is(laterErr, connectionLost) {
			t.Errorf("outer Tx error = %v, want connection lost", laterErr)
		}
		return nil
	})
	if !errors.Is(err, connectionLost) {
		t.Fatalf("Run error = %v, want connection lost", err)
	}
	if !errors.Is(err, innerErr) && !errors.Is(err, ErrTxClosed) {
		// Run must fail even though the outer callback returned nil. The
		// savepoint error is kept as a cause when it was recorded.
		t.Errorf("Run error = %v does not keep a cause", err)
	}
	if _, err := outerTx.ExecContext(context.Background(), "INSERT LATER"); !errors.Is(err, connectionLost) {
		t.Errorf("outer Tx after Run = %v, want connection lost", err)
	}
	statements, _, commits, rollbacks := fake.snapshot()
	if commits != 0 || rollbacks != 1 {
		t.Fatalf("commits=%d rollbacks=%d, want 0,1", commits, rollbacks)
	}
	if got := statementsContaining(statements, "INSERT AFTER FAILED ROLLBACK"); len(got) != 0 {
		t.Fatalf("statement ran after lost transaction: %v", statements)
	}
	var sawSavepointError bool
	for _, obs := range observer.snapshot() {
		if obs.Event == EventSavepointRollback && obs.ErrorKind == ErrorSavepoint {
			sawSavepointError = true
		}
	}
	if !sawSavepointError {
		t.Fatalf("observations = %v, want savepoint rollback error observation", observer.snapshot())
	}
}

func TestSavepointReleaseFailureLosesWholeTransaction(t *testing.T) {
	t.Parallel()
	fake, db := newFakeDB(t)
	runner := newTestRunner(t, db, nil)
	releaseErr := errors.New("release failed")
	fake.setExecHook(func(_ context.Context, query string) error {
		if strings.HasPrefix(query, "RELEASE SAVEPOINT") {
			return releaseErr
		}
		return nil
	})
	var outerTx *Tx
	err := runner.Run(context.Background(), sql.TxOptions{}, func(ctx context.Context, tx *Tx) error {
		outerTx = tx
		savepointErr := tx.Savepoint(ctx, func(context.Context, *Tx) error { return nil })
		if !errors.Is(savepointErr, releaseErr) {
			t.Errorf("Savepoint error = %v, want release error", savepointErr)
		}
		_, execErr := tx.ExecContext(ctx, "INSERT AFTER FAILED RELEASE")
		if !errors.Is(execErr, releaseErr) {
			t.Errorf("outer Tx error = %v, want release error", execErr)
		}
		return nil
	})
	if !errors.Is(err, releaseErr) {
		t.Fatalf("Run error = %v, want release error", err)
	}
	if _, execErr := outerTx.ExecContext(context.Background(), "INSERT LATER"); !errors.Is(execErr, releaseErr) {
		t.Errorf("outer Tx after Run = %v, want release error", execErr)
	}
	statements, _, commits, _ := fake.snapshot()
	if commits != 0 {
		t.Fatalf("commits = %d, want 0", commits)
	}
	if got := statementsContaining(statements, "INSERT AFTER FAILED RELEASE"); len(got) != 0 {
		t.Fatalf("statement ran after lost transaction: %v", statements)
	}
}

func TestSavepointReleaseFailureAfterRollbackPreventsCommit(t *testing.T) {
	t.Parallel()
	fake, db := newFakeDB(t)
	releaseErr := errors.New("release failed")
	fake.setExecHook(func(_ context.Context, query string) error {
		if query == "RELEASE SAVEPOINT sp_1" {
			return releaseErr
		}
		return nil
	})
	err := newTestRunner(t, db, nil).Run(t.Context(), sql.TxOptions{}, func(ctx context.Context, tx *Tx) error {
		undo := errors.New("undo")
		err := tx.Savepoint(ctx, func(context.Context, *Tx) error { return undo })
		if !errors.Is(err, undo) || !errors.Is(err, releaseErr) {
			t.Errorf("Savepoint = %v, want callback and release errors", err)
		}
		return nil
	})
	_, _, commits, rollbacks := fake.snapshot()
	if !errors.Is(err, releaseErr) || commits != 0 || rollbacks != 1 {
		t.Errorf("Run = %v, commits = %d, rollbacks = %d; want release error, no commit and one rollback", err, commits, rollbacks)
	}
}

func TestOuterTxAndSecondSavepointRejectedWhileSavepointOpen(t *testing.T) {
	t.Parallel()
	fake, db := newFakeDB(t)
	runner := newTestRunner(t, db, nil)
	var child *Tx
	err := runner.Run(context.Background(), sql.TxOptions{}, func(ctx context.Context, tx *Tx) error {
		if _, execErr := tx.ExecContext(ctx, "INSERT BEFORE"); execErr != nil {
			return execErr
		}
		if saveErr := tx.Savepoint(ctx, func(innerCtx context.Context, inner *Tx) error {
			child = inner
			if _, err := tx.ExecContext(innerCtx, "OUTER EXEC"); !errors.Is(err, ErrTxClosed) {
				t.Errorf("outer ExecContext while savepoint open = %v, want ErrTxClosed", err)
			}
			queryExpectError(t, tx, innerCtx, "OUTER QUERY", ErrTxClosed)
			if err := tx.QueryRowContext(innerCtx, "OUTER ROW").Scan(new(int)); !errors.Is(err, ErrTxClosed) {
				t.Errorf("outer QueryRowContext while savepoint open = %v, want ErrTxClosed", err)
			}
			if err := tx.Savepoint(innerCtx, func(context.Context, *Tx) error { return nil }); !errors.Is(err, ErrTxClosed) {
				t.Errorf("second savepoint on outer Tx = %v, want ErrTxClosed", err)
			}
			if _, err := inner.ExecContext(innerCtx, "INNER EXEC"); err != nil {
				t.Errorf("inner ExecContext = %v", err)
			}
			return nil
		}); saveErr != nil {
			return saveErr
		}
		if _, err := tx.ExecContext(ctx, "INSERT AFTER"); err != nil {
			return err
		}
		return nil
	})
	if err != nil {
		t.Fatalf("Run: %v", err)
	}
	if _, err := child.ExecContext(context.Background(), "CHILD AFTER"); !errors.Is(err, ErrTxClosed) {
		t.Errorf("child Tx after Savepoint = %v, want ErrTxClosed", err)
	}
	if err := child.Savepoint(context.Background(), func(context.Context, *Tx) error { return nil }); !errors.Is(err, ErrTxClosed) {
		t.Errorf("child Savepoint after Savepoint = %v, want ErrTxClosed", err)
	}
	statements, _, _, _ := fake.snapshot()
	for _, forbidden := range []string{"OUTER EXEC", "OUTER QUERY", "OUTER ROW", "CHILD AFTER"} {
		if got := statementsContaining(statements, forbidden); len(got) != 0 {
			t.Errorf("forbidden statement %q ran: %v", forbidden, statements)
		}
	}
	want := []string{"INSERT BEFORE", "SAVEPOINT sp_1", "INNER EXEC", "RELEASE SAVEPOINT sp_1", "INSERT AFTER"}
	if len(statements) != len(want) {
		t.Fatalf("statements = %v, want %v", statements, want)
	}
	for i := range want {
		if statements[i] != want[i] {
			t.Fatalf("statements[%d] = %q, want %q", i, statements[i], want[i])
		}
	}
}

func TestSavepointNilCallbackReturnsError(t *testing.T) {
	t.Parallel()
	fake, db := newFakeDB(t)
	runner := newTestRunner(t, db, nil)
	var saveErr error
	err := runner.Run(context.Background(), sql.TxOptions{}, func(ctx context.Context, tx *Tx) error {
		saveErr = tx.Savepoint(ctx, nil)
		_, execErr := tx.ExecContext(ctx, "INSERT AFTER NIL")
		return execErr
	})
	if saveErr == nil {
		t.Fatal("Savepoint(nil) returned nil error")
	}
	if err != nil {
		t.Fatalf("Run: %v", err)
	}
	statements, _, commits, _ := fake.snapshot()
	if commits != 1 {
		t.Fatalf("commits = %d, want 1", commits)
	}
	if len(statements) != 1 || statements[0] != "INSERT AFTER NIL" {
		t.Fatalf("statements = %v, want only the outer statement", statements)
	}
}

func TestSavepointRollsBackWhenItsOwnContextEnded(t *testing.T) {
	t.Parallel()
	cause := errors.New("savepoint cancelled")
	callbackErr := errors.New("callback failed")
	for name, returned := range map[string]error{"nil": nil, "error": callbackErr} {
		t.Run(name, func(t *testing.T) {
			t.Parallel()
			fake, db := newFakeDB(t)
			observer := &recordingObserver{}
			runner := newTestRunner(t, db, nil, WithObserver(observer))
			err := runner.Run(context.Background(), sql.TxOptions{}, func(ctx context.Context, tx *Tx) error {
				inner, cancel := context.WithCancelCause(ctx)
				saveErr := tx.Savepoint(inner, func(context.Context, *Tx) error {
					cancel(cause)
					return returned
				})
				if !errors.Is(saveErr, context.Canceled) || !errors.Is(saveErr, cause) {
					t.Errorf("Savepoint = %v, want context.Canceled and its cause", saveErr)
				}
				if returned != nil && !errors.Is(saveErr, returned) {
					t.Errorf("Savepoint = %v, want callback error", saveErr)
				}
				_, execErr := tx.ExecContext(ctx, "INSERT AFTER")
				return execErr
			})
			if err != nil {
				t.Fatalf("Run: %v", err)
			}
			statements, _, commits, _ := fake.snapshot()
			want := []string{"SAVEPOINT sp_1", "ROLLBACK TO SAVEPOINT sp_1", "RELEASE SAVEPOINT sp_1", "INSERT AFTER"}
			if !slices.Equal(statements, want) || commits != 1 {
				t.Errorf("statements = %v, commits = %d; want %v and 1", statements, commits, want)
			}
			for _, obs := range observer.snapshot() {
				if obs.Event == EventSavepointRollback && obs.ErrorKind != ErrorCanceled {
					t.Errorf("savepoint rollback kind = %q, want canceled", obs.ErrorKind)
				}
			}
		})
	}
}
