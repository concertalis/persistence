package persistence

import (
	"context"
	"database/sql"
	"errors"
	"fmt"
	"runtime"
	"strings"
	"sync"
	"testing"
	"time"
)

func newTestRunner(t *testing.T, db *sql.DB, dialect *fakeDialect, opts ...Option) *Runner {
	t.Helper()
	if dialect == nil {
		dialect = &fakeDialect{name: "fake"}
	}
	runner, err := NewRunner(db, dialect, opts...)
	if err != nil {
		t.Fatalf("NewRunner: %v", err)
	}
	return runner
}

func assertContextError(t *testing.T, err error, ctx context.Context) {
	t.Helper()
	if err == nil {
		t.Fatal("error is nil, want context error")
	}
	if ctx.Err() == nil {
		t.Fatal("context is not done")
	}
	if !errors.Is(err, ctx.Err()) {
		t.Errorf("error %v does not satisfy errors.Is(err, ctx.Err() = %v)", err, ctx.Err())
	}
	if cause := context.Cause(ctx); cause != nil && !errors.Is(err, cause) {
		t.Errorf("error %v does not carry context.Cause(ctx) = %v", err, cause)
	}
}

func queryExpectError(t *testing.T, tx *Tx, ctx context.Context, query string, want error) {
	t.Helper()
	rows, err := tx.QueryContext(ctx, query)
	if !errors.Is(err, want) {
		t.Errorf("QueryContext(%q) error = %v, want %v", query, err, want)
	}
	if rows != nil {
		defer func() {
			if closeErr := rows.Close(); closeErr != nil {
				t.Errorf("rows.Close() = %v", closeErr)
			}
		}()
		if rowsErr := rows.Err(); rowsErr != nil {
			t.Errorf("rows.Err() = %v", rowsErr)
		}
	}
}

type recordingObserver struct {
	observations []Observation
	mu           sync.Mutex
}

func (o *recordingObserver) Observe(obs Observation) {
	o.mu.Lock()
	defer o.mu.Unlock()
	o.observations = append(o.observations, obs)
}

func (o *recordingObserver) snapshot() []Observation {
	o.mu.Lock()
	defer o.mu.Unlock()
	return append([]Observation(nil), o.observations...)
}

func TestNewRunnerValidatesArguments(t *testing.T) {
	t.Parallel()
	fake, db := newFakeDB(t)
	runner := newTestRunner(t, db, nil)
	if runner == nil {
		t.Fatal("NewRunner returned nil runner")
	}
	if _, err := NewRunner(nil, &fakeDialect{name: "fake"}); err == nil {
		t.Fatal("NewRunner accepted a nil database")
	}
	var nilDB *sql.DB
	if _, err := NewRunner(nilDB, &fakeDialect{name: "fake"}); err == nil {
		t.Fatal("NewRunner accepted a typed nil database")
	}
	if _, err := NewRunner(db, nil); err == nil {
		t.Fatal("NewRunner accepted a nil dialect")
	}
	var nilDialect *fakeDialect
	if _, err := NewRunner(db, nilDialect); err == nil {
		t.Fatal("NewRunner accepted a typed nil dialect")
	}
	if err := runner.Run(context.Background(), sql.TxOptions{}, nil); err == nil {
		t.Fatal("Run accepted a nil callback")
	}
	if got, err := runner.RunValue[int](context.Background(), sql.TxOptions{}, nil); err == nil || got != 0 {
		t.Fatalf("RunValue(nil) = %d, %v; want 0, error", got, err)
	}
	if statements, begins, commits, rollbacks := fake.snapshot(); begins != 0 || commits != 0 || rollbacks != 0 || len(statements) != 0 {
		t.Fatalf("nil arguments touched the database: statements=%v begins=%d commits=%d rollbacks=%d", statements, begins, commits, rollbacks)
	}
}

func TestRunCommitsOnNil(t *testing.T) {
	t.Parallel()
	fake, db := newFakeDB(t)
	observer := &recordingObserver{}
	runner := newTestRunner(t, db, &fakeDialect{name: "fake"}, WithObserver(observer))
	ctx := context.Background()
	options := sql.TxOptions{Isolation: sql.LevelSerializable, ReadOnly: true}
	var sawTx bool
	err := runner.Run(ctx, options, func(callbackCtx context.Context, tx *Tx) error {
		if callbackCtx != ctx {
			t.Error("callback context is not the transaction context")
		}
		if tx == nil {
			t.Fatal("callback received nil Tx")
		}
		sawTx = true
		if _, execErr := tx.ExecContext(callbackCtx, "INSERT 1"); execErr != nil {
			return execErr
		}
		return nil
	})
	if err != nil {
		t.Fatalf("Run: %v", err)
	}
	if !sawTx {
		t.Fatal("callback did not run")
	}
	statements, begins, commits, rollbacks := fake.snapshot()
	if begins != 1 || commits != 1 || rollbacks != 0 {
		t.Fatalf("begins=%d commits=%d rollbacks=%d, want 1,1,0", begins, commits, rollbacks)
	}
	if len(statements) != 1 || statements[0] != "INSERT 1" {
		t.Fatalf("statements = %v", statements)
	}
	fake.mu.Lock()
	gotOptions := fake.begins[0]
	fake.mu.Unlock()
	if gotOptions != options {
		t.Errorf("BeginTx options = %+v, want %+v", gotOptions, options)
	}
	observations := observer.snapshot()
	if len(observations) != 2 {
		t.Fatalf("observations = %v, want start and commit", observations)
	}
	if observations[0].Event != EventTransactionStart || observations[0].Depth != 0 || observations[0].ErrorKind != ErrorNone {
		t.Errorf("start observation = %+v", observations[0])
	}
	if observations[1].Event != EventTransactionCommit || observations[1].Depth != 0 || observations[1].ErrorKind != ErrorNone {
		t.Errorf("commit observation = %+v", observations[1])
	}
	if observations[1].Duration < 0 {
		t.Errorf("commit duration = %v, want non-negative", observations[1].Duration)
	}
}

func TestRunValueReturnsValueOnSuccessAndZeroOnError(t *testing.T) {
	t.Parallel()
	fake, db := newFakeDB(t)
	runner := newTestRunner(t, db, nil)
	ctx := context.Background()
	value, err := runner.RunValue(ctx, sql.TxOptions{}, func(_ context.Context, tx *Tx) (int, error) {
		if _, execErr := tx.ExecContext(ctx, "INSERT 1"); execErr != nil {
			return 0, execErr
		}
		return 42, nil
	})
	if err != nil || value != 42 {
		t.Fatalf("RunValue success = %d, %v; want 42, nil", value, err)
	}
	callbackErr := errors.New("callback failed")
	value, err = runner.RunValue(ctx, sql.TxOptions{}, func(_ context.Context, tx *Tx) (int, error) {
		if _, execErr := tx.ExecContext(ctx, "INSERT 2"); execErr != nil {
			return 0, execErr
		}
		return 99, callbackErr
	})
	if !errors.Is(err, callbackErr) || value != 0 {
		t.Fatalf("RunValue error = %d, %v; want 0, %v", value, err, callbackErr)
	}
	_, _, commits, rollbacks := fake.snapshot()
	if commits != 1 || rollbacks != 1 {
		t.Fatalf("commits=%d rollbacks=%d, want 1,1", commits, rollbacks)
	}
}

func TestRunRollsBackOnErrorAndKeepsCauses(t *testing.T) {
	t.Parallel()
	fake, db := newFakeDB(t)
	observer := &recordingObserver{}
	runner := newTestRunner(t, db, nil, WithObserver(observer))
	callbackErr := errors.New("callback failed")
	wrapped := fmt.Errorf("outer: %w", callbackErr)
	rollbackErr := errors.New("rollback failed")
	fake.setRollbackHook(func() error { return rollbackErr })
	err := runner.Run(context.Background(), sql.TxOptions{}, func(ctx context.Context, tx *Tx) error {
		if _, execErr := tx.ExecContext(ctx, "INSERT 1"); execErr != nil {
			return execErr
		}
		return wrapped
	})
	if !errors.Is(err, callbackErr) {
		t.Errorf("error %v does not contain callback error", err)
	}
	if errors.Is(err, sql.ErrTxDone) {
		t.Errorf("error %v reports sql.ErrTxDone", err)
	}
	// database/sql does not expose a rollback error through Run yet in this
	// branch only if the rollback failed. The fake returns rollbackErr.
	if !errors.Is(err, rollbackErr) {
		t.Errorf("error %v does not contain rollback error", err)
	}
	statements, begins, commits, rollbacks := fake.snapshot()
	if begins != 1 || commits != 0 || rollbacks != 1 || len(statements) != 1 {
		t.Fatalf("begins=%d commits=%d rollbacks=%d statements=%v", begins, commits, rollbacks, statements)
	}
	observations := observer.snapshot()
	if len(observations) != 2 || observations[0].Event != EventTransactionStart || observations[1].Event != EventTransactionRollback {
		t.Fatalf("observations = %v", observations)
	}
	if observations[1].ErrorKind != ErrorRollback {
		t.Errorf("rollback error kind = %q, want %q", observations[1].ErrorKind, ErrorRollback)
	}
}

func TestRunRollsBackOnPanicWithOriginalValue(t *testing.T) {
	t.Parallel()
	fake, db := newFakeDB(t)
	observer := &recordingObserver{}
	runner := newTestRunner(t, db, nil, WithObserver(observer))
	panicValue := &struct{ marker string }{marker: "original panic"}
	var captured *Tx
	var recovered any
	func() {
		defer func() { recovered = recover() }()
		_ = runner.Run(context.Background(), sql.TxOptions{}, func(ctx context.Context, tx *Tx) error {
			captured = tx
			_, _ = tx.ExecContext(ctx, "INSERT 1")
			panic(panicValue)
		})
	}()
	if recovered != panicValue {
		t.Fatalf("recovered panic = %v, want original value %v", recovered, panicValue)
	}
	_, begins, commits, rollbacks := fake.snapshot()
	if begins != 1 || commits != 0 || rollbacks != 1 {
		t.Fatalf("begins=%d commits=%d rollbacks=%d, want 1,0,1", begins, commits, rollbacks)
	}
	observations := observer.snapshot()
	if len(observations) != 2 || observations[1].Event != EventTransactionRollback || observations[1].ErrorKind != ErrorCallback {
		t.Fatalf("observations = %v", observations)
	}
	if _, err := captured.ExecContext(context.Background(), "INSERT 2"); !errors.Is(err, ErrTxClosed) {
		t.Fatalf("captured Tx after panic = %v, want ErrTxClosed", err)
	}
}

func TestRunRollsBackOnGoexit(t *testing.T) {
	t.Parallel()
	fake, db := newFakeDB(t)
	runner := newTestRunner(t, db, nil)
	done := make(chan struct{})
	started := make(chan struct{})
	go func() {
		defer close(done)
		_ = runner.Run(context.Background(), sql.TxOptions{}, func(ctx context.Context, tx *Tx) error {
			_, _ = tx.ExecContext(ctx, "INSERT 1")
			close(started)
			runtime.Goexit()
			return nil
		})
		close(started)
	}()
	select {
	case <-done:
	case <-time.After(5 * time.Second):
		t.Fatal("Goexit callback did not end")
	}
	_, begins, commits, rollbacks := fake.snapshot()
	if begins != 1 || commits != 0 || rollbacks != 1 {
		t.Fatalf("begins=%d commits=%d rollbacks=%d, want 1,0,1", begins, commits, rollbacks)
	}
}

type exitingObserver EventKind

func (e exitingObserver) Observe(obs Observation) {
	if obs.Event == EventKind(e) {
		runtime.Goexit()
	}
}

func TestTransactionStartObserverGoexitRollsBack(t *testing.T) {
	t.Parallel()
	fake, db := newFakeDB(t)
	ctx, cancel := context.WithCancel(t.Context())
	defer cancel()
	runner := newTestRunner(t, db, nil, WithObserver(exitingObserver(EventTransactionStart)))
	done := make(chan struct{})
	go func() {
		defer close(done)
		_ = runner.Run(ctx, sql.TxOptions{}, func(context.Context, *Tx) error {
			t.Error("callback ran after observer exited")
			return nil
		})
	}()
	<-done
	_, begins, commits, rollbacks := fake.snapshot()
	if begins != 1 || commits != 0 || rollbacks != 1 {
		t.Errorf("begins=%d commits=%d rollbacks=%d, want 1,0,1", begins, commits, rollbacks)
	}
	cancel()
	waitFakeRollback(t, fake)
}

func TestRunIgnoresErrTxDoneFromRollbackAlreadyDone(t *testing.T) {
	t.Parallel()
	fake, db := newFakeDB(t)
	runner := newTestRunner(t, db, nil)
	callbackErr := errors.New("callback failed")
	cause := errors.New("custom cancellation cause")
	rolledBack := make(chan struct{})
	fake.setRollbackHook(func() error {
		close(rolledBack)
		return nil
	})
	ctx, cancel := context.WithCancelCause(context.Background())
	err := runner.Run(ctx, sql.TxOptions{}, func(_ context.Context, _ *Tx) error {
		cancel(cause)
		<-rolledBack
		return callbackErr
	})
	if !errors.Is(err, callbackErr) {
		t.Errorf("error %v does not contain callback error", err)
	}
	assertContextError(t, err, ctx)
	if errors.Is(err, sql.ErrTxDone) {
		t.Errorf("error %v reports sql.ErrTxDone", err)
	}
	_, _, commits, rollbacks := fake.snapshot()
	if commits != 0 || rollbacks != 1 {
		t.Fatalf("commits=%d rollbacks=%d, want 0,1", commits, rollbacks)
	}
}

func TestRunCancelBeforeBegin(t *testing.T) {
	t.Parallel()
	fake, db := newFakeDB(t)
	dialect := &fakeDialect{name: "fake"}
	observer := &recordingObserver{}
	runner := newTestRunner(t, db, dialect, WithObserver(observer))
	ctx, cancel := context.WithCancelCause(context.Background())
	cause := errors.New("cancelled before begin")
	cancel(cause)
	err := runner.Run(ctx, sql.TxOptions{}, func(context.Context, *Tx) error {
		t.Error("callback ran after cancellation before begin")
		return nil
	})
	assertContextError(t, err, ctx)
	if !errors.Is(err, cause) {
		t.Errorf("error %v does not carry cause", err)
	}
	_, begins, commits, rollbacks := fake.snapshot()
	if begins != 0 || commits != 0 || rollbacks != 0 {
		t.Fatalf("begins=%d commits=%d rollbacks=%d, want 0,0,0", begins, commits, rollbacks)
	}
	if len(observer.snapshot()) != 0 {
		t.Fatalf("observations = %v, want none", observer.snapshot())
	}
}

func TestRunCancelDuringStatement(t *testing.T) {
	t.Parallel()
	fake, db := newFakeDB(t)
	runner := newTestRunner(t, db, nil)
	started := make(chan struct{})
	rolledBack := make(chan struct{})
	fake.setExecHook(func(ctx context.Context, _ string) error {
		close(started)
		<-ctx.Done()
		return ctx.Err()
	})
	fake.setRollbackHook(func() error {
		close(rolledBack)
		return nil
	})
	ctx, cancel := context.WithCancelCause(context.Background())
	cause := errors.New("cancel during statement")
	result := make(chan error, 1)
	go func() {
		result <- runner.Run(ctx, sql.TxOptions{}, func(callbackCtx context.Context, tx *Tx) error {
			_, execErr := tx.ExecContext(callbackCtx, "BLOCKING")
			return execErr
		})
	}()
	<-started
	cancel(cause)
	err := <-result
	assertContextError(t, err, ctx)
	if !errors.Is(err, cause) {
		t.Errorf("error %v does not carry cause", err)
	}
	<-rolledBack
	_, _, commits, rollbacks := fake.snapshot()
	if commits != 0 || rollbacks != 1 {
		t.Fatalf("commits=%d rollbacks=%d, want 0,1", commits, rollbacks)
	}
}

func TestRunCancelBetweenStatementsRollsBackInsteadOfCommit(t *testing.T) {
	t.Parallel()
	fake, db := newFakeDB(t)
	observer := &recordingObserver{}
	runner := newTestRunner(t, db, nil, WithObserver(observer))
	rolledBack := make(chan struct{})
	fake.setRollbackHook(func() error {
		close(rolledBack)
		return nil
	})
	ctx, cancel := context.WithCancelCause(context.Background())
	cause := errors.New("cancel before commit")
	err := runner.Run(ctx, sql.TxOptions{}, func(callbackCtx context.Context, tx *Tx) error {
		if _, execErr := tx.ExecContext(callbackCtx, "INSERT 1"); execErr != nil {
			return execErr
		}
		cancel(cause)
		return nil
	})
	assertContextError(t, err, ctx)
	if !errors.Is(err, cause) {
		t.Errorf("error %v does not carry cause", err)
	}
	if errors.Is(err, sql.ErrTxDone) {
		t.Errorf("error %v reports sql.ErrTxDone", err)
	}
	<-rolledBack
	_, _, commits, rollbacks := fake.snapshot()
	if commits != 0 || rollbacks != 1 {
		t.Fatalf("commits=%d rollbacks=%d, want 0,1", commits, rollbacks)
	}
	observations := observer.snapshot()
	if len(observations) != 2 || observations[1].Event != EventTransactionRollback || observations[1].ErrorKind != ErrorCanceled {
		t.Fatalf("observations = %v", observations)
	}
}

func TestRunCommitErrorWrapsErrCommit(t *testing.T) {
	t.Parallel()
	fake, db := newFakeDB(t)
	observer := &recordingObserver{}
	runner := newTestRunner(t, db, nil, WithObserver(observer))
	commitErr := errors.New("connection dropped during commit")
	fake.setCommitHook(func() error { return commitErr })
	err := runner.Run(context.Background(), sql.TxOptions{}, func(ctx context.Context, tx *Tx) error {
		_, execErr := tx.ExecContext(ctx, "INSERT 1")
		return execErr
	})
	if !errors.Is(err, ErrCommit) {
		t.Errorf("error %v does not wrap ErrCommit", err)
	}
	if !errors.Is(err, commitErr) {
		t.Errorf("error %v does not keep commit cause", err)
	}
	_, _, commits, rollbacks := fake.snapshot()
	if commits != 1 || rollbacks != 0 {
		t.Fatalf("commits=%d rollbacks=%d, want 1,0", commits, rollbacks)
	}
	observations := observer.snapshot()
	if len(observations) != 2 || observations[1].Event != EventTransactionCommit || observations[1].ErrorKind != ErrorCommit {
		t.Fatalf("observations = %v", observations)
	}
}

func TestCommitErrorAfterContextEndedKeepsContextCause(t *testing.T) {
	t.Parallel()
	ctx, cancel := context.WithCancelCause(context.Background())
	cause := errors.New("cancel at commit")
	cancel(cause)
	commitErr := errors.New("commit failed")
	err := commitFailure(ctx, commitErr)
	assertContextError(t, err, ctx)
	if !errors.Is(err, commitErr) {
		t.Errorf("error %v does not keep commit error", err)
	}
	if !errors.Is(err, ErrCommit) {
		t.Errorf("error %v does not wrap ErrCommit", err)
	}

	err = commitFailure(ctx, sql.ErrTxDone)
	assertContextError(t, err, ctx)
	if errors.Is(err, sql.ErrTxDone) {
		t.Errorf("error %v reports sql.ErrTxDone", err)
	}
	if errors.Is(err, ErrCommit) {
		t.Errorf("error %v wraps ErrCommit after database/sql already rolled back", err)
	}
}

func TestConfirmedCommitSucceedsDespiteCancellation(t *testing.T) {
	t.Parallel()
	fake, db := newFakeDB(t)
	ctx, cancel := context.WithCancel(t.Context())
	defer cancel()
	fake.setCommitHook(func() error { cancel(); return nil })
	err := newTestRunner(t, db, nil).Run(ctx, sql.TxOptions{}, func(context.Context, *Tx) error { return nil })
	if err != nil || ctx.Err() == nil {
		t.Errorf("Run = %v, context error = %v; want success despite cancellation", err, ctx.Err())
	}
}

func TestRunValueReturnsZeroOnCommitFailure(t *testing.T) {
	t.Parallel()
	fake, db := newFakeDB(t)
	failed := errors.New("commit failed")
	fake.setCommitHook(func() error { return failed })
	value, err := newTestRunner(t, db, nil).RunValue(t.Context(), sql.TxOptions{}, func(context.Context, *Tx) (int, error) {
		return 42, nil
	})
	if value != 0 || !errors.Is(err, ErrCommit) || !errors.Is(err, failed) {
		t.Errorf("RunValue = %d, %v; want zero, ErrCommit and driver error", value, err)
	}
}

func TestRunRefusedOptionsKeepCancellation(t *testing.T) {
	t.Parallel()
	fake, db := newFakeDB(t)
	refused := errors.New("options refused")
	ctx, cancel := context.WithCancelCause(t.Context())
	cancel(errors.New("shutdown"))
	err := newTestRunner(t, db, &fakeDialect{checkErr: refused}).Run(ctx, sql.TxOptions{}, func(context.Context, *Tx) error {
		t.Error("callback ran after refused options")
		return nil
	})
	assertContextError(t, err, ctx)
	if _, begins, _, _ := fake.snapshot(); begins != 0 || !errors.Is(err, refused) {
		t.Errorf("begins = %d, error = %v; want no begin and the option error", begins, err)
	}
}

func TestRunCheckOptionsBeforeBegin(t *testing.T) {
	t.Parallel()
	fake, db := newFakeDB(t)
	checkErr := errors.New("read-only refused")
	dialect := &fakeDialect{name: "fake", checkErr: checkErr}
	observer := &recordingObserver{}
	runner := newTestRunner(t, db, dialect, WithObserver(observer))
	opts := sql.TxOptions{ReadOnly: true}
	err := runner.Run(context.Background(), opts, func(context.Context, *Tx) error {
		t.Error("callback ran after refused options")
		return nil
	})
	if !errors.Is(err, checkErr) {
		t.Fatalf("error = %v, want check error", err)
	}
	_, begins, commits, rollbacks := fake.snapshot()
	if begins != 0 || commits != 0 || rollbacks != 0 {
		t.Fatalf("begins=%d commits=%d rollbacks=%d, want 0,0,0", begins, commits, rollbacks)
	}
	if dialect.checks != 1 || len(dialect.checkOpts) != 1 || dialect.checkOpts[0] != opts {
		t.Fatalf("CheckOptions calls = %d, options = %v", dialect.checks, dialect.checkOpts)
	}
	if len(observer.snapshot()) != 0 {
		t.Fatalf("observations = %v, want none", observer.snapshot())
	}
}

func TestRunBeginErrorIsReturned(t *testing.T) {
	t.Parallel()
	fake, db := newFakeDB(t)
	observer := &recordingObserver{}
	runner := newTestRunner(t, db, nil, WithObserver(observer))
	beginErr := errors.New("begin refused")
	fake.setBeginHook(func(context.Context, *sql.TxOptions) error { return beginErr })
	err := runner.Run(context.Background(), sql.TxOptions{}, func(context.Context, *Tx) error {
		t.Error("callback ran after begin error")
		return nil
	})
	if !errors.Is(err, beginErr) {
		t.Fatalf("error = %v, want begin error", err)
	}
	_, begins, commits, rollbacks := fake.snapshot()
	if begins != 1 || commits != 0 || rollbacks != 0 {
		t.Fatalf("begins=%d commits=%d rollbacks=%d, want 1,0,0", begins, commits, rollbacks)
	}
	if len(observer.snapshot()) != 0 {
		t.Fatalf("observations = %v, want none", observer.snapshot())
	}
}

func TestTxAfterRunReturnsErrorsAndNeverPanics(t *testing.T) {
	t.Parallel()
	fake, db := newFakeDB(t)
	runner := newTestRunner(t, db, nil)
	var captured *Tx
	err := runner.Run(context.Background(), sql.TxOptions{}, func(callbackCtx context.Context, tx *Tx) error {
		captured = tx
		_, execErr := tx.ExecContext(callbackCtx, "INSERT 1")
		return execErr
	})
	if err != nil {
		t.Fatalf("Run: %v", err)
	}
	ctx, cancel := context.WithCancel(t.Context())
	cancel()
	if _, err := captured.ExecContext(ctx, "INSERT 2"); !errors.Is(err, ErrTxClosed) {
		t.Errorf("ExecContext after Run = %v, want ErrTxClosed", err)
	}
	queryExpectError(t, captured, ctx, "SELECT 1", ErrTxClosed)
	if err := captured.QueryRowContext(ctx, "SELECT 1").Scan(new(int)); !errors.Is(err, ErrTxClosed) {
		t.Errorf("QueryRowContext.Scan after Run = %v, want ErrTxClosed", err)
	}
	if err := captured.Savepoint(ctx, func(context.Context, *Tx) error { return nil }); !errors.Is(err, ErrTxClosed) {
		t.Errorf("Savepoint after Run = %v, want ErrTxClosed", err)
	}
	statements, _, _, _ := fake.snapshot()
	if len(statements) != 1 || statements[0] != "INSERT 1" {
		t.Fatalf("statements after Run = %v, want only the callback statement", statements)
	}
}

func TestObserverSeesNoSQLArgumentsOrErrorText(t *testing.T) {
	t.Parallel()
	_, db := newFakeDB(t)
	observer := &recordingObserver{}
	runner := newTestRunner(t, db, nil, WithObserver(observer))
	secretSQL := "INSERT INTO secrets VALUES ('query-secret-marker')"
	secretArg := "argument-secret-marker"
	secretErr := errors.New("callback-error-secret-marker")
	err := runner.Run(context.Background(), sql.TxOptions{}, func(ctx context.Context, tx *Tx) error {
		_, _ = tx.ExecContext(ctx, secretSQL, secretArg)
		return secretErr
	})
	if !errors.Is(err, secretErr) {
		t.Fatalf("Run error = %v, want callback error", err)
	}
	observations := observer.snapshot()
	if len(observations) != 2 {
		t.Fatalf("observations = %v", observations)
	}
	for _, obs := range observations {
		text := fmt.Sprintf("%+v", obs)
		for _, marker := range []string{secretSQL, secretArg, secretErr.Error(), "query-secret-marker", "argument-secret-marker", "callback-error-secret-marker"} {
			if strings.Contains(text, marker) {
				t.Errorf("observation %q contains secret %q", text, marker)
			}
		}
	}
}

type panickingObserver struct{}

func (panickingObserver) Observe(Observation) { panic("observer panic") }

func TestObserverPanicDoesNotChangeResult(t *testing.T) {
	t.Parallel()
	fake, db := newFakeDB(t)
	runner := newTestRunner(t, db, nil, WithObserver(panickingObserver{}))
	err := runner.Run(context.Background(), sql.TxOptions{}, func(callbackCtx context.Context, tx *Tx) error {
		_, execErr := tx.ExecContext(callbackCtx, "INSERT 1")
		return execErr
	})
	if err != nil {
		t.Fatalf("Run with panicking observer = %v, want nil", err)
	}
	_, _, commits, _ := fake.snapshot()
	if commits != 1 {
		t.Fatalf("commits = %d, want 1", commits)
	}
	callbackErr := errors.New("callback failed")
	err = runner.Run(context.Background(), sql.TxOptions{}, func(context.Context, *Tx) error {
		return callbackErr
	})
	if !errors.Is(err, callbackErr) {
		t.Fatalf("Run with panicking observer = %v, want callback error", err)
	}
}

func TestRunnerIsConflictDelegatesToDialect(t *testing.T) {
	t.Parallel()
	_, db := newFakeDB(t)
	conflict := errors.New("deadlock")
	dialect := &fakeDialect{name: "fake", conflicts: []error{conflict}}
	runner := newTestRunner(t, db, dialect)
	if !runner.IsConflict(fmt.Errorf("wrapped: %w", conflict)) {
		t.Fatal("IsConflict did not detect wrapped conflict")
	}
	if runner.IsConflict(errors.New("other")) || runner.IsConflict(nil) {
		t.Fatal("IsConflict reported a non-conflict")
	}
}
