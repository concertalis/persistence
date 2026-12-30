package persistence

import (
	"context"
	"database/sql"
	"errors"
	"fmt"
	"runtime"
	"strings"
	"testing"
	"time"
)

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

func assertCancellationError(t *testing.T, err error, ctx context.Context, tc cancelCauseCase, driverErr error) {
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
		got, ok := errors.AsType[sliceCancelCause](err)
		if !ok {
			t.Errorf("error %v does not satisfy errors.As for slice cause", err)
		} else if len(got) != 1 || got[0] != "cancel-cause-marker" {
			t.Errorf("errors.As slice cause = %v, want marker", got)
		}
	case "box":
		got, ok := errors.AsType[boxCancelCause](err)
		if !ok {
			t.Errorf("error %v does not satisfy errors.As for boxed cause", err)
		} else if !strings.Contains(got.Error(), "cancel-cause-marker") {
			t.Errorf("errors.As boxed cause = %v, want marker", got)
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
	if driverErr != nil {
		if !errors.Is(err, driverErr) {
			t.Errorf("error %v does not contain driver error %v", err, driverErr)
		}
		if got := strings.Count(err.Error(), driverErr.Error()); got != 1 {
			t.Errorf("driver error appears %d times in %q, want once", got, err.Error())
		}
	}
}

func waitFakeRollback(t *testing.T, fake *fakeDB) {
	t.Helper()
	deadline := time.Now().Add(time.Second)
	for {
		_, _, _, rollbacks := fake.snapshot()
		if rollbacks >= 1 {
			return
		}
		if !time.Now().Before(deadline) {
			t.Fatal("fake transaction rollback did not finish")
		}
		runtime.Gosched()
	}
}

func assertFakeRunUsable(t *testing.T, runner *Runner) {
	t.Helper()
	err := runner.Run(context.Background(), sql.TxOptions{}, func(ctx context.Context, tx *Tx) error {
		_, execErr := tx.ExecContext(ctx, "AFTER")
		return execErr
	})
	if err != nil {
		t.Fatalf("next Run on the same database: %v", err)
	}
}

func TestJoinContextKeepsDistinctErrorsWithSameText(t *testing.T) {
	t.Parallel()
	first := errors.New("same error text")
	second := errors.New("same error text")
	err := joinContext(context.Background(), first, second)
	if got := strings.Count(err.Error(), first.Error()); got != 2 {
		t.Errorf("same text appears %d times in %q, want twice", got, err.Error())
	}
	if !errors.Is(err, first) || !errors.Is(err, second) {
		t.Errorf("error %v does not keep both distinct errors", err)
	}
}

func TestJoinContextKeepsStandardTargets(t *testing.T) {
	t.Parallel()
	ctx, cancel := context.WithCancelCause(context.Background())
	cause := errors.New("comparable-cause-marker")
	cancel(cause)
	driverErr := errors.New("driver-error-marker")
	err := joinContext(ctx, ErrTxLost, ErrCommit, ErrTxClosed, driverErr)
	for _, target := range []error{context.Canceled, cause, driverErr, ErrTxLost, ErrCommit, ErrTxClosed} {
		if !errors.Is(err, target) {
			t.Errorf("error %v does not satisfy errors.Is for %v", err, target)
		}
	}
	if got := strings.Count(err.Error(), cause.Error()); got != 1 {
		t.Errorf("cause appears %d times in %q, want once", got, err.Error())
	}
}

func TestCancellationReportsContextOnceOnEveryPath(t *testing.T) {
	t.Parallel()
	for _, tc := range cancelCauseCases() {
		t.Run(tc.name, func(t *testing.T) {
			t.Run("before_start", func(t *testing.T) {
				t.Parallel()
				fake, db := newFakeDB(t)
				runner := newTestRunner(t, db, nil)
				ctx, cancel := context.WithCancelCause(context.Background())
				cancel(tc.cause)
				err := runner.Run(ctx, sql.TxOptions{}, func(context.Context, *Tx) error {
					t.Error("callback ran after cancellation before start")
					return nil
				})
				assertCancellationError(t, err, ctx, tc, nil)
				_, begins, commits, rollbacks := fake.snapshot()
				if begins != 0 || commits != 0 || rollbacks != 0 {
					t.Fatalf("begins=%d commits=%d rollbacks=%d, want 0,0,0", begins, commits, rollbacks)
				}
				assertFakeRunUsable(t, runner)
			})

			t.Run("during_statement", func(t *testing.T) {
				t.Parallel()
				fake, db := newFakeDB(t)
				runner := newTestRunner(t, db, nil)
				driverErr := errors.New("driver-statement-marker")
				started := make(chan struct{})
				fake.setExecHook(func(ctx context.Context, query string) error {
					if query != "BLOCKING" {
						return nil
					}
					close(started)
					<-ctx.Done()
					return driverErr
				})
				ctx, cancel := context.WithCancelCause(context.Background())
				result := make(chan error, 1)
				go func() {
					result <- runner.Run(ctx, sql.TxOptions{}, func(callbackCtx context.Context, tx *Tx) error {
						_, execErr := tx.ExecContext(callbackCtx, "BLOCKING")
						return execErr
					})
				}()
				<-started
				cancel(tc.cause)
				err := <-result
				assertCancellationError(t, err, ctx, tc, driverErr)
				waitFakeRollback(t, fake)
				_, _, commits, rollbacks := fake.snapshot()
				if commits != 0 || rollbacks != 1 {
					t.Fatalf("commits=%d rollbacks=%d, want 0,1", commits, rollbacks)
				}
				assertFakeRunUsable(t, runner)
			})

			t.Run("in_savepoint", func(t *testing.T) {
				t.Parallel()
				fake, db := newFakeDB(t)
				runner := newTestRunner(t, db, nil)
				ctx, cancel := context.WithCancelCause(context.Background())
				var saveErr error
				err := runner.Run(ctx, sql.TxOptions{}, func(callbackCtx context.Context, tx *Tx) error {
					saveErr = tx.Savepoint(callbackCtx, func(innerCtx context.Context, inner *Tx) error {
						cancel(tc.cause)
						_, execErr := inner.ExecContext(innerCtx, "FAIL IN SAVEPOINT")
						return execErr
					})
					return saveErr
				})
				assertCancellationError(t, saveErr, ctx, tc, nil)
				assertCancellationError(t, err, ctx, tc, nil)
				waitFakeRollback(t, fake)
				_, _, commits, rollbacks := fake.snapshot()
				if commits != 0 || rollbacks != 1 {
					t.Fatalf("commits=%d rollbacks=%d, want 0,1", commits, rollbacks)
				}
				assertFakeRunUsable(t, runner)
			})

			t.Run("in_nested_savepoint", func(t *testing.T) {
				t.Parallel()
				fake, db := newFakeDB(t)
				runner := newTestRunner(t, db, nil)
				ctx, cancel := context.WithCancelCause(context.Background())
				var outerErr, innerErr error
				err := runner.Run(ctx, sql.TxOptions{}, func(callbackCtx context.Context, tx *Tx) error {
					outerErr = tx.Savepoint(callbackCtx, func(outerCtx context.Context, outer *Tx) error {
						innerErr = outer.Savepoint(outerCtx, func(innerCtx context.Context, inner *Tx) error {
							cancel(tc.cause)
							_, execErr := inner.ExecContext(innerCtx, "FAIL IN INNER SAVEPOINT")
							return execErr
						})
						return innerErr
					})
					return outerErr
				})
				assertCancellationError(t, innerErr, ctx, tc, nil)
				assertCancellationError(t, outerErr, ctx, tc, nil)
				assertCancellationError(t, err, ctx, tc, nil)
				waitFakeRollback(t, fake)
				_, _, commits, rollbacks := fake.snapshot()
				if commits != 0 || rollbacks != 1 {
					t.Fatalf("commits=%d rollbacks=%d, want 0,1", commits, rollbacks)
				}
				assertFakeRunUsable(t, runner)
			})

			t.Run("on_commit", func(t *testing.T) {
				t.Parallel()
				fake, db := newFakeDB(t)
				runner := newTestRunner(t, db, nil)
				commitErr := errors.New("driver-commit-marker")
				ctx, cancel := context.WithCancelCause(context.Background())
				fake.setCommitHook(func() error {
					cancel(tc.cause)
					return commitErr
				})
				err := runner.Run(ctx, sql.TxOptions{}, func(context.Context, *Tx) error { return nil })
				assertCancellationError(t, err, ctx, tc, commitErr)
				if !errors.Is(err, ErrCommit) {
					t.Errorf("error %v does not wrap ErrCommit", err)
				}
				_, _, commits, rollbacks := fake.snapshot()
				if commits != 1 || rollbacks != 0 {
					t.Fatalf("commits=%d rollbacks=%d, want 1,0", commits, rollbacks)
				}
				fake.setCommitHook(nil)
				assertFakeRunUsable(t, runner)
			})

			t.Run("on_commit_already_done", func(t *testing.T) {
				t.Parallel()
				fake, db := newFakeDB(t)
				runner := newTestRunner(t, db, nil)
				ctx, cancel := context.WithCancelCause(context.Background())
				fake.setCommitHook(func() error {
					cancel(tc.cause)
					return sql.ErrTxDone
				})
				err := runner.Run(ctx, sql.TxOptions{}, func(context.Context, *Tx) error { return nil })
				assertCancellationError(t, err, ctx, tc, nil)
				if errors.Is(err, sql.ErrTxDone) {
					t.Errorf("error %v reports sql.ErrTxDone", err)
				}
				if errors.Is(err, ErrCommit) {
					t.Errorf("error %v wraps ErrCommit after database/sql already rolled back", err)
				}
				_, _, commits, rollbacks := fake.snapshot()
				if commits != 1 || rollbacks != 0 {
					t.Fatalf("commits=%d rollbacks=%d, want 1,0", commits, rollbacks)
				}
				fake.setCommitHook(nil)
				assertFakeRunUsable(t, runner)
			})

			t.Run("callback_returns_cause", func(t *testing.T) {
				t.Parallel()
				fake, db := newFakeDB(t)
				runner := newTestRunner(t, db, nil)
				ctx, cancel := context.WithCancelCause(context.Background())
				err := runner.Run(ctx, sql.TxOptions{}, func(callbackCtx context.Context, tx *Tx) error {
					if _, execErr := tx.ExecContext(callbackCtx, "INSERT 1"); execErr != nil {
						return execErr
					}
					cancel(tc.cause)
					return tc.cause
				})
				assertCancellationError(t, err, ctx, tc, nil)
				waitFakeRollback(t, fake)
				_, _, commits, rollbacks := fake.snapshot()
				if commits != 0 || rollbacks != 1 {
					t.Fatalf("commits=%d rollbacks=%d, want 0,1", commits, rollbacks)
				}
				assertFakeRunUsable(t, runner)
			})
		})
	}
}

func assertJoinedErrorKept(t *testing.T, err, joined error, parts ...error) {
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
	t.Parallel()
	first := errors.New("first-joined-part")
	second := errors.New("second-joined-part")

	t.Run("returned", func(t *testing.T) {
		t.Parallel()
		joined := errors.Join(first, second)
		fake, db := newFakeDB(t)
		runner := newTestRunner(t, db, nil)
		err := runner.Run(context.Background(), sql.TxOptions{}, func(context.Context, *Tx) error {
			return joined
		})
		assertJoinedErrorKept(t, err, joined, first, second)
		waitFakeRollback(t, fake)
		_, _, commits, rollbacks := fake.snapshot()
		if commits != 0 || rollbacks != 1 {
			t.Fatalf("commits=%d rollbacks=%d, want 0,1", commits, rollbacks)
		}
		assertFakeRunUsable(t, runner)
	})

	t.Run("in_savepoint", func(t *testing.T) {
		t.Parallel()
		joined := errors.Join(first, second)
		fake, db := newFakeDB(t)
		runner := newTestRunner(t, db, nil)
		var saveErr error
		err := runner.Run(context.Background(), sql.TxOptions{}, func(callbackCtx context.Context, tx *Tx) error {
			saveErr = tx.Savepoint(callbackCtx, func(context.Context, *Tx) error {
				return joined
			})
			return saveErr
		})
		assertJoinedErrorKept(t, saveErr, joined, first, second)
		assertJoinedErrorKept(t, err, saveErr, first, second)
		assertJoinedErrorKept(t, err, joined, first, second)
		waitFakeRollback(t, fake)
		_, _, commits, rollbacks := fake.snapshot()
		if commits != 0 || rollbacks != 1 {
			t.Fatalf("commits=%d rollbacks=%d, want 0,1", commits, rollbacks)
		}
		assertFakeRunUsable(t, runner)
	})

	t.Run("after_cancellation", func(t *testing.T) {
		t.Parallel()
		joined := errors.Join(first, second)
		fake, db := newFakeDB(t)
		runner := newTestRunner(t, db, nil)
		ctx, cancel := context.WithCancel(context.Background())
		err := runner.Run(ctx, sql.TxOptions{}, func(context.Context, *Tx) error {
			cancel()
			return joined
		})
		assertJoinedErrorKept(t, err, joined, first, second)
		if !errors.Is(err, context.Canceled) {
			t.Errorf("error %v does not satisfy errors.Is(err, context.Canceled)", err)
		}
		if got := strings.Count(err.Error(), context.Canceled.Error()); got != 1 {
			t.Errorf("context error appears %d times in %q, want once", got, err.Error())
		}
		waitFakeRollback(t, fake)
		_, _, commits, rollbacks := fake.snapshot()
		if commits != 0 || rollbacks != 1 {
			t.Fatalf("commits=%d rollbacks=%d, want 0,1", commits, rollbacks)
		}
		assertFakeRunUsable(t, runner)
	})

	t.Run("as_cancellation_cause", func(t *testing.T) {
		t.Parallel()
		joined := errors.Join(first, second)
		fake, db := newFakeDB(t)
		runner := newTestRunner(t, db, nil)
		ctx, cancel := context.WithCancelCause(context.Background())
		cancel(joined)
		err := runner.Run(ctx, sql.TxOptions{}, func(context.Context, *Tx) error {
			t.Error("callback ran after cancellation before start")
			return nil
		})
		assertJoinedErrorKept(t, err, joined, first, second)
		if !errors.Is(err, context.Canceled) {
			t.Errorf("error %v does not satisfy errors.Is(err, context.Canceled)", err)
		}
		if got := strings.Count(err.Error(), context.Canceled.Error()); got != 1 {
			t.Errorf("context error appears %d times in %q, want once", got, err.Error())
		}
		_, begins, commits, rollbacks := fake.snapshot()
		if begins != 0 || commits != 0 || rollbacks != 0 {
			t.Fatalf("begins=%d commits=%d rollbacks=%d, want 0,0,0", begins, commits, rollbacks)
		}
		assertFakeRunUsable(t, runner)
	})

	t.Run("contains_cancellation_cause", func(t *testing.T) {
		t.Parallel()
		cause := errors.New("cancel-cause-marker")
		joined := errors.Join(cause, second)
		fake, db := newFakeDB(t)
		runner := newTestRunner(t, db, nil)
		ctx, cancel := context.WithCancelCause(context.Background())
		err := runner.Run(ctx, sql.TxOptions{}, func(context.Context, *Tx) error {
			cancel(cause)
			return joined
		})
		assertJoinedErrorKept(t, err, joined, cause, second)
		if !errors.Is(err, context.Canceled) {
			t.Errorf("error %v does not satisfy errors.Is(err, context.Canceled)", err)
		}
		if got := strings.Count(err.Error(), context.Canceled.Error()); got != 1 {
			t.Errorf("context error appears %d times in %q, want once", got, err.Error())
		}
		waitFakeRollback(t, fake)
		_, _, commits, rollbacks := fake.snapshot()
		if commits != 0 || rollbacks != 1 {
			t.Fatalf("commits=%d rollbacks=%d, want 0,1", commits, rollbacks)
		}
		assertFakeRunUsable(t, runner)
	})
}
