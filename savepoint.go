package persistence

import (
	"context"
	"errors"
	"fmt"
	"time"
)

// Savepoint runs fn inside a savepoint of the transaction. The runner chooses
// the savepoint name. An error, panic or runtime.Goexit in fn rolls back to
// the savepoint and releases it; the outer transaction can continue after an
// error. If ctx has ended when fn returns nil, the savepoint is rolled back
// too, and the error carries ctx's error and cause. A panic continues with its
// original value after cleanup.
//
// Rollback to and release of the savepoint use the outer transaction's
// context, not ctx. If either fails, the whole transaction is lost and every
// later use of the outer Tx and Run itself returns an error.
//
//nolint:contextcheck // savepoint management deliberately uses the outer transaction context, not ctx.
func (t *Tx) Savepoint(ctx context.Context, fn func(context.Context, *Tx) error) error {
	if t == nil || t.state == nil {
		return ErrTxClosed
	}
	if fn == nil {
		return errNilSavepointCallback
	}
	if ctx == nil {
		return errNilContext
	}
	s := t.state
	t.opMu.Lock()
	s.mu.Lock()
	err := t.usableLocked()
	s.mu.Unlock()
	if err == nil {
		err = s.verify()
	}
	if err != nil {
		t.opMu.Unlock()
		return err
	}
	s.mu.Lock()
	s.nextSavepoint++
	name := fmt.Sprintf("sp_%d", s.nextSavepoint)
	depth := t.depth + 1
	s.openDepth = depth
	outerCtx := s.ctx
	s.mu.Unlock()
	_, err = s.sqlTx.ExecContext(outerCtx, "SAVEPOINT "+name)
	t.opMu.Unlock()
	if err != nil {
		s.mu.Lock()
		s.suspect = true
		if s.openDepth == depth {
			s.openDepth = t.depth
		}
		s.mu.Unlock()
		return joinContext(outerCtx, err)
	}
	child := &Tx{state: s, depth: depth}
	start := time.Now()
	t.observeSavepoint(EventSavepointStart, depth, 0, ErrorNone)
	returned := false
	defer func() {
		if returned {
			return
		}
		recovered := recover()
		_ = t.finishFailedSavepoint(child, name, depth, start, ctx, nil)
		if recovered != nil {
			panic(recovered)
		}
	}()
	callbackErr := fn(ctx, child)
	returned = true
	if callbackErr != nil || ctx.Err() != nil {
		return t.finishFailedSavepoint(child, name, depth, start, ctx, joinContext(ctx, callbackErr))
	}
	if broken := s.verify(); broken != nil {
		return t.abandonSavepoint(child, depth, start, broken)
	}
	return t.releaseSavepoint(child, name, depth, start)
}

//nolint:contextcheck // rollback and release use the outer transaction context, not innerCtx.
func (t *Tx) finishFailedSavepoint(child *Tx, name string, depth int, start time.Time, innerCtx context.Context, cause error) error {
	s := t.state
	if broken := s.verify(); broken != nil {
		return joinContext(s.ctx, cause, t.abandonSavepoint(child, depth, start, broken))
	}
	s.mu.Lock()
	child.closed = true
	outerCtx := s.ctx
	s.mu.Unlock()
	baseKind := ErrorCallback
	if innerCtx != nil && innerCtx.Err() != nil {
		baseKind = ErrorCanceled
	}
	if cause != nil && (errors.Is(cause, context.Canceled) || errors.Is(cause, context.DeadlineExceeded)) {
		baseKind = ErrorCanceled
	}
	t.opMu.Lock()
	_, rollbackErr := s.sqlTx.ExecContext(outerCtx, "ROLLBACK TO SAVEPOINT "+name)
	var releaseErr error
	releaseAttempted := false
	if rollbackErr == nil {
		releaseAttempted = true
		_, releaseErr = s.sqlTx.ExecContext(outerCtx, "RELEASE SAVEPOINT "+name)
	}
	t.opMu.Unlock()
	broken := errors.Join(rollbackErr, releaseErr)
	if broken != nil {
		if cause != nil {
			broken = errors.Join(cause, broken)
		}
		s.mu.Lock()
		s.broken = errors.Join(s.broken, broken)
		s.openDepth = t.depth
		s.mu.Unlock()
	} else {
		s.mu.Lock()
		s.openDepth = t.depth
		s.mu.Unlock()
	}
	rollbackKind := baseKind
	if rollbackErr != nil {
		rollbackKind = ErrorSavepoint
	}
	t.observeSavepoint(EventSavepointRollback, depth, time.Since(start), rollbackKind)
	if releaseAttempted {
		releaseKind := ErrorNone
		if releaseErr != nil {
			releaseKind = ErrorSavepoint
		}
		t.observeSavepoint(EventSavepointRelease, depth, time.Since(start), releaseKind)
	}
	return joinContext(outerCtx, cause, rollbackErr, releaseErr)
}

func (t *Tx) releaseSavepoint(child *Tx, name string, depth int, start time.Time) error {
	s := t.state
	s.mu.Lock()
	child.closed = true
	outerCtx := s.ctx
	s.mu.Unlock()
	t.opMu.Lock()
	_, releaseErr := s.sqlTx.ExecContext(outerCtx, "RELEASE SAVEPOINT "+name)
	t.opMu.Unlock()
	s.mu.Lock()
	s.openDepth = t.depth
	if releaseErr != nil {
		s.broken = errors.Join(s.broken, releaseErr)
	}
	s.mu.Unlock()
	kind := ErrorNone
	if releaseErr != nil {
		kind = ErrorSavepoint
	}
	t.observeSavepoint(EventSavepointRelease, depth, time.Since(start), kind)
	if releaseErr != nil {
		return joinContext(outerCtx, releaseErr)
	}
	return nil
}

func (t *Tx) abandonSavepoint(child *Tx, depth int, start time.Time, broken error) error {
	s := t.state
	s.mu.Lock()
	child.closed = true
	s.openDepth = t.depth
	s.mu.Unlock()
	t.observeSavepoint(EventSavepointRollback, depth, time.Since(start), brokenKind(broken))
	return broken
}

func (t *Tx) observeSavepoint(event EventKind, depth int, duration time.Duration, kind ErrorKind) {
	s := t.state
	if s == nil || s.observer == nil {
		return
	}
	defer func() {
		_ = recover()
	}()
	s.observer.Observe(Observation{
		Event:     event,
		ErrorKind: kind,
		Depth:     depth,
		Duration:  duration,
	})
}
