package persistence

import (
	"context"
	"database/sql"
	"errors"
	"time"
)

// Runner runs transactions over a database and dialect. It is safe for
// concurrent use when the underlying database is.
type Runner struct {
	db       Beginner
	dialect  Dialect
	observer Observer
}

// NewRunner returns a Runner over a database and dialect. The database and
// dialect must not be nil. Options configure the runner; WithObserver(nil)
// leaves it without an observer.
func NewRunner(db Beginner, d Dialect, opts ...Option) (*Runner, error) {
	if isNilValue(db) {
		return nil, errNilDatabase
	}
	if isNilValue(d) {
		return nil, errNilDialect
	}
	config := &runnerConfig{}
	for _, opt := range opts {
		if opt != nil {
			opt(config)
		}
	}
	return &Runner{db: db, dialect: d, observer: config.observer}, nil
}

// Run runs fn in a transaction with the given options. It attempts to commit
// only when fn returns nil and the context has not ended. A confirmed commit
// returns nil even if cancellation arrives during the commit. If fn fails or
// the context ends before commit, Run rolls back and returns the error,
// joining a rollback error and any context error and cause.
// A panic in fn is re-panicked with its original value after rollback, and
// runtime.Goexit rolls back before the goroutine exits.
//
// Calling Run inside Run starts a separate transaction. On a pool with one
// connection the inner call can wait forever for the outer transaction to
// finish. Nest inside one transaction with Tx.Savepoint.
//
// The runner executes statements with the callback's context and *Tx. It does
// not return statement errors that the callback ignores: SQLite may commit the
// other rows, while PostgreSQL aborts and refuses to commit. When the database
// has ended the transaction by itself, later statements are refused and Run
// returns ErrTxLost if the transaction context is still live.
func (r *Runner) Run(ctx context.Context, options sql.TxOptions, fn func(context.Context, *Tx) error) error {
	if r == nil {
		return errNilRunner
	}
	if fn == nil {
		return errNilCallback
	}
	if ctx == nil {
		return errNilContext
	}
	if isNilValue(r.db) {
		return errNilDatabase
	}
	if isNilValue(r.dialect) {
		return errNilDialect
	}
	if err := r.dialect.CheckOptions(options); err != nil {
		if ctx.Err() != nil {
			return joinContext(ctx, err)
		}
		return err
	}
	if ctx.Err() != nil {
		return joinContext(ctx)
	}
	txStart := time.Now()
	sqlTx, err := r.db.BeginTx(ctx, &options)
	if err != nil {
		return joinContext(ctx, err)
	}
	state := &txState{sqlTx: sqlTx, ctx: ctx, dialect: r.dialect, observer: r.observer}
	root := &Tx{state: state}
	var callbackErr error
	returned := false
	func() {
		defer func() {
			if returned {
				return
			}
			recovered := recover()
			broken := state.verify()
			rbErr := state.finishRollback()
			r.observe(Observation{
				Event:     EventTransactionRollback,
				ErrorKind: rollbackErrorKind(rbErr, ctx, ErrorCallback, broken),
				Depth:     0,
				Duration:  time.Since(txStart),
			})
			if recovered != nil {
				panic(recovered)
			}
		}()
		r.observe(Observation{Event: EventTransactionStart, ErrorKind: ErrorNone, Depth: 0})
		callbackErr = fn(ctx, root)
		returned = true
	}()

	broken := state.verify()
	if callbackErr != nil {
		rbErr := state.finishRollback()
		r.observe(Observation{
			Event:     EventTransactionRollback,
			ErrorKind: rollbackErrorKind(rbErr, ctx, ErrorCallback, broken),
			Depth:     0,
			Duration:  time.Since(txStart),
		})
		return joinContext(ctx, callbackErr, broken, rbErr)
	}
	if broken != nil {
		rbErr := state.finishRollback()
		r.observe(Observation{
			Event:     EventTransactionRollback,
			ErrorKind: rollbackErrorKind(rbErr, ctx, ErrorSavepoint, broken),
			Depth:     0,
			Duration:  time.Since(txStart),
		})
		return joinContext(ctx, broken, rbErr)
	}
	if ctx.Err() != nil {
		rbErr := state.finishRollback()
		r.observe(Observation{
			Event:     EventTransactionRollback,
			ErrorKind: rollbackErrorKind(rbErr, ctx, ErrorCanceled, nil),
			Depth:     0,
			Duration:  time.Since(txStart),
		})
		return joinContext(ctx, rbErr)
	}
	commitErr := sqlTx.Commit()
	state.markFinished()
	if commitErr == nil {
		r.observe(Observation{
			Event:     EventTransactionCommit,
			ErrorKind: ErrorNone,
			Depth:     0,
			Duration:  time.Since(txStart),
		})
		return nil
	}
	if ctx.Err() != nil {
		kind := ErrorCommit
		if errors.Is(commitErr, sql.ErrTxDone) {
			kind = ErrorCanceled
		}
		r.observe(Observation{
			Event:     EventTransactionCommit,
			ErrorKind: kind,
			Depth:     0,
			Duration:  time.Since(txStart),
		})
		return commitFailure(ctx, commitErr)
	}
	r.observe(Observation{
		Event:     EventTransactionCommit,
		ErrorKind: ErrorCommit,
		Depth:     0,
		Duration:  time.Since(txStart),
	})
	return errors.Join(ErrCommit, commitErr)
}

// RunValue runs fn in a transaction and returns its value. It returns the zero
// value of T on any error.
func (r *Runner) RunValue[T any](ctx context.Context, options sql.TxOptions, fn func(context.Context, *Tx) (T, error)) (T, error) {
	var zero T
	if fn == nil {
		if r == nil {
			return zero, errNilRunner
		}
		return zero, errNilCallback
	}
	var value T
	err := r.Run(ctx, options, func(callbackCtx context.Context, tx *Tx) error {
		result, callbackErr := fn(callbackCtx, tx)
		if callbackErr != nil {
			return callbackErr
		}
		value = result
		return nil
	})
	if err != nil {
		return zero, err
	}
	return value, nil
}

// IsConflict reports whether err is a conflict for which a new attempt may
// succeed. The runner never retries automatically.
func (r *Runner) IsConflict(err error) bool {
	if r == nil || r.dialect == nil || err == nil {
		return false
	}
	return r.dialect.IsConflict(err)
}

func (r *Runner) observe(observation Observation) {
	if r == nil || r.observer == nil {
		return
	}
	defer func() {
		_ = recover()
	}()
	r.observer.Observe(observation)
}

func rollbackErrorKind(rbErr error, ctx context.Context, fallback ErrorKind, broken error) ErrorKind {
	if rbErr != nil {
		return ErrorRollback
	}
	if ctx != nil && ctx.Err() != nil {
		return ErrorCanceled
	}
	if broken != nil {
		return brokenKind(broken)
	}
	return fallback
}

func commitFailure(ctx context.Context, commitErr error) error {
	if ctx != nil && ctx.Err() != nil {
		if errors.Is(commitErr, sql.ErrTxDone) {
			return joinContext(ctx)
		}
		return joinContext(ctx, ErrCommit, commitErr)
	}
	return errors.Join(ErrCommit, commitErr)
}
