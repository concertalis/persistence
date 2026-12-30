package persistence

import (
	"context"
	"database/sql"
	"errors"
	"sync"
)

// Tx is the explicit transaction handle passed to Run, RunValue and Savepoint
// callbacks. It has the three Querier methods and Savepoint, and no Commit or
// Rollback.
//
// A Tx is for one goroutine at a time. Using it after its transaction or
// savepoint has finished, or while a savepoint is open on it, returns an error
// and never panics.
type Tx struct {
	state  *txState
	opMu   sync.Mutex
	depth  int
	closed bool
}

type txState struct {
	ctx           context.Context
	observer      Observer
	broken        error
	dialect       Dialect
	sqlTx         *sql.Tx
	openDepth     int
	nextSavepoint int
	mu            sync.Mutex
	finished      bool
	// suspect is set once a statement has failed or a query has run, and stays
	// set: the caller sees a query's errors through its rows, the Tx does not.
	suspect bool
}

// ExecContext runs a statement in the transaction.
func (t *Tx) ExecContext(ctx context.Context, query string, args ...any) (sql.Result, error) {
	if t == nil || t.state == nil {
		return nil, ErrTxClosed
	}
	t.opMu.Lock()
	defer t.opMu.Unlock()
	if err := t.checkUsable(); err != nil {
		return nil, err
	}
	result, err := t.state.sqlTx.ExecContext(ctx, query, args...)
	if err != nil {
		t.state.markSuspect()
		err = t.state.statementError(err)
	}
	return result, err
}

// QueryContext runs a query in the transaction.
func (t *Tx) QueryContext(ctx context.Context, query string, args ...any) (*sql.Rows, error) {
	if t == nil || t.state == nil {
		return nil, ErrTxClosed
	}
	t.opMu.Lock()
	defer t.opMu.Unlock()
	if err := t.checkUsable(); err != nil {
		return nil, err
	}
	t.state.markSuspect()
	//nolint:sqlclosecheck // the caller owns and closes the returned rows.
	rows, err := t.state.sqlTx.QueryContext(ctx, query, args...)
	if err != nil {
		return nil, t.state.statementError(err)
	}
	return rows, nil
}

// QueryRowContext runs a query returning one row. When the transaction handle
// is unusable, the returned row's Scan reports that error.
func (t *Tx) QueryRowContext(ctx context.Context, query string, args ...any) *sql.Row {
	if t == nil || t.state == nil {
		return errorRow(ctx, ErrTxClosed)
	}
	t.opMu.Lock()
	defer t.opMu.Unlock()
	if err := t.checkUsable(); err != nil {
		return errorRow(ctx, err)
	}
	t.state.markSuspect()
	row := t.state.sqlTx.QueryRowContext(ctx, query, args...)
	if err := row.Err(); err != nil && t.state.ctx.Err() != nil {
		return errorRow(ctx, t.state.statementError(err))
	}
	return row
}

func (t *Tx) checkUsable() error {
	if t == nil || t.state == nil {
		return ErrTxClosed
	}
	s := t.state
	s.mu.Lock()
	err := t.usableLocked()
	s.mu.Unlock()
	if err != nil {
		return err
	}
	return s.verify()
}

func (t *Tx) usableLocked() error {
	s := t.state
	if s.broken != nil {
		return s.broken
	}
	if s.finished || t.closed || t.depth != s.openDepth {
		return ErrTxClosed
	}
	return nil
}

func (s *txState) markSuspect() {
	s.mu.Lock()
	s.suspect = true
	s.mu.Unlock()
}

// verify returns the error that ended the transaction, if any. When an earlier
// statement may have ended it, verify asks the dialect first.
func (s *txState) verify() error {
	s.mu.Lock()
	broken, suspect := s.broken, s.suspect
	s.mu.Unlock()
	if broken != nil {
		return broken
	}
	if s.ctx.Err() != nil {
		return joinContext(s.ctx)
	}
	if !suspect {
		return nil
	}
	err := s.dialect.CheckTransaction(s.ctx, s.sqlTx)
	if s.ctx.Err() != nil {
		return joinContext(s.ctx)
	}
	if err == nil {
		return nil
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	s.broken = errors.Join(ErrTxLost, err)
	return s.broken
}

// statementError puts the reason a transaction's context ended in place of
// sql.ErrTxDone, or beside another error.
func (s *txState) statementError(err error) error {
	if s.ctx.Err() == nil {
		return err
	}
	if errors.Is(err, sql.ErrTxDone) {
		return joinContext(s.ctx)
	}
	return joinContext(s.ctx, err)
}

func brokenKind(broken error) ErrorKind {
	if errors.Is(broken, ErrTxLost) {
		return ErrorLost
	}
	return ErrorSavepoint
}

func (s *txState) finishRollback() error {
	s.mu.Lock()
	s.finished = true
	s.mu.Unlock()
	err := s.sqlTx.Rollback()
	if err != nil && errors.Is(err, sql.ErrTxDone) {
		return nil
	}
	return err
}

func (s *txState) markFinished() {
	s.mu.Lock()
	s.finished = true
	s.mu.Unlock()
}
