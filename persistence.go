package persistence

import (
	"context"
	"database/sql"
	"errors"
	"reflect"
	"slices"
	"time"
)

// Querier is the standard-library query surface shared by *sql.DB, *sql.Tx,
// *sql.Conn and *Tx.
type Querier interface {
	ExecContext(ctx context.Context, query string, args ...any) (sql.Result, error)
	QueryContext(ctx context.Context, query string, args ...any) (*sql.Rows, error)
	QueryRowContext(ctx context.Context, query string, args ...any) *sql.Row
}

// Beginner starts a transaction. *sql.DB and *sql.Conn satisfy it.
type Beginner interface {
	BeginTx(ctx context.Context, opts *sql.TxOptions) (*sql.Tx, error)
}

// Dialect supplies the database-specific behaviour of an adapter.
type Dialect interface {
	// Name returns the database name.
	Name() string
	// CheckOptions refuses transaction options the database would ignore.
	CheckOptions(sql.TxOptions) error
	// IsConflict reports whether a new attempt may succeed.
	IsConflict(error) bool
	// CheckTransaction returns nil while tx is still open in the database, and
	// an error when the database has ended it by itself. SQLite does that
	// after some failed statements, and would then save every later statement
	// at once. The runner calls it before the next statement, savepoint,
	// commit or rollback once a statement has failed or a query has run. After
	// an error the runner only rolls tx back, and that rollback must work. An
	// adapter whose database refuses statements after such a failure returns
	// nil.
	CheckTransaction(ctx context.Context, tx Querier) error
}

// ErrCommit reports that a commit failed and the transaction outcome is
// unknown: the data may or may not have been saved.
var ErrCommit = errors.New("persistence: commit failed; transaction outcome unknown")

// ErrTxClosed reports that a transaction handle is closed or busy with an open
// savepoint.
var ErrTxClosed = errors.New("persistence: transaction is closed")

// ErrTxLost reports that the database ended the transaction by itself, or that
// the runner could not tell whether it did. Nothing from it is saved.
var ErrTxLost = errors.New("persistence: transaction lost")

var (
	errNilCallback          = errors.New("persistence: nil transaction callback")
	errNilContext           = errors.New("persistence: nil context")
	errNilRunner            = errors.New("persistence: nil runner")
	errNilSavepointCallback = errors.New("persistence: nil savepoint callback")
	errNilDatabase          = errors.New("persistence: nil database")
	errNilDialect           = errors.New("persistence: nil dialect")
)

// EventKind names an observer event.
type EventKind string

// Observer event kinds.
const (
	EventTransactionStart    EventKind = "transaction.start"
	EventTransactionCommit   EventKind = "transaction.commit"
	EventTransactionRollback EventKind = "transaction.rollback"
	EventSavepointStart      EventKind = "savepoint.start"
	EventSavepointRollback   EventKind = "savepoint.rollback"
	EventSavepointRelease    EventKind = "savepoint.release"
)

// ErrorKind classifies the failure an observer event describes.
type ErrorKind string

// Observer error kinds.
const (
	ErrorNone      ErrorKind = ""
	ErrorCallback  ErrorKind = "callback"
	ErrorCanceled  ErrorKind = "canceled"
	ErrorCommit    ErrorKind = "commit"
	ErrorRollback  ErrorKind = "rollback"
	ErrorSavepoint ErrorKind = "savepoint"
	ErrorLost      ErrorKind = "lost"
)

// Observation is the payload-free record of one transaction event. It never
// carries SQL text, query arguments, connection strings or error messages.
type Observation struct {
	Event     EventKind
	ErrorKind ErrorKind
	Depth     int
	Duration  time.Duration
}

// Observer receives transaction events. It may be called from several
// goroutines at once when a Runner is shared.
type Observer interface {
	Observe(Observation)
}

type runnerConfig struct {
	observer Observer
}

// Option configures a Runner.
type Option func(*runnerConfig)

// WithObserver registers an observer for transaction events. A nil observer
// leaves the runner without one.
func WithObserver(observer Observer) Option {
	return func(config *runnerConfig) {
		config.observer = observer
	}
}

// joinContext joins errs with the context's error and cause when it has ended.
// It leaves out an error that an earlier one already carries.
func joinContext(ctx context.Context, errs ...error) error {
	if ctx != nil && ctx.Err() != nil {
		errs = append(errs, ctx.Err(), context.Cause(ctx))
	}
	out := make([]error, 0, len(errs))
	for _, err := range errs {
		if err == nil || slices.ContainsFunc(out, func(earlier error) bool { return errors.Is(earlier, err) }) {
			continue
		}
		out = append(out, err)
	}
	return errors.Join(out...)
}

// isNilValue reports whether v is nil, including a nil pointer or function
// stored in an interface.
func isNilValue(v any) bool {
	if v == nil {
		return true
	}
	value := reflect.ValueOf(v)
	switch value.Kind() {
	case reflect.Chan, reflect.Func, reflect.Interface, reflect.Map, reflect.Pointer, reflect.Slice:
		return value.IsNil()
	default:
		return false
	}
}
