package persistence

import (
	"context"
	"database/sql"
	"errors"
	"reflect"
	"strings"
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
	return joinErrors(errs...)
}

// joinedError is the join made by this package. Keeping it private lets
// joinErrors take apart only joins made here and leaves a caller's joined
// errors whole.
type joinedError struct {
	errs []error
}

func (e *joinedError) Error() string {
	var text strings.Builder
	for _, err := range e.errs {
		if err == nil {
			continue
		}
		if text.Len() > 0 {
			text.WriteByte('\n')
		}
		text.WriteString(err.Error())
	}
	return text.String()
}

func (e *joinedError) Unwrap() []error { return e.errs }

// joinErrors joins errors like errors.Join, flattening joins already made here
// and leaving out an error that an earlier one already carries. Comparing
// error values never panics when a type is comparable but its value is not.
func joinErrors(errs ...error) error {
	flat := make([]error, 0, len(errs))
	for _, err := range errs {
		appendErrorLeaves(&flat, err)
	}
	out := make([]error, 0, len(flat))
	for _, err := range flat {
		if containsError(out, err) {
			continue
		}
		kept := make([]error, 0, len(out)+1)
		for _, earlier := range out {
			if errorContains(err, earlier) && strings.Contains(err.Error(), earlier.Error()) {
				continue
			}
			kept = append(kept, earlier)
		}
		kept = append(kept, err)
		out = kept
	}
	if len(out) == 0 {
		return nil
	}
	return &joinedError{errs: out}
}

func appendErrorLeaves(out *[]error, err error) {
	if err == nil {
		return
	}
	//nolint:errorlint // Flatten only the joins this package made, not wrapped ones.
	if joined, ok := err.(*joinedError); ok {
		for _, child := range joined.errs {
			appendErrorLeaves(out, child)
		}
		return
	}
	*out = append(*out, err)
}

func containsError(list []error, target error) bool {
	for _, err := range list {
		if errorContains(err, target) {
			return true
		}
	}
	return false
}

func errorContains(err, target error) bool {
	if err == nil || target == nil {
		return false
	}
	if sameError(err, target) {
		return true
	}
	//nolint:errorlint // Inspect and walk the error tree like errors.Is does.
	switch x := err.(type) {
	case interface{ Unwrap() error }:
		return errorContains(x.Unwrap(), target)
	case interface{ Unwrap() []error }:
		for _, child := range x.Unwrap() {
			if errorContains(child, target) {
				return true
			}
		}
	}
	return false
}

// sameError reports whether a and b are the same error value without panicking
// on values that cannot be compared with ==. For uncomparable values it checks
// identity, never text or contents.
func sameError(a, b error) bool {
	if a == nil || b == nil {
		return a == nil && b == nil
	}
	return sameErrorValue(reflect.ValueOf(a), reflect.ValueOf(b))
}

func sameErrorValue(a, b reflect.Value) bool {
	if !a.IsValid() || !b.IsValid() {
		return !a.IsValid() && !b.IsValid()
	}
	if a.Type() != b.Type() {
		return false
	}
	if a.Comparable() && b.Comparable() {
		return a.Equal(b)
	}
	switch a.Kind() {
	case reflect.Interface:
		if a.IsNil() || b.IsNil() {
			return a.IsNil() && b.IsNil()
		}
		return sameErrorValue(a.Elem(), b.Elem())
	case reflect.Slice:
		if a.IsNil() || b.IsNil() {
			return a.IsNil() && b.IsNil()
		}
		return a.Pointer() == b.Pointer() && a.Len() == b.Len() && a.Cap() == b.Cap()
	case reflect.Map:
		if a.IsNil() || b.IsNil() {
			return a.IsNil() && b.IsNil()
		}
		return a.Pointer() == b.Pointer()
	case reflect.Func:
		return a.IsNil() && b.IsNil()
	case reflect.Struct:
		for index := range a.NumField() {
			if !sameErrorValue(a.Field(index), b.Field(index)) {
				return false
			}
		}
		return true
	case reflect.Array:
		for index := range a.Len() {
			if !sameErrorValue(a.Index(index), b.Index(index)) {
				return false
			}
		}
		return true
	default:
		return false
	}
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
