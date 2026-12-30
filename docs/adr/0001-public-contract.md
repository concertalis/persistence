# ADR 0001: The Persistence public contract

- **Status:** Accepted
- **Date:** 2026-12-23
- **Deciders:** Phillarmonic Software (acceptance by the maintainer, Andy)
- **Scope:** the public API of `github.com/concertalis/persistence` for v0.1.0, and the module boundary of its adapters
- **Sources:** Concertalis ecosystem specification §1.1, §2, §6 and §14; repository policy ADR 0003 §3; the transaction probe on Go 1.27.5, PostgreSQL 18, pgx v5.13.0 and modernc.org/sqlite v1.64.0

## Context

Persistence gives the ecosystem a transaction runner over `database/sql` for
PostgreSQL and SQLite, with no mandatory ORM and no repository built into the
library. The design has to stay small enough to test without a real database in
the core module, while the adapters are tested against PostgreSQL 18 and SQLite
with the real drivers.

Several database behaviours shape the API:

- **A failed statement does not always fail the transaction.** SQLite commits
  the other rows when the application ignores a statement error, while
  PostgreSQL marks the transaction aborted and refuses to commit. The runner
  may not present these as the same behaviour; it documents the difference and
  leaves the choice of isolation and error handling to the application.
- **The drivers lie about options.** SQLite's driver accepts `ReadOnly: true`
  and writes anyway, and accepts isolation levels it does not implement.
  PostgreSQL refuses `Write Committed` and `Linearizable`. The dialect must
  check options before `BeginTx`, not let a silently ignored option look like
  it worked.
- **A cancelled context turns `Commit` into `sql.ErrTxDone`.** The runner has
  to recover the context error and its cause, because `database/sql` does not
  return them from `Commit`.
- **SQLite can end a transaction by itself.** It rolls back the whole
  transaction when a write is interrupted, for example by a statement timeout,
  and after some other errors. The connection then has no transaction, so
  every later statement is saved at once and stays saved even when the
  callback fails. `database/sql` does not notice. The runner has to.
- **Savepoints differ after a statement timeout.** A shorter context inside a
  SQLite savepoint fails a read, the savepoint rolls back and the outer
  transaction can continue; a write loses the transaction as above. In
  PostgreSQL the connection closes and the whole transaction is lost. The runner uses the outer transaction's context for
  rollback and release, and treats a failed rollback as a lost transaction.
- **Locking differs.** Two transactions that read then write make the second
  SQLite transaction fail at once with `SQLITE_BUSY` even with `busy_timeout`,
  unless `_txlock=immediate` makes the second `BeginTx` wait. PostgreSQL lets
  both succeed. Automatic retry is dangerous because a callback may have
  effects outside the database, so the application decides when to try again
  using `IsConflict`.
- **A transaction must be visible.** Hiding a transaction in a context or a
  global makes it easy to run a statement outside the intended transaction. A
  transaction is always a callback argument.

## Decision

### 1. Modules, package names and dependencies

The root module is `github.com/concertalis/persistence` with package name
`persistence`, which does not shadow a standard-library package. It imports
only the standard library in v0.1.0. The component table allows `contracts` as
a direct ecosystem dependency; nothing here needs it, so the root `go.mod`
declares no `require` and no `replace`.

The adapters are separate modules at the paths repository policy ADR 0003
names:

```text
github.com/concertalis/persistence/sqlite
github.com/concertalis/persistence/postgres
```

The plan and `SCAFFOLDING.md` called the directory `adapters/`; the accepted
ADR 0003 wins. Each adapter module requires
`github.com/concertalis/persistence v0.2.0` and uses
`replace github.com/concertalis/persistence => ../` for local builds. The
replace has no effect for people who install the modules.
The SQLite driver is `modernc.org/sqlite` because it needs no C compiler and
so works on Linux, macOS and Windows. The PostgreSQL driver is
`github.com/jackc/pgx/v5/stdlib`.

`staffetta` will not import `persistence`, because the dependency rules do not
allow it. `Querier` uses only standard-library types, so `staffetta` can
declare the same interface itself and accept a `*sql.Tx` or a
`*persistence.Tx`. A test declares that copy of the interface and assigns both
types to it.

### 2. Exported API

```go
package persistence

// *sql.DB, *sql.Tx, *sql.Conn and *Tx all satisfy it.
type Querier interface {
	ExecContext(ctx context.Context, query string, args ...any) (sql.Result, error)
	QueryContext(ctx context.Context, query string, args ...any) (*sql.Rows, error)
	QueryRowContext(ctx context.Context, query string, args ...any) *sql.Row
}

// *sql.DB and *sql.Conn satisfy it.
type Beginner interface {
	BeginTx(ctx context.Context, opts *sql.TxOptions) (*sql.Tx, error)
}

// Each adapter supplies one.
type Dialect interface {
	Name() string
	CheckOptions(sql.TxOptions) error // refuses what the database would ignore
	IsConflict(err error) bool        // true when a new attempt may succeed
	// nil while tx is still open in the database
	CheckTransaction(ctx context.Context, tx Querier) error
}

func NewRunner(db Beginner, d Dialect, opts ...Option) (*Runner, error)
func (r *Runner) Run(ctx context.Context, o sql.TxOptions, fn func(context.Context, *Tx) error) error
func (r *Runner) RunValue[T any](ctx context.Context, o sql.TxOptions, fn func(context.Context, *Tx) (T, error)) (T, error)
func (r *Runner) IsConflict(err error) bool

// Tx has the three Querier methods and no Commit or Rollback.
func (t *Tx) ExecContext(ctx context.Context, query string, args ...any) (sql.Result, error)
func (t *Tx) QueryContext(ctx context.Context, query string, args ...any) (*sql.Rows, error)
func (t *Tx) QueryRowContext(ctx context.Context, query string, args ...any) *sql.Row
func (t *Tx) Savepoint(ctx context.Context, fn func(context.Context, *Tx) error) error

func WithObserver(observer Observer) Option

var ErrCommit = errors.New("persistence: commit failed; transaction outcome unknown")
var ErrTxClosed = errors.New("persistence: transaction is closed")
var ErrTxLost = errors.New("persistence: transaction lost")

type Observer interface {
	Observe(Observation)
}

type Observation struct {
	Event     EventKind
	ErrorKind ErrorKind
	Depth     int
	Duration  time.Duration
}

type EventKind string

const (
	EventTransactionStart    EventKind = "transaction.start"
	EventTransactionCommit   EventKind = "transaction.commit"
	EventTransactionRollback EventKind = "transaction.rollback"
	EventSavepointStart      EventKind = "savepoint.start"
	EventSavepointRollback   EventKind = "savepoint.rollback"
	EventSavepointRelease    EventKind = "savepoint.release"
)

type ErrorKind string

const (
	ErrorNone      ErrorKind = ""
	ErrorCallback  ErrorKind = "callback"
	ErrorCanceled  ErrorKind = "canceled"
	ErrorCommit    ErrorKind = "commit"
	ErrorRollback  ErrorKind = "rollback"
	ErrorSavepoint ErrorKind = "savepoint"
	ErrorLost      ErrorKind = "lost"
)

type Option func(*runnerConfig) // runnerConfig is unexported
```

`NewRunner` returns an error when the database or dialect is nil. `Run` and
`RunValue` return an error when the callback or the context is nil.
`WithObserver(nil)` leaves the
runner without an observer. The runner is safe for concurrent use when the
underlying database is. A `*Tx` is for one goroutine at a time; misuse still
passes the race detector.

`Tx` has no `Commit` or `Rollback`. A `*Tx` used after `Run` returns, or while
it is busy because a savepoint is open on it, returns `ErrTxClosed` or the
transaction's terminal error and never panics. `QueryRowContext` returns a
`*sql.Row` whose `Scan` reports that error. A `*Tx` from an inner savepoint is
valid only while that savepoint's callback runs.

### 2.1 Adapter exported API

The SQLite module exports:

```go
package sqlite

func Open(path string, opts ...Option) (*sql.DB, error)
func OpenMemory(opts ...Option) (*sql.DB, error)
func Dialect() persistence.Dialect

type Option func(*config) error // config is unexported
func WithMaxOpenConns(n int) Option
func WithMaxIdleConns(n int) Option
```

`Open` treats `path` as a file name, never a connection string, and configures
every connection with foreign keys on, `busy_timeout = 5000`, WAL for files and
`_txlock=immediate`. It refuses `:memory:` and a path with a NUL character.
`OpenMemory` creates a separate in-memory database per
call with one shared connection; pool options cannot raise it above one
connection. `Dialect` accepts only the default and Serializable isolation
levels and refuses `ReadOnly`, because the SQLite driver ignores those options.
`IsConflict` matches the driver's `*sqlite.Error` busy and locked codes,
including extended codes, and never message text.

The PostgreSQL module exports:

```go
package postgres

func Open(dsn string, opts ...Option) (*sql.DB, error)
func Dialect() persistence.Dialect

type Option func(*config) error // config is unexported
func WithMaxOpenConns(n int) Option
func WithMaxIdleConns(n int) Option
```

`Open` accepts a URL or `key=value` DSN, parses it with `pgx.ParseConfig`,
opens the standard-library pool from the parsed configuration and returns no
error containing the password, including for an invalid DSN or a failed ping.
`errors.Is`, and `errors.As` for `*pgconn.PgError`, still work on a failed ping.
`Dialect` accepts the default, ReadUncommitted, ReadCommitted, RepeatableRead,
Snapshot and Serializable levels, refuses WriteCommitted and Linearizable, and
allows `ReadOnly`. `IsConflict` matches SQLSTATE `40001` and `40P01`; it is
false for `23505` and `25P02`. Both modules require Go 1.27 and the root
module through `replace github.com/concertalis/persistence => ../` for local
builds. The replace has no effect for people who install the modules.

### 2.2 Conformance exported API

The root module also contains the package
`github.com/concertalis/persistence/conformance`, which any adapter can run in
its own tests:

```go
package conformance

type OpenFunc func() (*sql.DB, error)

type Behaviour struct {
	Conflict                        func(t *testing.T, db *sql.DB, runner *persistence.Runner) error
	AcceptedIsolation               []sql.IsolationLevel
	ReadOnly                        bool
	IgnoredStatementErrorKeepsRows  bool
	SavepointTimeoutEndsTransaction bool
}

func Run(t *testing.T, open OpenFunc, dialect persistence.Dialect, behaviour Behaviour)
```

`Run` checks an adapter against this contract. `OpenFunc` opens an empty
database for each check, and the suite closes it. `Behaviour` declares how the
database differs from others; the suite checks each declaration and skips
nothing silently. `Conflict` is required and returns a real conflict error.

Later versions may add checks, so an adapter that passes today can fail after
an upgrade. That is not a breaking change of this contract.

### 3. Transaction rules

- **Commit** happens only when the callback returns `nil` and the context has
  not ended. `RunValue` returns the zero value of `T` on any error.
- **Rollback** happens when the callback returns an error, panics, or ends its
  goroutine with `runtime.Goexit` (which `t.FailNow` does). A panic continues
  with its original value after the rollback; a rollback failure does not
  replace the panic value, though the observer records it.
- **Keep every cause.** The callback's error stays reachable with `errors.Is`
  and `errors.As`, joined with a rollback error if there is one with
  `errors.Join`. A rollback that returns `sql.ErrTxDone` because
  `database/sql` already rolled back is not reported.
- **Cancellation.** When the context has ended, the returned error satisfies
  `errors.Is(err, ctx.Err())` and carries `context.Cause(ctx)` on failure; if the cause differs from `ctx.Err()` both are joined. The runner checks before attempting commit and checks again on commit failure. If the context has ended before the commit attempt, the runner rolls back. A driver-confirmed commit returns success.
- **Commit failures.** A commit error is joined with `ErrCommit`, whose
  documentation says the data may have been saved. The exception is
  `sql.ErrTxDone` on a context that has ended: the transaction was already
  rolled back, so the result is the context error and cause without
  `ErrCommit`.
- **Ignored statement errors.** The runner executes statements through the
  callback's `*Tx` and does not inspect statement errors the callback ignores.
  SQLite then commits the other rows; PostgreSQL aborts and refuses to commit.
  This is documented and tested on both databases.
- **Lost transactions.** Once a statement has failed or a query has run, the
  runner calls `Dialect.CheckTransaction` before the next statement, savepoint,
  commit or rollback. If the database has ended the transaction, nothing more
  is sent: every later use of the `Tx` and `Run` itself return `ErrTxLost`, and
  nothing is saved. The method is part of `Dialect` rather than optional, so a
  type that embeds a `Dialect` cannot drop it unnoticed. The SQLite adapter
  checks by trying to begin another transaction, which SQLite refuses while one
  is open. PostgreSQL refuses later statements itself, so its adapter returns
  `nil`.
- **Options.** `Dialect.CheckOptions` runs before `BeginTx`. A refused option
  opens no transaction and no connection is checked out.
- **Nesting.** `Runner.Run` called inside `Run` starts a separate transaction.
  On a pool with one connection it can wait forever for the outer transaction
  to finish. Nesting inside one transaction happens only through
  `Tx.Savepoint`.
- **No automatic retry.** A callback may have effects outside the database.
  `Runner.IsConflict` delegates to `Dialect.IsConflict` so the application can
  retry when that makes sense.

### 4. Savepoint rules

- The runner chooses savepoint names (`sp_1`, `sp_2`, ...) and never puts a
  caller name or value into SQL text. Each savepoint is issued as
  `SAVEPOINT`, `ROLLBACK TO SAVEPOINT` and `RELEASE SAVEPOINT` with the chosen
  name.
- An error, panic or `runtime.Goexit` in the savepoint callback rolls back to
  the savepoint and releases it. The outer work can continue after an error;
  a panic continues with its original value after rollback and release.
- Savepoint rollback and release use the outer transaction's context, not the
  inner context, which may have expired. The callback receives the context
  passed to `Savepoint`.
- If the inner context has ended when the callback returns `nil`, the savepoint
  is rolled back, as `Run` does. The error carries the inner context's error and
  cause, also when the callback returned its own error.
- If rollback to or release of a savepoint fails, the whole transaction is
  lost: every later use of the outer `Tx` and `Run` itself returns an error,
  even when the callback returns `nil`.
- While a savepoint is open, using the outer `Tx` or opening a second
  savepoint on it returns an error. Opening a savepoint through the inner `Tx`
  nests deeper and works.
- A lost connection inside a savepoint is a failed savepoint operation and
  loses the whole transaction.

### 5. Observer rules

The observer receives start, commit, rollback and savepoint events with the
savepoint depth (0 for the transaction), the event duration and an error kind.
It never receives SQL text, arguments, connection strings or error messages.
A panic in an observer is recovered and does not change the result of the
transaction or its observer calls. The error kind for a rollback names why:
`ErrorRollback` if the rollback failed, `ErrorCanceled` if the context ended,
`ErrorLost` if the database ended the transaction by itself, otherwise
`ErrorCallback`. A savepoint failure uses `ErrorSavepoint`.
`ErrorNone` is the success value. An observer may be called from several
goroutines at once when the runner is shared.

### 6. Error model

`ErrCommit` marks a failed commit whose outcome is unknown. `ErrTxClosed`
marks a finished or busy transaction handle. `ErrTxLost` marks a transaction
the database ended by itself. Callback errors are returned as
they are apart from joining rollback, commit or context causes. Error
messages never include SQL text, query arguments, connection strings or
passwords. A nil database, dialect or callback returns a clear configuration
error. No constructor panics on nil input.

### 7. Descriptor node kinds and non-goals

Persistence exports no descriptors. Repositories belong to applications, so
this module has nothing certain to export.

Not in v0.1.0: migrations, repositories, a query builder, an ORM, automatic
retries, after-commit callbacks, the staffetta SQL queue, descriptors for
intelligence, a release tag, and anything on GitHub. No repository contract is
defined here.

## Database behaviour tested

The design depends on these behaviours, observed on 2026-12-23 with Go 1.27.5,
PostgreSQL 18, pgx v5.13.0 and modernc.org/sqlite v1.64.0. Each row has a test
in the repository.

| Behaviour | SQLite | PostgreSQL |
|---|---|---|
| A statement fails, the code ignores the error and commits | The commit succeeds and keeps the other rows | The next statement fails (`25P02`), and the commit returns an error and keeps nothing |
| `BeginTx` with `ReadOnly: true`, then an insert | The insert succeeds. The driver ignores the option; the adapter refuses `ReadOnly` in `CheckOptions` | Refused (`25006`); the adapter accepts `ReadOnly` |
| Isolation levels | The driver accepts every level, even ones it does not have; the adapter accepts default and Serializable only | The driver and adapter refuse `Write Committed` and `Linearizable`; default, ReadUncommitted, ReadCommitted, RepeatableRead, Snapshot and Serializable are accepted |
| The context is cancelled, then `Commit` | An error and nothing kept: `sql.ErrTxDone` when `database/sql` auto-rollback wins, or `context.Canceled` when the driver's `Commit` sees the cancelled context | The same; `pgx` v5.13.0 returns `context.Canceled` from a driver `Commit` with the cancelled context |
| A read inside a savepoint times out on its own shorter context | Rollback to the savepoint works, and the outer transaction commits | The connection closes and the whole transaction is lost |
| A write times out on its own shorter context, inside a savepoint or not | SQLite rolls back the whole transaction by itself and would save later statements at once; the runner detects it, refuses them and returns `ErrTxLost` | The connection closes and the whole transaction is lost |
| Two transactions read, then both write (default locking) | The second fails at once with `SQLITE_BUSY`, despite `busy_timeout` | Both succeed |
| The same with `_txlock=immediate` | The second `BeginTx` waits for the first, then works; the adapter uses this default | Does not apply |

The commit-after-cancel row was observed again during implementation with
`modernc.org/sqlite` v1.64.0 and `pgx` v5.13.0: when the driver's `Commit`
runs after the context is cancelled, the driver returns the context error;
when `database/sql`'s automatic rollback wins the race first, `Commit` returns
`sql.ErrTxDone`. In either failure case the caller receives an error satisfying `errors.Is(err, ctx.Err())` and carrying `context.Cause(ctx)`. A successful commit stays successful if the context ends during it.

## Specification examples

Specification §6 contains no Go code example for Persistence, so there is no
example to amend. The API above is the contract.

## Validation

`internal/probe` compiles and uses every proposed signature once under Go
1.27, including the generic method `RunValue` and the interface compatibility
of `*sql.Tx` and `*Tx`. It is removed in the implementation task when the real
code replaces it.

## Consequences

- Applications choose isolation and handle statement errors; the runner does
  not pretend both databases behave alike.
- The root module stays standard-library only, and an application that does
  not use a database driver never resolves one.
- Retrying is explicit through `IsConflict`, so a callback with outside
  effects is never run twice silently.
- A failed savepoint rollback makes the lost transaction visible on every
  later use instead of hiding it.

## Amendment: cancellation, commit outcomes and adapter startup

**Status:** Accepted

- Check the transaction context before and after a state probe. An ended transaction refuses new statements and savepoints, even with a detached call context. The error carries the transaction's context error and cause; a known closed or lost handle keeps its existing error. Rollback remains available.
- A statement that starts just before the cancellation can still run, and is rolled back with the transaction. On SQLite, a successful probe means a transaction is open; `database/sql` either refuses work once rollback claims the handle or waits for admitted work before rolling back. This keeps that work out of autocommit. The guarantee assumes sequential use of the handle and no application-issued transaction-control SQL.
- A confirmed commit is success. Retry decisions need more evidence than `ErrCommit`, because that error leaves the outcome unknown. `RunValue` still returns zero on every error, including a failed commit.
- Start observers run inside the rollback guard. The original callback error remains reachable through the error tree, including a returned savepoint error. The runner does not print a cause twice when joining errors. Cancellation does not hide a closed or lost error from `Scan`, and option refusal keeps any cancellation already present without checking out a connection.
- `Dialect.CheckTransaction` now takes `*sql.Tx` instead of `Querier`, so a probe must use the transaction's pinned connection. Third-party dialects need the new signature. Both adapters add `OpenContext`; `Open` keeps its default startup context.
- A dialect that declares read-only support must complete a read and then refuse an insert, with the insert error still reachable from `Run`. A failure to begin or read no longer satisfies the conformance check.
