# Backends

Persistence has two adapter modules, each tested against its real database:
`github.com/concertalis/persistence/sqlite` and
`github.com/concertalis/persistence/postgres`. The root module stays
standard-library only.

## SQLite

`sqlite.Open(path, opts...)` opens a database file. The path is a file name,
never a connection string: spaces, `?`, `#`, `%` and backslashes are escaped
and never change a connection setting. `Open` refuses `:memory:` and a path with
a NUL character.

Use `sqlite.OpenContext(ctx, path, opts...)` to pass a startup context. The driver checks it before opening the file, but cannot interrupt the file open itself. If cancellation occurs while opening the file and the driver finishes successfully, the adapter closes the pool and returns the context error. `Open` uses a background context.

Every connection of the pool gets:

- `PRAGMA foreign_keys = ON`;
- `PRAGMA busy_timeout = 5000`;
- `PRAGMA journal_mode = WAL` for files;
- `_txlock=immediate`, so a transaction takes its write lock when it begins.

`sqlite.OpenMemory(opts...)` opens a new empty in-memory database per call with
one shared connection (no WAL), so every query sees the same data.

`sqlite.Dialect()` accepts only the default and Serializable isolation levels
and refuses `ReadOnly` in `CheckOptions`, because the driver accepts the option
and writes anyway. `IsConflict` matches `*sqlite.Error` with a busy or locked
base code (including extended codes), never message text.

SQLite rolls back a whole transaction by itself when a write is interrupted,
for example by a statement timeout, and after some other errors such as a full
disk. Later statements would then be saved one by one. After a failed statement
or a query, the runner asks the adapter whether the transaction is still open.
If it is gone, the runner refuses further work and reports `persistence.ErrTxLost` while the transaction context is live. Once that context ends, a fresh statement context cannot revive the transaction. Use a separate transaction for independent cleanup. Do not run `BEGIN`, `COMMIT` or `ROLLBACK` through a `Tx`.

## PostgreSQL

`postgres.Open(dsn, opts...)` accepts a URL or `key=value` DSN. An invalid DSN
or a connection error never contains the password; `errors.Is` still finds
`context.DeadlineExceeded` in a connection error, and `errors.As` finds
`*pgconn.PgError`. `postgres.Dialect()` accepts
the default, ReadUncommitted, ReadCommitted, RepeatableRead, Snapshot and
Serializable isolation levels, refuses WriteCommitted and Linearizable, and
allows `ReadOnly`; the database refuses writes in a read-only transaction with
SQLSTATE `25006`. PostgreSQL runs ReadUncommitted as ReadCommitted, and pgx opens
Snapshot as RepeatableRead.

`postgres.OpenContext(ctx, dsn, opts...)` uses the caller's context for the initial ping. `Open` supplies the usual ten-second timeout. The context does not control the lifetime of the returned pool.

`IsConflict` matches `*pgconn.PgError` with SQLSTATE `40001`
(`serialization_failure`) or `40P01` (`deadlock_detected`). It returns false
for `23505` (unique violation), `25P02` (in failed SQL transaction) and other
errors.

## Shared query parameters

Both adapters accept `$1`, `$2`, and so on. Numbers refer to the position of the argument, so the same number can appear more than once or out of order. With arguments `4, 8`, this query returns `8, 4, 8` on both backends:

```sql
SELECT CAST($2 AS INTEGER), CAST($1 AS INTEGER), CAST($2 AS INTEGER);
```

## Differences taken from the tests

The conformance suite takes a `Behaviour` declaration so each adapter checks
both answers of a difference; it never skips a check silently.

| Behaviour | SQLite | PostgreSQL |
|---|---|---|
| A statement fails, the callback ignores the error and returns `nil` | The commit succeeds and keeps the other rows | The next statement fails with `25P02`, and the commit returns an error and keeps nothing |
| `BeginTx` with `ReadOnly: true`, then a read and an insert | The raw driver ignores the option and the insert succeeds; the adapter's `CheckOptions` refuses `ReadOnly` before `BeginTx` | The read succeeds, the insert is refused with `25006`, and the error reaches `Run` |
| Isolation levels | The raw driver accepts every level; the adapter accepts only default and Serializable | The raw driver and adapter accept default, ReadUncommitted, ReadCommitted, RepeatableRead, Snapshot and Serializable; WriteCommitted and Linearizable are refused |
| The context is cancelled, then `Commit` | The commit returns an error and keeps nothing: `sql.ErrTxDone` when `database/sql`'s auto-rollback wins, or `context.Canceled` when the driver's commit sees the cancelled context | The same; `pgx` v5.13.0 returns `context.Canceled` when the driver's commit sees the cancelled context |
| A read inside a savepoint times out on its own shorter context | Rollback to the savepoint works, and the outer transaction commits | The connection closes and the whole transaction is lost |
| A write times out on its own shorter context, inside a savepoint or not | SQLite rolls back the whole transaction by itself and would save later statements at once; the runner detects it, refuses them and returns `ErrTxLost` | The connection closes and the whole transaction is lost |
| Two transactions read, then both write, with the default locking | With deferred transactions the second fails at once with `SQLITE_BUSY` despite `busy_timeout`; the adapter uses `_txlock=immediate`, so the second `BeginTx` waits for the first and then works | Both succeed at the default isolation level |
| `_txlock=immediate` | Default on every SQLite connection | Does not apply |

The runner checks the context before attempting a commit. If the commit fails after cancellation, the error carries `ctx.Err()` and `context.Cause(ctx)`; an already completed auto-rollback does not surface as `sql.ErrTxDone`. If the driver confirms the commit, `Run` succeeds even if the context ended during it. Retrying solely because an error matches `ErrCommit` is unsafe: the transaction may already have committed.

## Running the database tests

- `xdrun ci` runs the standard-library root module, the SQLite adapter and the
  PostgreSQL module in every module. PostgreSQL tests skip with a message when
  `PERSISTENCE_POSTGRES_DSN` is unset.
- `xdrun test:postgres` starts `postgres:18-alpine` on a random loopback port,
  waits until it is ready, sets `PERSISTENCE_POSTGRES_DSN` and
  `PERSISTENCE_REQUIRE_POSTGRES=1`, runs the PostgreSQL tests and removes the
  container even when the tests fail.
- With `PERSISTENCE_REQUIRE_POSTGRES=1`, a missing DSN is a test failure.
- The SQLite examples live in `sqlite/example_test.go` and run with
  `go test ./...`.
