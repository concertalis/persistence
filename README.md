# Persistence

Transaction runner and `database/sql` adapters for PostgreSQL and SQLite, with
no mandatory ORM.

> **Status: v0.1.0.** The transaction runner, savepoints, the conformance suite
> and the SQLite and PostgreSQL adapters work today. There are no migrations,
> repositories, query builder or ORM.
>
> Until v1.0.0 a minor version may change the API. The
> [changelog](CHANGELOG.md) records every change, and
> [ADR 0001](docs/adr/0001-public-contract.md) holds the public contract.

## Install

Add the adapter you need; it brings the transaction runner with it:

```text
go get github.com/concertalis/persistence/sqlite@v0.1.0
go get github.com/concertalis/persistence/postgres@v0.1.0
```

## Modules

```text
github.com/concertalis/persistence
github.com/concertalis/persistence/sqlite
github.com/concertalis/persistence/postgres
```

The root module imports only the standard library. The SQLite and PostgreSQL
adapters are separate modules with their own drivers and their own tags. Go 1.27
or later is required.

## What works today

- **Transaction runner.** `persistence.NewRunner`, `Runner.Run`,
  `Runner.RunValue` and `Runner.IsConflict` make the transaction an explicit
  argument. They commit only on `nil`, roll back on error, panic and
  `runtime.Goexit`, keep every cause, carry context cancellation and cause,
  wrap an unknown commit outcome in `ErrCommit`, and report transaction events
  to a payload-free observer.
- **Lost transactions.** SQLite can roll back a transaction by itself, for
  example when a write times out. The runner notices, refuses later statements
  and returns `ErrTxLost`, so a failed `Run` never leaves rows behind.
- **Savepoints.** `Tx.Savepoint` names savepoints itself, rolls back and
  releases on error, panic or `Goexit`, uses the outer transaction context for
  rollback and release, and treats a failed rollback or release as a lost
  transaction.
- **Conformance suite.** `conformance.Run` checks commit and rollback,
  savepoints, cancellation, refused options, read-only behaviour, isolation
  levels, ignored statement errors, savepoint and write timeouts and conflict detection
  against an adapter's real or fake database. Each declared database difference
  has both answers checked.
- **SQLite adapter.** `sqlite.Open` and `sqlite.OpenMemory` set
  `foreign_keys`, `busy_timeout = 5000`, WAL for files and `_txlock=immediate`
  on every connection, escape file names safely, refuse options the driver
  would ignore, and classify busy and locked errors as conflicts.
- **PostgreSQL adapter.** `postgres.Open` accepts URL and `key=value` DSNs
  without ever putting the password in an error, supports read-only
  transactions, refuses WriteCommitted and Linearizable, and classifies
  serialization failures and deadlocks as conflicts.

## One short example

```go
db, err := sqlite.OpenMemory()
if err != nil {
	return err
}
defer db.Close()

ctx := context.Background()
if _, err := db.ExecContext(ctx, "CREATE TABLE items (id INTEGER PRIMARY KEY, name TEXT NOT NULL)"); err != nil {
	return err
}
runner, err := persistence.NewRunner(db, sqlite.Dialect())
if err != nil {
	return err
}
return runner.Run(ctx, sql.TxOptions{}, func(callbackCtx context.Context, tx *persistence.Tx) error {
	_, err := tx.ExecContext(callbackCtx, "INSERT INTO items (id, name) VALUES (1, 'first')")
	return err
})
```

More runnable examples for `Run`, `RunValue`, `Savepoint` and a bounded retry
loop with `IsConflict` are in `sqlite/example_test.go`. The database
differences tested on the real engines are in [docs/backends.md](docs/backends.md).

## What it does not do

- No migrations, repositories, query builder, ORM, automatic retries or
  after-commit callbacks.
- No SQL queue for `staffetta` and no `intelligence` descriptors.
- The runner does not hide statement errors the callback ignores: SQLite may
  commit the other rows while PostgreSQL aborts and refuses to commit. See
  [docs/backends.md](docs/backends.md).

## Verify

Run `xdrun ci` for formatting, vet, lint, tests, build, security and the docs
build across all three modules. Run `xdrun test:postgres` to run the PostgreSQL
tests against a temporary `postgres:18-alpine` container. The SQLite and
PostgreSQL tests use their real databases; the root runner tests use a small
`database/sql/driver` fake so the root module stays standard-library only.

## Place in the ecosystem

| | |
|---|---|
| Layer | data |
| Umbrella milestone | M4 |
| Ecosystem dependencies | `contracts` (optional; not used in v0.1.0) |
| Optional adapters | none |
| Used by | `migration` |

Every Concertalis component works without the framework distribution, an LLM,
MCP, a network connection or telemetry.

## License

BSD-3-Clause. See [LICENSE](LICENSE).

---

Part of the Concertalis ecosystem. A Phillarmonic Software project.
