# Persistence

Transaction runner and `database/sql` adapters for PostgreSQL and SQLite,
with no mandatory ORM.

> **Status: v0.2.0.** The transaction runner, savepoints, the conformance suite
> and the SQLite and PostgreSQL adapters work today. There are no migrations,
> repositories, query builder or ORM.
>
> Until v1.0.0 a minor version may change the API. The
> [changelog](https://github.com/concertalis/persistence/blob/master/CHANGELOG.md)
> records every change, and [ADR 0001](adr/0001-public-contract.md) holds the
> public contract.

Persistence keeps the transaction runner small and standard-library only. The
SQLite and PostgreSQL adapters live in separate Go modules so the root module
never depends on a database driver.

## Modules

```text
github.com/concertalis/persistence
github.com/concertalis/persistence/sqlite
github.com/concertalis/persistence/postgres
```

Requires Go 1.27 or later.

## What works

`persistence.NewRunner` validates and stores its dependencies. `Run` starts the transaction, `RunValue` calls `Run`, and `Tx.Savepoint` reuses that transaction. Errors, panics and `runtime.Goexit` trigger rollback. Cancellation preserves the context error and cause when the runner reports failure. A failed savepoint rollback loses the whole transaction.

The importable `conformance` package checks an adapter against its real or fake
database, including both answers of each declared difference. The
[backends page](backends.md) records the tested differences between SQLite and
PostgreSQL. Runnable examples live in `sqlite/example_test.go`.

The [glossary](glossary.md) defines the terms used by the project.
