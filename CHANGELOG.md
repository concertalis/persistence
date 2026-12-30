# Changelog

All notable changes to Persistence are documented here. The format follows
[Keep a Changelog](https://keepachangelog.com/en/1.1.0/) and this project adheres
to [Semantic Versioning](https://semver.org/).

## [Unreleased]

## [0.2.0] - 2026-12-30

### Changed

- **Upgrade:** Update custom dialects to `CheckTransaction(context.Context, *sql.Tx) error` and upgrade the root and adapter modules together. A fresh call context cannot revive a cancelled transaction; run independent cleanup in a separate transaction. Retry only when you can establish that the previous attempt did not commit or that repeating it is safe.

### Added

- `postgres.OpenContext` and `sqlite.OpenContext` accept a startup context. `Open` keeps its previous defaults.

### Fixed

- Cancelled transactions refuse further work, including on SQLite after an implicit rollback. Start observers that exit their goroutine no longer strand a transaction.
- Callback errors stay reachable by identity. Closed or lost transaction errors reach `Scan` even with a cancelled statement context, and refused options retain any concurrent cancellation.
- Read-only conformance requires a successful read followed by a rejected insert whose error reaches `Run`.

## [0.1.1] - 2026-12-24

### Fixed

- Cancelled transactions no longer panic when the cancellation cause is an
  error that cannot be compared, such as an error holding a slice. `Run` and
  `Savepoint` return the context error and its cause once on every path, keep
  driver errors reachable, and `errors.As` finds causes of every type.

## [0.1.0] - 2026-12-23

### Added

- Repository skeleton: README, LICENSE (BSD-3-Clause), AGENTS.md, SCAFFOLDING.md.
- Standard-library transaction runner: `Querier`, `Beginner`, `Dialect`,
  `Runner`, `Tx`, `Option`, `WithObserver`, `Observer`, `Observation`,
  `EventKind`, `ErrorKind`, `ErrCommit`, `ErrTxClosed` and `ErrTxLost`; explicit
  transactions, `RunValue`, savepoints, panic and `runtime.Goexit` rollback,
  context causes, conflict delegation and payload-free observations.
- Importable `conformance` package covering commit and rollback, savepoints,
  cancellation, refused options, read-only and isolation behaviour, ignored
  statement errors, savepoint and write timeouts and conflict detection, with broken-fake
  tests for every declared difference.
- Detection of a transaction the database ended by itself, through
  `Dialect.CheckTransaction`, so SQLite never saves part of a failed `Run`.
- `github.com/concertalis/persistence/sqlite` adapter: safe file-name DSNs,
  per-connection foreign keys, busy timeout, WAL for files and
  `_txlock=immediate`, `OpenMemory`, option checking and busy/locked conflict
  classification.
- `github.com/concertalis/persistence/postgres` adapter: password-free DSN
  errors, per-connection pool options, read-only and isolation checking,
  serialization-failure and deadlock conflict classification, and a drun task
  for temporary PostgreSQL containers.
- Runnable examples for `Run`, `RunValue`, `Savepoint` and a bounded retry loop
  with `IsConflict`, plus [docs/backends.md](docs/backends.md).
