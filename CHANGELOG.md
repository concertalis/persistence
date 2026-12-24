# Changelog

All notable changes to Persistence are documented here. The format follows
[Keep a Changelog](https://keepachangelog.com/en/1.1.0/) and this project adheres
to [Semantic Versioning](https://semver.org/).

## [Unreleased]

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
