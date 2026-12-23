# Glossary

## Conformance suite

The `conformance` package. An adapter supplies a function that opens an empty
database, its `Dialect`, and a `Behaviour` declaration for the differences
between databases. The suite checks both answers of each declared difference
and never skips a check silently.

## Conflict

A database failure for which a fresh attempt of the whole transaction may
succeed, such as a serialization failure, a deadlock or a busy SQLite
database. `Dialect.IsConflict` classifies it and `Runner.IsConflict` reports
it. The runner never retries automatically.

## Dialect

The database-specific behaviour supplied by an adapter: its name, the
transaction options it accepts, and which errors are conflicts.

## Querier

The standard-library query surface shared by `*sql.DB`, `*sql.Tx`, `*sql.Conn`
and `*persistence.Tx`. It has `ExecContext`, `QueryContext` and
`QueryRowContext`, and no commit or rollback methods.

## Runner

The value that begins a transaction, calls the application callback, and
commits or rolls back according to the callback's outcome.

## Savepoint

A named point inside a transaction. `Tx.Savepoint` runs a callback inside one,
rolls back to it when the callback fails, panics or exits, and releases it
otherwise.

## Transaction

A unit of work started by `Runner.Run` or `Runner.RunValue`. The `*Tx` passed
to the callback is the only handle to it; there is no transaction hidden in a
context and no global.
