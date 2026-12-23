// Package persistence provides a small transaction runner over database/sql.
//
// The runner makes a transaction an explicit argument to the callback, commits
// only when the callback returns nil, and rolls back on error, panic or
// runtime.Goexit. Database-specific behaviour is supplied by a Dialect from an
// adapter module.
//
// Persistence has no released versions yet.
package persistence
