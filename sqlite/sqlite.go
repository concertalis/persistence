// Package sqlite is the SQLite adapter for Persistence.
//
// Open configures every connection of the pool with foreign_keys on, a busy
// timeout of 5000 ms, WAL journal mode for files and _txlock=immediate.
// OpenMemory opens an in-memory database with one shared connection.
package sqlite

import (
	"context"
	"database/sql"
	"errors"
	"fmt"
	"net/url"
	"path/filepath"
	"strings"
	"sync/atomic"

	"github.com/concertalis/persistence"
	modernsqlite "modernc.org/sqlite"
)

const (
	sqliteError  = 1
	sqliteBusy   = 5
	sqliteLocked = 6
)

type config struct {
	maxOpen    int
	maxIdle    int
	hasMaxOpen bool
	hasMaxIdle bool
}

// Option configures a database opened by Open, OpenContext or OpenMemory.
type Option func(*config) error

// WithMaxOpenConns sets the maximum number of open connections. The value
// must be positive. OpenMemory always uses one connection.
func WithMaxOpenConns(n int) Option {
	return func(cfg *config) error {
		if n < 1 {
			return fmt.Errorf("sqlite: max open connections must be positive, got %d", n)
		}
		cfg.maxOpen = n
		cfg.hasMaxOpen = true
		return nil
	}
}

// WithMaxIdleConns sets the maximum number of idle connections. The value
// must not be negative. OpenMemory always keeps one connection.
func WithMaxIdleConns(n int) Option {
	return func(cfg *config) error {
		if n < 0 {
			return fmt.Errorf("sqlite: max idle connections must not be negative, got %d", n)
		}
		cfg.maxIdle = n
		cfg.hasMaxIdle = true
		return nil
	}
}

// Open opens the SQLite database file at path. path is a file name, never a
// connection string: characters such as spaces, '?', '#', '%' and backslashes
// are escaped and never change a connection setting. Open refuses ":memory:",
// for which OpenMemory exists, and a path with a NUL character.
func Open(path string, opts ...Option) (*sql.DB, error) {
	return OpenContext(context.Background(), path, opts...)
}

// OpenContext is Open with a caller-provided context for the initial ping.
// The driver may finish opening a file before reporting cancellation.
func OpenContext(ctx context.Context, path string, opts ...Option) (*sql.DB, error) {
	if ctx == nil {
		return nil, errors.New("sqlite: nil context")
	}
	if path == "" {
		return nil, errors.New("sqlite: empty database path")
	}
	if path == ":memory:" {
		return nil, errors.New("sqlite: Open takes a file name; use OpenMemory for an in-memory database")
	}
	if strings.ContainsRune(path, 0) {
		return nil, errors.New("sqlite: database path contains a NUL character")
	}
	cfg, err := applyOptions(opts)
	if err != nil {
		return nil, err
	}
	return openDSN(ctx, fileDSN(path, true, true), cfg, false)
}

// OpenMemory opens a new empty in-memory SQLite database. Every call creates a
// separate database, and the database always uses one shared connection so
// every query sees the same data.
func OpenMemory(opts ...Option) (*sql.DB, error) {
	cfg, err := applyOptions(opts)
	if err != nil {
		return nil, err
	}
	return openDSN(context.Background(), memoryDSN(), cfg, true)
}

// Dialect returns the SQLite dialect for persistence.NewRunner.
func Dialect() persistence.Dialect { return sqliteDialect{} }

type sqliteDialect struct{}

func (sqliteDialect) Name() string { return "sqlite" }

func (sqliteDialect) CheckOptions(opts sql.TxOptions) error {
	if opts.ReadOnly {
		return errors.New("sqlite: read-only transactions are refused because the driver ignores ReadOnly")
	}
	switch opts.Isolation {
	case sql.LevelDefault, sql.LevelSerializable:
		return nil
	default:
		return fmt.Errorf("sqlite: isolation level %v is not supported", opts.Isolation)
	}
}

func (sqliteDialect) IsConflict(err error) bool {
	var sqliteErr *modernsqlite.Error
	if !errors.As(err, &sqliteErr) {
		return false
	}
	return conflictCode(sqliteErr.Code())
}

// CheckTransaction finds a transaction that SQLite rolled back by itself, which
// it does when a write is interrupted and after errors such as a full disk.
// database/sql has no way to ask, so it tries to begin another transaction:
// SQLite refuses that with SQLITE_ERROR while one is open. When it works, the
// first one is gone, and the new empty one is left for the runner to roll back.
func (sqliteDialect) CheckTransaction(ctx context.Context, tx *sql.Tx) error {
	_, err := tx.ExecContext(ctx, "BEGIN")
	if err == nil {
		return errors.New("sqlite: the database rolled back the transaction after a failed statement")
	}
	var sqliteErr *modernsqlite.Error
	if errors.As(err, &sqliteErr) && sqliteErr.Code() == sqliteError {
		return nil
	}
	return err
}

func conflictCode(code int) bool {
	base := code & 0xff
	return base == sqliteBusy || base == sqliteLocked
}

func applyOptions(opts []Option) (config, error) {
	var cfg config
	for _, opt := range opts {
		if opt == nil {
			continue
		}
		if err := opt(&cfg); err != nil {
			return config{}, err
		}
	}
	return cfg, nil
}

func openDSN(ctx context.Context, dsn string, cfg config, single bool) (*sql.DB, error) {
	connector, err := modernsqlite.NewConnector(dsn)
	if err != nil {
		return nil, err
	}
	db := sql.OpenDB(connector)
	if single {
		db.SetMaxOpenConns(1)
		db.SetMaxIdleConns(1)
	} else {
		if cfg.hasMaxOpen {
			db.SetMaxOpenConns(cfg.maxOpen)
		}
		if cfg.hasMaxIdle {
			db.SetMaxIdleConns(cfg.maxIdle)
		}
	}
	err = db.PingContext(ctx)
	if err == nil {
		err = ctx.Err()
	}
	if err != nil {
		_ = db.Close()
		return nil, err
	}
	return db, nil
}

// fileDSN builds a file: URI for path with the adapter defaults. immediate
// false builds the driver default (deferred) locking for the behaviour tests.
func fileDSN(path string, wal bool, immediate bool) string {
	escaped := (&url.URL{Path: filepath.ToSlash(path)}).EscapedPath()
	if strings.HasPrefix(escaped, "/") {
		// An empty authority keeps a path starting with "//" a path.
		escaped = "//" + escaped
	}
	query := url.Values{}
	query.Set("_busy_timeout", "5000")
	query.Set("_foreign_keys", "1")
	if wal {
		query.Set("_journal_mode", "WAL")
	}
	if immediate {
		query.Set("_txlock", "immediate")
	} else {
		query.Set("_txlock", "deferred")
	}
	return "file:" + escaped + "?" + query.Encode()
}

var memoryCounter atomic.Uint64

func memoryDSN() string {
	name := fmt.Sprintf("persistence-memory-%d", memoryCounter.Add(1))
	escaped := (&url.URL{Path: name}).EscapedPath()
	query := url.Values{}
	query.Set("mode", "memory")
	query.Set("cache", "shared")
	query.Set("_busy_timeout", "5000")
	query.Set("_foreign_keys", "1")
	query.Set("_txlock", "immediate")
	return "file:" + escaped + "?" + query.Encode()
}
