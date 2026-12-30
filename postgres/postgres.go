// Package postgres is the PostgreSQL adapter for Persistence.
//
// Open parses the DSN, configures a pgx standard-library pool and never
// includes the password of the DSN in an error. Dialect refuses isolation
// levels PostgreSQL does not have and classifies serialization failures and
// deadlocks as conflicts.
package postgres

import (
	"context"
	"database/sql"
	"errors"
	"fmt"
	"net/url"
	"strings"
	"time"

	"github.com/concertalis/persistence"
	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgconn"
	"github.com/jackc/pgx/v5/stdlib"
)

const openTimeout = 10 * time.Second

type config struct {
	maxOpen    int
	maxIdle    int
	hasMaxOpen bool
	hasMaxIdle bool
}

// Option configures a database opened by Open or OpenContext.
type Option func(*config) error

// WithMaxOpenConns sets the maximum number of open connections. The value
// must be positive.
func WithMaxOpenConns(n int) Option {
	return func(cfg *config) error {
		if n < 1 {
			return fmt.Errorf("postgres: max open connections must be positive, got %d", n)
		}
		cfg.maxOpen = n
		cfg.hasMaxOpen = true
		return nil
	}
}

// WithMaxIdleConns sets the maximum number of idle connections. The value
// must not be negative.
func WithMaxIdleConns(n int) Option {
	return func(cfg *config) error {
		if n < 0 {
			return fmt.Errorf("postgres: max idle connections must not be negative, got %d", n)
		}
		cfg.maxIdle = n
		cfg.hasMaxIdle = true
		return nil
	}
}

// Open opens a PostgreSQL database from dsn, in URL or key=value form. An
// invalid DSN returns an error that never contains the password. A connection
// error is also returned without the password; errors.Is and, for
// *pgconn.PgError, errors.As still work on it. The initial ping has a ten-second
// timeout.
func Open(dsn string, opts ...Option) (*sql.DB, error) {
	ctx, cancel := context.WithTimeout(context.Background(), openTimeout)
	defer cancel()
	return OpenContext(ctx, dsn, opts...)
}

// OpenContext is Open with a caller-provided context for the initial ping
// instead of the default timeout.
func OpenContext(ctx context.Context, dsn string, opts ...Option) (*sql.DB, error) {
	if ctx == nil {
		return nil, errors.New("postgres: nil context")
	}
	if strings.TrimSpace(dsn) == "" {
		return nil, errors.New("postgres: empty DSN")
	}
	cfg, err := applyOptions(opts)
	if err != nil {
		return nil, err
	}
	connConfig, err := pgx.ParseConfig(dsn)
	if err != nil {
		// The parser error can include the DSN text, including its password.
		return nil, errors.New("postgres: invalid DSN")
	}
	db := stdlib.OpenDB(*connConfig)
	if cfg.hasMaxOpen {
		db.SetMaxOpenConns(cfg.maxOpen)
	}
	if cfg.hasMaxIdle {
		db.SetMaxIdleConns(cfg.maxIdle)
	}
	if err := db.PingContext(ctx); err != nil {
		_ = db.Close()
		return nil, sanitizeError(err, connConfig.Password)
	}
	return db, nil
}

// Dialect returns the PostgreSQL dialect for persistence.NewRunner.
func Dialect() persistence.Dialect { return postgresDialect{} }

type postgresDialect struct{}

func (postgresDialect) Name() string { return "postgres" }

func (postgresDialect) CheckOptions(opts sql.TxOptions) error {
	switch opts.Isolation {
	case sql.LevelDefault,
		sql.LevelReadUncommitted,
		sql.LevelReadCommitted,
		sql.LevelRepeatableRead,
		sql.LevelSnapshot,
		sql.LevelSerializable:
		return nil
	default:
		return fmt.Errorf("postgres: isolation level %v is not supported", opts.Isolation)
	}
}

// CheckTransaction has nothing to check: after a failed statement PostgreSQL
// refuses every later statement and the commit.
func (postgresDialect) CheckTransaction(context.Context, *sql.Tx) error { return nil }

func (postgresDialect) IsConflict(err error) bool {
	var pgErr *pgconn.PgError
	if !errors.As(err, &pgErr) {
		return false
	}
	return pgErr.Code == "40001" || pgErr.Code == "40P01"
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

func sanitizeError(err error, password string) error {
	if err == nil {
		return nil
	}
	message := err.Error()
	if password != "" {
		secrets := []string{
			password,
			url.QueryEscape(password),
			url.PathEscape(password),
			url.UserPassword("", password).String(),
		}
		for _, secret := range secrets {
			if secret != "" {
				message = strings.ReplaceAll(message, secret, "[redacted]")
			}
		}
	}
	return &sanitizedError{message: message, err: err}
}

// sanitizedError has no Unwrap method, because the text of the original error
// can contain the password.
type sanitizedError struct {
	err     error
	message string
}

func (e *sanitizedError) Error() string { return e.message }

func (e *sanitizedError) Is(target error) bool { return errors.Is(e.err, target) }

func (e *sanitizedError) As(target any) bool {
	pgErr, ok := target.(**pgconn.PgError)
	return ok && errors.As(e.err, pgErr)
}
