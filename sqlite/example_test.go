package sqlite_test

import (
	"context"
	"database/sql"
	"errors"
	"fmt"
	"time"

	"github.com/concertalis/persistence"
	"github.com/concertalis/persistence/sqlite"
)

func Example_runTransaction() {
	db, openErr := sqlite.OpenMemory()
	if openErr != nil {
		panic(openErr)
	}
	defer func() { _ = db.Close() }()
	ctx := context.Background()
	if _, createErr := db.ExecContext(ctx, "CREATE TABLE items (id INTEGER PRIMARY KEY, name TEXT NOT NULL)"); createErr != nil {
		panic(createErr)
	}
	runner, runnerErr := persistence.NewRunner(db, sqlite.Dialect())
	if runnerErr != nil {
		panic(runnerErr)
	}
	runErr := runner.Run(ctx, sql.TxOptions{}, func(callbackCtx context.Context, tx *persistence.Tx) error {
		_, execErr := tx.ExecContext(callbackCtx, "INSERT INTO items (id, name) VALUES (1, 'first')")
		return execErr
	})
	if runErr != nil {
		panic(runErr)
	}
	var name string
	if err := db.QueryRowContext(ctx, "SELECT name FROM items WHERE id = 1").Scan(&name); err != nil {
		panic(err)
	}
	fmt.Println("committed:", name)
	// Output:
	// committed: first
}

func Example_runValue() {
	db, openErr := sqlite.OpenMemory()
	if openErr != nil {
		panic(openErr)
	}
	defer func() { _ = db.Close() }()
	ctx := context.Background()
	if _, createErr := db.ExecContext(ctx, "CREATE TABLE counters (id INTEGER PRIMARY KEY, name TEXT NOT NULL)"); createErr != nil {
		panic(createErr)
	}
	runner, runnerErr := persistence.NewRunner(db, sqlite.Dialect())
	if runnerErr != nil {
		panic(runnerErr)
	}
	count, runErr := runner.RunValue(ctx, sql.TxOptions{}, func(callbackCtx context.Context, tx *persistence.Tx) (int, error) {
		if _, execErr := tx.ExecContext(callbackCtx, "INSERT INTO counters (id, name) VALUES (1, 'first')"); execErr != nil {
			return 0, execErr
		}
		var total int
		if queryErr := tx.QueryRowContext(callbackCtx, "SELECT COUNT(*) FROM counters").Scan(&total); queryErr != nil {
			return 0, queryErr
		}
		return total, nil
	})
	if runErr != nil {
		panic(runErr)
	}
	fmt.Println("rows:", count)
	// Output:
	// rows: 1
}

func Example_savepoint() {
	db, openErr := sqlite.OpenMemory()
	if openErr != nil {
		panic(openErr)
	}
	defer func() { _ = db.Close() }()
	ctx := context.Background()
	if _, createErr := db.ExecContext(ctx, "CREATE TABLE items (id INTEGER PRIMARY KEY)"); createErr != nil {
		panic(createErr)
	}
	runner, runnerErr := persistence.NewRunner(db, sqlite.Dialect())
	if runnerErr != nil {
		panic(runnerErr)
	}
	discard := errors.New("discard this work")
	runErr := runner.Run(ctx, sql.TxOptions{}, func(callbackCtx context.Context, tx *persistence.Tx) error {
		if _, execErr := tx.ExecContext(callbackCtx, "INSERT INTO items (id) VALUES (1)"); execErr != nil {
			return execErr
		}
		saveErr := tx.Savepoint(callbackCtx, func(innerCtx context.Context, inner *persistence.Tx) error {
			if _, execErr := inner.ExecContext(innerCtx, "INSERT INTO items (id) VALUES (2)"); execErr != nil {
				return execErr
			}
			return discard
		})
		fmt.Println("savepoint rolled back:", errors.Is(saveErr, discard))
		if _, execErr := tx.ExecContext(callbackCtx, "INSERT INTO items (id) VALUES (3)"); execErr != nil {
			return execErr
		}
		return nil
	})
	if runErr != nil {
		panic(runErr)
	}
	var count int
	if err := db.QueryRowContext(ctx, "SELECT COUNT(*) FROM items").Scan(&count); err != nil {
		panic(err)
	}
	fmt.Println("rows:", count)
	// Output:
	// savepoint rolled back: true
	// rows: 2
}

var errTransientConflict = errors.New("transient conflict")

type conflictDialect struct {
	persistence.Dialect
}

func (conflictDialect) IsConflict(err error) bool {
	return errors.Is(err, errTransientConflict)
}

func Example_retryOnConflict() {
	db, openErr := sqlite.OpenMemory()
	if openErr != nil {
		panic(openErr)
	}
	defer func() { _ = db.Close() }()
	ctx, cancel := context.WithTimeout(context.Background(), time.Second)
	defer cancel()
	if _, createErr := db.ExecContext(ctx, "CREATE TABLE retries (id INTEGER PRIMARY KEY)"); createErr != nil {
		panic(createErr)
	}
	runner, runnerErr := persistence.NewRunner(db, conflictDialect{Dialect: sqlite.Dialect()})
	if runnerErr != nil {
		panic(runnerErr)
	}
	const maxAttempts = 3
	errRetryLimit := errors.New("retry limit reached")
	attempts := 0
	var retryErr error
	for attempt := 1; attempt <= maxAttempts; attempt++ {
		if ctxErr := ctx.Err(); ctxErr != nil {
			retryErr = ctxErr
			break
		}
		attempts = attempt
		runErr := runner.Run(ctx, sql.TxOptions{}, func(callbackCtx context.Context, tx *persistence.Tx) error {
			if attempt < maxAttempts {
				return fmt.Errorf("attempt %d: %w", attempt, errTransientConflict)
			}
			_, execErr := tx.ExecContext(callbackCtx, "INSERT INTO retries (id) VALUES (1)")
			return execErr
		})
		if runErr == nil {
			retryErr = nil
			break
		}
		if !runner.IsConflict(runErr) {
			retryErr = runErr
			break
		}
		if attempt == maxAttempts {
			retryErr = errRetryLimit
		}
	}
	if retryErr != nil {
		panic(retryErr)
	}
	var count int
	if err := db.QueryRowContext(ctx, "SELECT COUNT(*) FROM retries").Scan(&count); err != nil {
		panic(err)
	}
	fmt.Println("attempts:", attempts)
	fmt.Println("rows:", count)
	// Output:
	// attempts: 3
	// rows: 1
}
