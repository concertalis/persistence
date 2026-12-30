package sqlite

import (
	"context"
	"database/sql"
	"errors"
	"math/rand/v2"
	"path/filepath"
	"runtime"
	"testing"

	"github.com/concertalis/persistence"
)

// loseTransaction makes SQLite roll back the whole transaction by itself. A
// write that is cut off by its context does the same, but depends on timing.
const loseTransaction = "INSERT OR ROLLBACK INTO items (id) VALUES (1)"

func openLostTest(t *testing.T) (*sql.DB, *persistence.Runner) {
	t.Helper()
	db, err := Open(filepath.Join(t.TempDir(), "lost.db"), WithMaxOpenConns(1))
	if err != nil {
		t.Fatalf("Open: %v", err)
	}
	t.Cleanup(func() {
		if closeErr := db.Close(); closeErr != nil {
			t.Errorf("Close: %v", closeErr)
		}
	})
	if _, err = db.ExecContext(t.Context(), "CREATE TABLE items (id INTEGER PRIMARY KEY)"); err != nil {
		t.Fatalf("create table: %v", err)
	}
	runner, err := persistence.NewRunner(db, Dialect())
	if err != nil {
		t.Fatalf("NewRunner: %v", err)
	}
	return db, runner
}

func insertID(ctx context.Context, tx *persistence.Tx, id int) error {
	_, err := tx.ExecContext(ctx, "INSERT INTO items (id) VALUES (?)", id)
	return err
}

func TestLostTransactionKeepsNothing(t *testing.T) {
	t.Parallel()
	callbackErr := errors.New("callback failed")
	cases := map[string]func(ctx context.Context, tx *persistence.Tx) error{
		"later statement": func(ctx context.Context, tx *persistence.Tx) error {
			_, _ = tx.ExecContext(ctx, loseTransaction)
			if err := insertID(ctx, tx, 2); err == nil {
				t.Error("a statement succeeded after the transaction was lost")
			}
			return nil
		},
		"lost by a query": func(ctx context.Context, tx *persistence.Tx) error {
			_ = tx.QueryRowContext(ctx, loseTransaction+" RETURNING id").Scan(new(int))
			_ = insertID(ctx, tx, 2)
			return nil
		},
		"lost by a query after a check": func(ctx context.Context, tx *persistence.Tx) error {
			_ = tx.QueryRowContext(ctx, "SELECT COUNT(*) FROM items").Scan(new(int))
			_ = insertID(ctx, tx, 3)
			_ = tx.QueryRowContext(ctx, loseTransaction+" RETURNING id").Scan(new(int))
			_ = insertID(ctx, tx, 2)
			return nil
		},
		"later savepoint": func(ctx context.Context, tx *persistence.Tx) error {
			_, _ = tx.ExecContext(ctx, loseTransaction)
			_ = tx.Savepoint(ctx, func(ctx context.Context, inner *persistence.Tx) error {
				return insertID(ctx, inner, 2)
			})
			return callbackErr
		},
		"inside a savepoint": func(ctx context.Context, tx *persistence.Tx) error {
			_ = tx.Savepoint(ctx, func(ctx context.Context, inner *persistence.Tx) error {
				_, _ = inner.ExecContext(ctx, loseTransaction)
				return insertID(ctx, inner, 2)
			})
			_ = insertID(ctx, tx, 3)
			return nil
		},
		"ignored inside a savepoint": func(ctx context.Context, tx *persistence.Tx) error {
			_ = tx.Savepoint(ctx, func(ctx context.Context, inner *persistence.Tx) error {
				_, _ = inner.ExecContext(ctx, loseTransaction)
				return nil
			})
			_ = insertID(ctx, tx, 3)
			return nil
		},
		"nothing after it": func(ctx context.Context, tx *persistence.Tx) error {
			_, _ = tx.ExecContext(ctx, loseTransaction)
			return nil
		},
		"returned error": func(ctx context.Context, tx *persistence.Tx) error {
			_, err := tx.ExecContext(ctx, loseTransaction)
			return err
		},
	}
	for name, callback := range cases {
		t.Run(name, func(t *testing.T) {
			t.Parallel()
			db, runner := openLostTest(t)
			err := runner.Run(t.Context(), sql.TxOptions{}, func(ctx context.Context, tx *persistence.Tx) error {
				if insertErr := insertID(ctx, tx, 1); insertErr != nil {
					return insertErr
				}
				return callback(ctx, tx)
			})
			if err == nil {
				t.Error("Run succeeded after the transaction was lost")
			} else if !errors.Is(err, persistence.ErrTxLost) {
				t.Errorf("Run = %v, want ErrTxLost", err)
			}
			if ids := readItemIDs(t, db); len(ids) != 0 {
				t.Errorf("Run returned %v but rows %v were saved", err, ids)
			}
			// The pool has one connection, so this fails if it was left dirty.
			if err := runner.Run(t.Context(), sql.TxOptions{}, func(ctx context.Context, tx *persistence.Tx) error {
				return insertID(ctx, tx, 7)
			}); err != nil {
				t.Errorf("next Run on the same connection: %v", err)
			}
		})
	}
}

func TestCanceledLostTransactionCannotWriteInAutocommit(t *testing.T) {
	t.Parallel()
	db, runner := openLostTest(t)
	ctx, cancel := context.WithCancelCause(t.Context())
	defer cancel(nil)
	cause := errors.New("stop transaction")
	var late error
	err := runner.Run(ctx, sql.TxOptions{}, func(ctx context.Context, tx *persistence.Tx) error {
		if err := insertID(ctx, tx, 1); err != nil {
			t.Fatal(err)
		}
		_, err := tx.ExecContext(ctx, loseTransaction)
		if err == nil {
			t.Fatal("duplicate insert succeeded")
		}
		cancel(cause)
		late = insertID(context.WithoutCancel(ctx), tx, 2)
		return err
	})
	if !errors.Is(err, cause) || !errors.Is(late, cause) {
		t.Errorf("Run = %v, late insert = %v; both must carry %v", err, late, cause)
	}
	if ids := readItemIDs(t, db); len(ids) != 0 {
		t.Errorf("saved IDs = %v, want none", ids)
	}
}

func TestCancellationRacingLostTransactionCannotWriteInAutocommit(t *testing.T) {
	t.Parallel()
	db, runner := openLostTest(t)
	cause := errors.New("stop transaction")
	for round := range 200 {
		ctx, cancel := context.WithCancelCause(t.Context())
		err := runner.Run(ctx, sql.TxOptions{}, func(ctx context.Context, tx *persistence.Tx) error {
			if err := insertID(ctx, tx, 1); err != nil {
				return err
			}
			_, duplicate := tx.ExecContext(ctx, loseTransaction)
			if duplicate == nil {
				t.Fatal("duplicate insert succeeded")
			}
			start, done := make(chan struct{}), make(chan struct{})
			go func() {
				<-start
				for range rand.IntN(8) {
					runtime.Gosched()
				}
				cancel(cause)
				close(done)
			}()
			close(start)
			for range rand.IntN(8) {
				runtime.Gosched()
			}
			late := insertID(context.WithoutCancel(ctx), tx, 2)
			<-done
			if !errors.Is(late, cause) && !errors.Is(late, persistence.ErrTxLost) {
				t.Errorf("round %d: late insert = %v, want cancellation cause or ErrTxLost", round, late)
			}
			return duplicate
		})
		cancel(nil)
		if !errors.Is(err, cause) {
			t.Fatalf("round %d: Run = %v, want cancellation cause", round, err)
		}
		if ids := readItemIDs(t, db); len(ids) != 0 {
			t.Fatalf("round %d: saved IDs = %v, want none", round, ids)
		}
	}
}

func TestOpenRefusesMisleadingPaths(t *testing.T) {
	t.Chdir(t.TempDir())
	for _, path := range []string{":memory:", "a\x00b.db"} {
		db, err := Open(path)
		if err == nil {
			_ = db.Close()
			t.Errorf("Open(%q) succeeded, want an error", path)
		}
	}
	if matches, err := filepath.Glob("*"); err != nil || len(matches) != 0 {
		t.Errorf("files created = %v, %v; want none", matches, err)
	}
}

func TestOpenPathWithTwoLeadingSlashes(t *testing.T) {
	t.Parallel()
	dir := t.TempDir()
	if filepath.VolumeName(dir) != "" {
		t.Skip("two leading slashes name a network share on Windows")
	}
	path := filepath.Join(dir, "double.db")
	db, err := Open("/" + path)
	if err != nil {
		t.Fatalf("Open: %v", err)
	}
	defer func() { _ = db.Close() }()
	if matches, globErr := filepath.Glob(path); globErr != nil || len(matches) != 1 {
		t.Errorf("database file = %v, %v; want %s", matches, globErr, path)
	}
}

func TestCheckWorksWhileRowsAreOpen(t *testing.T) {
	t.Parallel()
	db, runner := openLostTest(t)
	err := runner.Run(t.Context(), sql.TxOptions{}, func(ctx context.Context, tx *persistence.Tx) error {
		for id := 1; id <= 3; id++ {
			if err := insertID(ctx, tx, id); err != nil {
				return err
			}
		}
		rows, err := tx.QueryContext(ctx, "SELECT id FROM items WHERE id < 10 ORDER BY id")
		if err != nil {
			return err
		}
		defer func() { _ = rows.Close() }()
		for rows.Next() {
			var id int
			if err := rows.Scan(&id); err != nil {
				return err
			}
			if err := insertID(ctx, tx, id+10); err != nil {
				return err
			}
		}
		return rows.Err()
	})
	if err != nil {
		t.Fatalf("Run: %v", err)
	}
	if ids := readItemIDs(t, db); len(ids) != 6 {
		t.Errorf("rows = %v, want 6 rows", ids)
	}
}
