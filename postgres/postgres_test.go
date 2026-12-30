package postgres

import (
	"context"
	"database/sql"
	"errors"
	"fmt"
	"net/url"
	"os"
	"strings"
	"testing"
	"time"

	"github.com/concertalis/persistence"
	"github.com/concertalis/persistence/conformance"
	"github.com/jackc/pgx/v5/pgconn"
)

func requirePostgres(t *testing.T) string {
	t.Helper()
	dsn := os.Getenv("PERSISTENCE_POSTGRES_DSN")
	if dsn == "" {
		if os.Getenv("PERSISTENCE_REQUIRE_POSTGRES") == "1" {
			t.Fatal("PERSISTENCE_POSTGRES_DSN is required when PERSISTENCE_REQUIRE_POSTGRES=1")
		}
		t.Skip("PERSISTENCE_POSTGRES_DSN is not set; skipping PostgreSQL tests (set PERSISTENCE_REQUIRE_POSTGRES=1 to require them)")
	}
	return dsn
}

func TestOpenContextCanceled(t *testing.T) {
	t.Parallel()
	ctx, cancel := context.WithCancel(t.Context())
	cancel()
	db, err := OpenContext(ctx, "host=127.0.0.1 port=1 user=postgres dbname=persistence sslmode=disable")
	if db != nil {
		_ = db.Close()
		t.Fatal("OpenContext returned a database after cancellation")
	}
	if !errors.Is(err, context.Canceled) {
		t.Errorf("OpenContext = %v, want context.Canceled", err)
	}
}

func TestNumberedParameters(t *testing.T) {
	t.Parallel()
	db := openTestDB(t, requirePostgres(t))
	var a, b, c int
	err := db.QueryRowContext(t.Context(), "SELECT CAST($2 AS INTEGER), CAST($1 AS INTEGER), CAST($2 AS INTEGER)", 4, 8).Scan(&a, &b, &c)
	if err != nil || a != 8 || b != 4 || c != 8 {
		t.Errorf("Scan = (%d, %d, %d), %v; want (8, 4, 8)", a, b, c, err)
	}
}

func openTestDB(t *testing.T, dsn string, opts ...Option) *sql.DB {
	t.Helper()
	db, err := Open(dsn, opts...)
	if err != nil {
		t.Fatalf("Open: %v", err)
	}
	t.Cleanup(func() {
		if closeErr := db.Close(); closeErr != nil {
			t.Errorf("Close: %v", closeErr)
		}
	})
	return db
}

func pgErrorCode(err error) string {
	if pgErr, ok := errors.AsType[*pgconn.PgError](err); ok {
		return pgErr.Code
	}
	return ""
}

func resetTable(t *testing.T, db *sql.DB, name string) {
	t.Helper()
	ctx := context.Background()
	if _, err := db.ExecContext(ctx, "DROP TABLE IF EXISTS "+name); err != nil {
		t.Fatalf("drop table %s: %v", name, err)
	}
	if _, err := db.ExecContext(ctx, fmt.Sprintf("CREATE TABLE %s (id INTEGER PRIMARY KEY, value INTEGER NOT NULL)", name)); err != nil {
		t.Fatalf("create table %s: %v", name, err)
	}
}

func countRows(t *testing.T, db *sql.DB, table string) int {
	t.Helper()
	var count int
	if err := db.QueryRowContext(context.Background(), "SELECT COUNT(*) FROM "+table).Scan(&count); err != nil {
		t.Fatalf("count %s: %v", table, err)
	}
	return count
}

func TestOpenRejectsBadInputWithoutLeakingPassword(t *testing.T) {
	t.Parallel()
	cases := []struct {
		name    string
		dsn     string
		secrets []string
	}{
		{
			name:    "url invalid port",
			dsn:     "postgres://alice:url-secret-marker@localhost:notaport/persistence?sslmode=disable",
			secrets: []string{"url-secret-marker"},
		},
		{
			name:    "url encoded password",
			dsn:     "postgres://alice:url%40secret-marker@localhost:notaport/persistence?sslmode=disable",
			secrets: []string{"url%40secret-marker", "url@secret-marker"},
		},
		{
			name:    "key value invalid port",
			dsn:     "host=localhost port=notaport user=alice password=kv-secret-marker dbname=persistence sslmode=disable",
			secrets: []string{"kv-secret-marker"},
		},
		{
			name:    "key value quoted password",
			dsn:     "host=localhost port=notaport user=alice password='kv space secret' dbname=persistence sslmode=disable",
			secrets: []string{"kv space secret", url.QueryEscape("kv space secret")},
		},
		{
			name:    "url ping failure",
			dsn:     "postgres://alice:ping-url-secret@127.0.0.1:1/persistence?sslmode=disable&connect_timeout=1",
			secrets: []string{"ping-url-secret"},
		},
		{
			name:    "key value ping failure",
			dsn:     "host=127.0.0.1 port=1 user=alice password=ping-kv-secret dbname=persistence sslmode=disable connect_timeout=1",
			secrets: []string{"ping-kv-secret"},
		},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			db, err := Open(tc.dsn)
			if db != nil {
				_ = db.Close()
				t.Fatal("Open returned a database with an error")
			}
			if err == nil {
				t.Fatal("Open accepted an invalid or unreachable DSN")
			}
			for _, secret := range tc.secrets {
				if strings.Contains(err.Error(), secret) {
					t.Errorf("error %q contains the password %q", err.Error(), secret)
				}
			}
		})
	}
	if _, err := Open("   "); err == nil {
		t.Fatal("Open accepted an empty DSN")
	}
	for name, opt := range map[string]Option{
		"zero open":     WithMaxOpenConns(0),
		"negative idle": WithMaxIdleConns(-1),
	} {
		if _, err := Open("host=127.0.0.1", opt); err == nil {
			t.Errorf("%s option was accepted", name)
		}
	}
}

func TestDialectCheckOptions(t *testing.T) {
	t.Parallel()
	dialect := Dialect()
	if dialect.Name() != "postgres" {
		t.Errorf("Name = %q, want postgres", dialect.Name())
	}
	accepted := []sql.TxOptions{
		{},
		{Isolation: sql.LevelDefault},
		{Isolation: sql.LevelReadUncommitted},
		{Isolation: sql.LevelReadCommitted},
		{Isolation: sql.LevelRepeatableRead},
		{Isolation: sql.LevelSnapshot},
		{Isolation: sql.LevelSerializable},
		{ReadOnly: true},
		{Isolation: sql.LevelSerializable, ReadOnly: true},
	}
	for _, opts := range accepted {
		if err := dialect.CheckOptions(opts); err != nil {
			t.Errorf("CheckOptions(%+v) = %v, want nil", opts, err)
		}
	}
	for _, level := range []sql.IsolationLevel{sql.LevelWriteCommitted, sql.LevelLinearizable} {
		if err := dialect.CheckOptions(sql.TxOptions{Isolation: level}); err == nil {
			t.Errorf("CheckOptions accepted %v", level)
		}
	}
}

func TestDialectIsConflictSQLStates(t *testing.T) {
	t.Parallel()
	dialect := Dialect()
	for _, code := range []string{"40001", "40P01"} {
		err := fmt.Errorf("wrapped: %w", &pgconn.PgError{Code: code, Message: "conflict"})
		if !dialect.IsConflict(err) {
			t.Errorf("IsConflict(%s) = false, want true", code)
		}
	}
	for _, code := range []string{"23505", "25P02", "08006"} {
		err := &pgconn.PgError{Code: code, Message: "not a retryable conflict"}
		if dialect.IsConflict(err) {
			t.Errorf("IsConflict(%s) = true, want false", code)
		}
	}
	if dialect.IsConflict(errors.New("40P01 deadlock detected")) {
		t.Error("IsConflict matched an error by message text")
	}
	if dialect.IsConflict(nil) {
		t.Error("IsConflict(nil) = true")
	}
}

func TestOpenOptionsWithServer(t *testing.T) {
	dsn := requirePostgres(t)
	db := openTestDB(t, dsn, WithMaxOpenConns(3), WithMaxIdleConns(2))
	if got := db.Stats().MaxOpenConnections; got != 3 {
		t.Errorf("MaxOpenConnections = %d, want 3", got)
	}
}

func TestReadOnlyOption(t *testing.T) {
	dsn := requirePostgres(t)
	db := openTestDB(t, dsn)
	resetTable(t, db, "pg_test_readonly")
	ctx := context.Background()
	if err := Dialect().CheckOptions(sql.TxOptions{ReadOnly: true}); err != nil {
		t.Fatalf("CheckOptions(ReadOnly) = %v, want nil", err)
	}
	tx, err := db.BeginTx(ctx, &sql.TxOptions{ReadOnly: true})
	if err != nil {
		t.Fatalf("BeginTx ReadOnly: %v", err)
	}
	if _, execErr := tx.ExecContext(ctx, "INSERT INTO pg_test_readonly (id, value) VALUES (1, 1)"); execErr == nil {
		_ = tx.Rollback()
		t.Fatal("insert in ReadOnly transaction succeeded, want 25006")
	} else if code := pgErrorCode(execErr); code != "25006" {
		_ = tx.Rollback()
		t.Fatalf("insert in ReadOnly SQLSTATE = %q, want 25006 (%v)", code, execErr)
	}
	if rollbackErr := tx.Rollback(); rollbackErr != nil {
		t.Fatalf("Rollback: %v", rollbackErr)
	}
	if count := countRows(t, db, "pg_test_readonly"); count != 0 {
		t.Fatalf("rows = %d, want 0", count)
	}
}

func TestIsolationLevels(t *testing.T) {
	dsn := requirePostgres(t)
	db := openTestDB(t, dsn)
	ctx := context.Background()
	accepted := []sql.IsolationLevel{
		sql.LevelDefault,
		sql.LevelReadUncommitted,
		sql.LevelReadCommitted,
		sql.LevelRepeatableRead,
		sql.LevelSnapshot,
		sql.LevelSerializable,
	}
	for _, level := range accepted {
		tx, err := db.BeginTx(ctx, &sql.TxOptions{Isolation: level})
		if err != nil {
			t.Errorf("BeginTx isolation %v = %v, want nil", level, err)
			continue
		}
		if rollbackErr := tx.Rollback(); rollbackErr != nil {
			t.Errorf("rollback isolation %v: %v", level, rollbackErr)
		}
	}
	for _, level := range []sql.IsolationLevel{sql.LevelWriteCommitted, sql.LevelLinearizable} {
		if tx, err := db.BeginTx(ctx, &sql.TxOptions{Isolation: level}); err == nil {
			_ = tx.Rollback()
			t.Errorf("raw BeginTx accepted %v, want refusal", level)
		}
		if err := Dialect().CheckOptions(sql.TxOptions{Isolation: level}); err == nil {
			t.Errorf("Dialect CheckOptions accepted %v", level)
		}
	}
}

func TestIgnoredStatementErrorAbortsTransaction(t *testing.T) {
	dsn := requirePostgres(t)
	db := openTestDB(t, dsn)
	resetTable(t, db, "pg_test_ignored")
	runner, err := persistence.NewRunner(db, Dialect())
	if err != nil {
		t.Fatalf("NewRunner: %v", err)
	}
	ctx := context.Background()
	var secondErr error
	runErr := runner.Run(ctx, sql.TxOptions{}, func(callbackCtx context.Context, tx *persistence.Tx) error {
		_, _ = tx.ExecContext(callbackCtx, "INSERT INTO missing_table (id) VALUES (99)")
		_, secondErr = tx.ExecContext(callbackCtx, "INSERT INTO pg_test_ignored (id, value) VALUES (1, 1)")
		return nil
	})
	if code := pgErrorCode(secondErr); code != "25P02" {
		t.Errorf("statement after ignored error SQLSTATE = %q, want 25P02 (%v)", code, secondErr)
	}
	if Dialect().IsConflict(secondErr) {
		t.Error("Dialect.IsConflict(25P02) = true, want false")
	}
	if runErr == nil {
		t.Fatal("Run after ignored statement error succeeded, want commit failure")
	}
	if count := countRows(t, db, "pg_test_ignored"); count != 0 {
		t.Fatalf("rows = %d, want 0", count)
	}
}

func TestCancelledContextCommit(t *testing.T) {
	dsn := requirePostgres(t)
	db := openTestDB(t, dsn)
	resetTable(t, db, "pg_test_cancel")
	ctx := context.Background()
	txCtx, cancel := context.WithCancel(ctx)
	tx, err := db.BeginTx(txCtx, nil)
	if err != nil {
		t.Fatalf("BeginTx: %v", err)
	}
	if _, err := tx.ExecContext(ctx, "INSERT INTO pg_test_cancel (id, value) VALUES (1, 1)"); err != nil {
		t.Fatalf("insert: %v", err)
	}
	cancel()
	commitErr := tx.Commit()
	if commitErr == nil {
		t.Fatal("Commit after cancel returned nil")
	}
	// database/sql returns sql.ErrTxDone when its auto-rollback wins; with
	// pgx v5.13.0 the driver Commit receives the cancelled context and returns
	// context.Canceled instead.
	if !errors.Is(commitErr, sql.ErrTxDone) && !errors.Is(commitErr, context.Canceled) {
		t.Fatalf("Commit after cancel = %v, want sql.ErrTxDone or context.Canceled", commitErr)
	}
	if count := countRows(t, db, "pg_test_cancel"); count != 0 {
		t.Fatalf("rows = %d, want 0", count)
	}
}

func TestSavepointTimeoutLosesTransaction(t *testing.T) {
	dsn := requirePostgres(t)
	db := openTestDB(t, dsn)
	resetTable(t, db, "pg_test_savepoint")
	runner, err := persistence.NewRunner(db, Dialect())
	if err != nil {
		t.Fatalf("NewRunner: %v", err)
	}
	ctx := context.Background()
	const longQuery = "WITH RECURSIVE numbers(n) AS (SELECT 1 UNION ALL SELECT n + 1 FROM numbers WHERE n < 1000000000) SELECT COUNT(*) FROM numbers"
	var saveErr, laterErr error
	runErr := runner.Run(ctx, sql.TxOptions{}, func(callbackCtx context.Context, tx *persistence.Tx) error {
		if _, execErr := tx.ExecContext(callbackCtx, "INSERT INTO pg_test_savepoint (id, value) VALUES (1, 1)"); execErr != nil {
			return execErr
		}
		innerCtx, cancelInner := context.WithTimeout(callbackCtx, 50*time.Millisecond)
		defer cancelInner()
		saveErr = tx.Savepoint(innerCtx, func(innerCallbackCtx context.Context, inner *persistence.Tx) error {
			var count int
			return inner.QueryRowContext(innerCallbackCtx, longQuery).Scan(&count)
		})
		_, laterErr = tx.ExecContext(callbackCtx, "INSERT INTO pg_test_savepoint (id, value) VALUES (2, 2)")
		return nil
	})
	if saveErr == nil {
		t.Fatal("timed-out query inside savepoint succeeded, want error")
	}
	if laterErr == nil {
		t.Error("outer statement succeeded after the connection was lost")
	}
	if runErr == nil {
		t.Fatal("Run succeeded after the transaction was lost")
	}
	if count := countRows(t, db, "pg_test_savepoint"); count != 0 {
		t.Fatalf("rows = %d, want 0", count)
	}
}

func TestTwoTransactionsReadThenWriteBothSucceed(t *testing.T) {
	dsn := requirePostgres(t)
	db := openTestDB(t, dsn)
	resetTable(t, db, "pg_test_locking")
	ctx := context.Background()
	if _, err := db.ExecContext(ctx, "INSERT INTO pg_test_locking (id, value) VALUES (1, 0)"); err != nil {
		t.Fatalf("insert: %v", err)
	}
	tx1, err := db.BeginTx(ctx, nil)
	if err != nil {
		t.Fatalf("BeginTx 1: %v", err)
	}
	defer func() { _ = tx1.Rollback() }()
	tx2, err := db.BeginTx(ctx, nil)
	if err != nil {
		t.Fatalf("BeginTx 2: %v", err)
	}
	defer func() { _ = tx2.Rollback() }()
	var value int
	if err := tx1.QueryRowContext(ctx, "SELECT value FROM pg_test_locking WHERE id = 1").Scan(&value); err != nil {
		t.Fatalf("read 1: %v", err)
	}
	if err := tx2.QueryRowContext(ctx, "SELECT value FROM pg_test_locking WHERE id = 1").Scan(&value); err != nil {
		t.Fatalf("read 2: %v", err)
	}
	if _, err := tx1.ExecContext(ctx, "UPDATE pg_test_locking SET value = 1 WHERE id = 1"); err != nil {
		t.Fatalf("write 1: %v", err)
	}
	updateStarted := make(chan struct{})
	updateDone := make(chan error, 1)
	go func() {
		close(updateStarted)
		_, updateErr := tx2.ExecContext(ctx, "UPDATE pg_test_locking SET value = 2 WHERE id = 1")
		updateDone <- updateErr
	}()
	<-updateStarted
	if err := tx1.Commit(); err != nil {
		t.Fatalf("Commit 1: %v", err)
	}
	select {
	case updateErr := <-updateDone:
		if updateErr != nil {
			t.Fatalf("second write: %v", updateErr)
		}
	case <-time.After(10 * time.Second):
		t.Fatal("second write did not finish after the first committed")
	}
	if err := tx2.Commit(); err != nil {
		t.Fatalf("Commit 2: %v", err)
	}
	var got int
	if err := db.QueryRowContext(ctx, "SELECT value FROM pg_test_locking WHERE id = 1").Scan(&got); err != nil {
		t.Fatalf("final read: %v", err)
	}
	if got != 2 {
		t.Errorf("final value = %d, want 2", got)
	}
}

func causeSerializationFailure(t *testing.T, db *sql.DB) error {
	t.Helper()
	const table = "pg_conflict_serial"
	ctx := context.Background()
	resetTable(t, db, table)
	if _, err := db.ExecContext(ctx, "INSERT INTO pg_conflict_serial (id, value) VALUES (1, 0)"); err != nil {
		t.Fatalf("insert: %v", err)
	}
	txA, err := db.BeginTx(ctx, &sql.TxOptions{Isolation: sql.LevelSerializable})
	if err != nil {
		t.Fatalf("BeginTx A: %v", err)
	}
	defer func() { _ = txA.Rollback() }()
	txB, err := db.BeginTx(ctx, &sql.TxOptions{Isolation: sql.LevelSerializable})
	if err != nil {
		t.Fatalf("BeginTx B: %v", err)
	}
	defer func() { _ = txB.Rollback() }()
	var value int
	if err := txA.QueryRowContext(ctx, "SELECT value FROM pg_conflict_serial WHERE id = 1").Scan(&value); err != nil {
		t.Fatalf("read A: %v", err)
	}
	if err := txB.QueryRowContext(ctx, "SELECT value FROM pg_conflict_serial WHERE id = 1").Scan(&value); err != nil {
		t.Fatalf("read B: %v", err)
	}
	if _, err := txA.ExecContext(ctx, "UPDATE pg_conflict_serial SET value = 1 WHERE id = 1"); err != nil {
		t.Fatalf("update A: %v", err)
	}
	if err := txA.Commit(); err != nil {
		t.Fatalf("commit A: %v", err)
	}
	_, updateErr := txB.ExecContext(ctx, "UPDATE pg_conflict_serial SET value = 2 WHERE id = 1")
	if updateErr == nil {
		t.Fatal("second serializable update succeeded, want 40001")
	}
	return updateErr
}

func TestSerializationFailureWithTwoConnections(t *testing.T) {
	dsn := requirePostgres(t)
	db := openTestDB(t, dsn)
	err := causeSerializationFailure(t, db)
	if code := pgErrorCode(err); code != "40001" {
		t.Fatalf("serialization error SQLSTATE = %q, want 40001 (%v)", code, err)
	}
	if !Dialect().IsConflict(err) {
		t.Errorf("IsConflict(%v) = false, want true", err)
	}
}

func TestDeadlockWithTwoConnections(t *testing.T) {
	dsn := requirePostgres(t)
	db := openTestDB(t, dsn)
	const table = "pg_conflict_deadlock"
	resetTable(t, db, table)
	ctx, cancel := context.WithTimeout(context.Background(), 20*time.Second)
	defer cancel()
	if _, err := db.ExecContext(ctx, "INSERT INTO pg_conflict_deadlock (id, value) VALUES (1, 0), (2, 0)"); err != nil {
		t.Fatalf("insert: %v", err)
	}
	connA, err := db.Conn(ctx)
	if err != nil {
		t.Fatalf("Conn A: %v", err)
	}
	defer func() { _ = connA.Close() }()
	connB, err := db.Conn(ctx)
	if err != nil {
		t.Fatalf("Conn B: %v", err)
	}
	defer func() { _ = connB.Close() }()
	txA, err := connA.BeginTx(ctx, nil)
	if err != nil {
		t.Fatalf("BeginTx A: %v", err)
	}
	defer func() { _ = txA.Rollback() }()
	txB, err := connB.BeginTx(ctx, nil)
	if err != nil {
		t.Fatalf("BeginTx B: %v", err)
	}
	defer func() { _ = txB.Rollback() }()
	if _, err := txA.ExecContext(ctx, "UPDATE pg_conflict_deadlock SET value = 1 WHERE id = 1"); err != nil {
		t.Fatalf("lock A: %v", err)
	}
	if _, err := txB.ExecContext(ctx, "UPDATE pg_conflict_deadlock SET value = 1 WHERE id = 2"); err != nil {
		t.Fatalf("lock B: %v", err)
	}
	type result struct {
		tx  *sql.Tx
		err error
	}
	done := make(chan result, 2)
	go func() {
		_, updateErr := txA.ExecContext(ctx, "UPDATE pg_conflict_deadlock SET value = 2 WHERE id = 2")
		done <- result{tx: txA, err: updateErr}
	}()
	go func() {
		_, updateErr := txB.ExecContext(ctx, "UPDATE pg_conflict_deadlock SET value = 2 WHERE id = 1")
		done <- result{tx: txB, err: updateErr}
	}()
	// PostgreSQL releases the loser's locks before the loser's error arrives, so
	// either answer can come first.
	loser, winner := <-done, <-done
	if loser.err == nil {
		loser, winner = winner, loser
	}
	if code := pgErrorCode(loser.err); code != "40P01" {
		t.Fatalf("deadlock error SQLSTATE = %q, want 40P01 (%v)", code, loser.err)
	}
	if !Dialect().IsConflict(loser.err) {
		t.Errorf("IsConflict(deadlock %v) = false, want true", loser.err)
	}
	if winner.err != nil {
		t.Fatalf("winning transaction after the deadlock: %v", winner.err)
	}
	if rollbackErr := loser.tx.Rollback(); rollbackErr != nil {
		t.Fatalf("rollback deadlock loser: %v", rollbackErr)
	}
	if commitErr := winner.tx.Commit(); commitErr != nil {
		t.Fatalf("commit deadlock winner: %v", commitErr)
	}
}

func TestConformance(t *testing.T) {
	dsn := requirePostgres(t)
	open := func() (*sql.DB, error) {
		db, err := Open(dsn)
		if err != nil {
			return nil, err
		}
		if _, execErr := db.ExecContext(context.Background(), "DROP TABLE IF EXISTS conformance_items"); execErr != nil {
			_ = db.Close()
			return nil, execErr
		}
		return db, nil
	}
	behaviour := conformance.Behaviour{
		ReadOnly:                        true,
		AcceptedIsolation:               []sql.IsolationLevel{sql.LevelReadUncommitted, sql.LevelReadCommitted, sql.LevelRepeatableRead, sql.LevelSnapshot, sql.LevelSerializable},
		IgnoredStatementErrorKeepsRows:  false,
		SavepointTimeoutEndsTransaction: true,
		Conflict: func(t *testing.T, db *sql.DB, _ *persistence.Runner) error {
			t.Helper()
			return causeSerializationFailure(t, db)
		},
	}
	conformance.Run(t, open, Dialect(), behaviour)
}
