package sqlite

import (
	"context"
	"database/sql"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"runtime"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/concertalis/persistence"
	"github.com/concertalis/persistence/conformance"
	modernsqlite "modernc.org/sqlite"
)

type rowQuerier interface {
	QueryRowContext(ctx context.Context, query string, args ...any) *sql.Row
}

func TestOpenContextCanceled(t *testing.T) {
	t.Parallel()
	path := filepath.Join(t.TempDir(), "canceled.db")
	ctx, cancel := context.WithCancel(t.Context())
	cancel()
	db, err := OpenContext(ctx, path)
	if db != nil {
		_ = db.Close()
		t.Fatal("OpenContext returned a database after cancellation")
	}
	if !errors.Is(err, context.Canceled) {
		t.Errorf("OpenContext = %v, want context.Canceled", err)
	}
	if _, err := os.Stat(path); !errors.Is(err, os.ErrNotExist) {
		t.Errorf("Stat = %v, want no database file", err)
	}
}

func TestNumberedParameters(t *testing.T) {
	t.Parallel()
	db, err := OpenMemory()
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = db.Close() }()
	var a, b, c int
	err = db.QueryRowContext(t.Context(), "SELECT CAST($2 AS INTEGER), CAST($1 AS INTEGER), CAST($2 AS INTEGER)", 4, 8).Scan(&a, &b, &c)
	if err != nil || a != 8 || b != 4 || c != 8 {
		t.Errorf("Scan = (%d, %d, %d), %v; want (8, 4, 8)", a, b, c, err)
	}
}

func pragmaInt(t *testing.T, q rowQuerier, pragma string) int {
	t.Helper()
	var value int
	if err := q.QueryRowContext(context.Background(), "PRAGMA "+pragma).Scan(&value); err != nil {
		t.Fatalf("PRAGMA %s: %v", pragma, err)
	}
	return value
}

func pragmaText(t *testing.T, q rowQuerier, pragma string) string {
	t.Helper()
	var value string
	if err := q.QueryRowContext(context.Background(), "PRAGMA "+pragma).Scan(&value); err != nil {
		t.Fatalf("PRAGMA %s: %v", pragma, err)
	}
	return strings.ToLower(value)
}

func assertDefaultPragmas(t *testing.T, q rowQuerier, wantWAL bool) {
	t.Helper()
	if got := pragmaInt(t, q, "foreign_keys"); got != 1 {
		t.Errorf("PRAGMA foreign_keys = %d, want 1", got)
	}
	if got := pragmaInt(t, q, "busy_timeout"); got != 5000 {
		t.Errorf("PRAGMA busy_timeout = %d, want 5000", got)
	}
	mode := pragmaText(t, q, "journal_mode")
	if wantWAL {
		if mode != "wal" {
			t.Errorf("PRAGMA journal_mode = %q, want wal", mode)
		}
	} else if mode == "wal" {
		t.Errorf("in-memory PRAGMA journal_mode = %q, want not wal", mode)
	}
}

func TestOpenFileDefaultsOnEveryConnection(t *testing.T) {
	t.Parallel()
	path := filepath.Join(t.TempDir(), "defaults.db")
	db, err := Open(path)
	if err != nil {
		t.Fatalf("Open: %v", err)
	}
	t.Cleanup(func() {
		if closeErr := db.Close(); closeErr != nil {
			t.Errorf("Close: %v", closeErr)
		}
	})
	if _, err := os.Stat(path); err != nil {
		t.Fatalf("database file: %v", err)
	}
	db.SetMaxOpenConns(3)
	ctx := context.Background()
	conns := make([]*sql.Conn, 0, 3)
	for range 3 {
		conn, err := db.Conn(ctx)
		if err != nil {
			t.Fatalf("Conn: %v", err)
		}
		t.Cleanup(func() { _ = conn.Close() })
		conns = append(conns, conn)
	}
	if _, err := conns[0].ExecContext(ctx, "CREATE TABLE parent (id INTEGER PRIMARY KEY)"); err != nil {
		t.Fatalf("create parent: %v", err)
	}
	if _, err := conns[0].ExecContext(ctx, "CREATE TABLE child (id INTEGER PRIMARY KEY, parent_id INTEGER NOT NULL REFERENCES parent(id))"); err != nil {
		t.Fatalf("create child: %v", err)
	}
	for index, conn := range conns {
		assertDefaultPragmas(t, conn, true)
		if _, err := conn.ExecContext(ctx, fmt.Sprintf("INSERT INTO child (id, parent_id) VALUES (%d, 999)", index+1)); err == nil {
			t.Errorf("connection %d inserted a child with a missing parent; foreign_keys is not on", index)
		}
	}
}

func TestOpenPathNamesDoNotChangeSettings(t *testing.T) {
	t.Parallel()
	base := t.TempDir()
	names := []string{
		"with spaces.db",
		"question?mark.db",
		"hash#mark.db",
		"percent%mark.db",
		`win\sep.db`,
	}
	for _, name := range names {
		t.Run(name, func(t *testing.T) {
			if runtime.GOOS == "windows" && strings.Contains(name, "?") {
				t.Skip("Windows file names cannot contain '?'")
			}
			path := filepath.Join(base, name)
			if mkErr := os.MkdirAll(filepath.Dir(path), 0o755); mkErr != nil {
				t.Fatalf("MkdirAll: %v", mkErr)
			}
			db, err := Open(path)
			if err != nil {
				t.Fatalf("Open(%q): %v", path, err)
			}
			t.Cleanup(func() {
				if closeErr := db.Close(); closeErr != nil {
					t.Errorf("Close: %v", closeErr)
				}
			})
			assertDefaultPragmas(t, db, true)
			if _, statErr := os.Stat(path); statErr != nil {
				t.Fatalf("file was not created at the exact path %q: %v", path, statErr)
			}
			for _, separator := range []string{"?", "#"} {
				if prefix, _, found := strings.Cut(path, separator); found {
					if _, statErr := os.Stat(prefix); !errors.Is(statErr, os.ErrNotExist) {
						t.Errorf("a file was created at truncated path %q", prefix)
					}
				}
			}
			assertImmediateLocking(t, db)
		})
	}
}

func assertImmediateLocking(t *testing.T, db *sql.DB) {
	t.Helper()
	ctx := context.Background()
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
	tx, err := connA.BeginTx(ctx, nil)
	if err != nil {
		t.Fatalf("BeginTx A: %v", err)
	}
	waitCtx, cancel := context.WithTimeout(ctx, 50*time.Millisecond)
	defer cancel()
	secondTx, beginErr := connB.BeginTx(waitCtx, nil)
	if beginErr == nil {
		_ = secondTx.Rollback()
		t.Fatal("second BeginTx succeeded while the first held the immediate lock")
	}
	if rollbackErr := tx.Rollback(); rollbackErr != nil {
		t.Fatalf("Rollback A: %v", rollbackErr)
	}
	secondTx, beginErr = connB.BeginTx(ctx, nil)
	if beginErr != nil {
		t.Fatalf("BeginTx B after release: %v", beginErr)
	}
	if rollbackErr := secondTx.Rollback(); rollbackErr != nil {
		t.Fatalf("Rollback B: %v", rollbackErr)
	}
}

func TestOpenMemory(t *testing.T) {
	t.Parallel()
	db, openErr := OpenMemory(WithMaxOpenConns(4))
	if openErr != nil {
		t.Fatalf("OpenMemory: %v", openErr)
	}
	t.Cleanup(func() {
		if closeErr := db.Close(); closeErr != nil {
			t.Errorf("Close: %v", closeErr)
		}
	})
	if got := db.Stats().MaxOpenConnections; got != 1 {
		t.Errorf("memory MaxOpenConnections = %d, want 1", got)
	}
	assertDefaultPragmas(t, db, false)
	ctx := context.Background()
	if _, err := db.ExecContext(ctx, "CREATE TABLE items (id INTEGER PRIMARY KEY, value TEXT NOT NULL)"); err != nil {
		t.Fatalf("create table: %v", err)
	}
	if _, err := db.ExecContext(ctx, "INSERT INTO items (id, value) VALUES (1, 'one')"); err != nil {
		t.Fatalf("insert: %v", err)
	}
	for range 3 {
		var value string
		if err := db.QueryRowContext(ctx, "SELECT value FROM items WHERE id = 1").Scan(&value); err != nil {
			t.Fatalf("select: %v", err)
		}
		if value != "one" {
			t.Fatalf("value = %q, want one", value)
		}
	}
	other, otherErr := OpenMemory()
	if otherErr != nil {
		t.Fatalf("second OpenMemory: %v", otherErr)
	}
	t.Cleanup(func() { _ = other.Close() })
	if _, err := other.ExecContext(ctx, "SELECT value FROM items WHERE id = 1"); err == nil {
		t.Fatal("second in-memory database sees the first database's table")
	}
}

func TestOpenOptions(t *testing.T) {
	t.Parallel()
	path := filepath.Join(t.TempDir(), "options.db")
	db, err := Open(path, WithMaxOpenConns(3), WithMaxIdleConns(2))
	if err != nil {
		t.Fatalf("Open: %v", err)
	}
	t.Cleanup(func() { _ = db.Close() })
	if got := db.Stats().MaxOpenConnections; got != 3 {
		t.Errorf("MaxOpenConnections = %d, want 3", got)
	}
	for name, opt := range map[string]Option{
		"negative open": WithMaxOpenConns(-1),
		"negative idle": WithMaxIdleConns(-1),
	} {
		if _, openErr := Open(filepath.Join(t.TempDir(), strings.ReplaceAll(name, " ", "-")+".db"), opt); openErr == nil {
			t.Errorf("%s option was accepted", name)
		}
	}
}

func TestDialectCheckOptions(t *testing.T) {
	t.Parallel()
	dialect := Dialect()
	if dialect.Name() != "sqlite" {
		t.Errorf("Name = %q, want sqlite", dialect.Name())
	}
	for _, opts := range []sql.TxOptions{
		{},
		{Isolation: sql.LevelDefault},
		{Isolation: sql.LevelSerializable},
	} {
		if err := dialect.CheckOptions(opts); err != nil {
			t.Errorf("CheckOptions(%+v) = %v, want nil", opts, err)
		}
	}
	if err := dialect.CheckOptions(sql.TxOptions{ReadOnly: true}); err == nil {
		t.Error("CheckOptions accepted ReadOnly")
	}
	for _, level := range []sql.IsolationLevel{
		sql.LevelReadUncommitted,
		sql.LevelReadCommitted,
		sql.LevelWriteCommitted,
		sql.LevelRepeatableRead,
		sql.LevelSnapshot,
		sql.LevelLinearizable,
	} {
		if err := dialect.CheckOptions(sql.TxOptions{Isolation: level}); err == nil {
			t.Errorf("CheckOptions accepted isolation level %v", level)
		}
	}
}

func TestDialectIsConflict(t *testing.T) {
	t.Parallel()
	path := filepath.Join(t.TempDir(), "busy.db")
	db, err := Open(path)
	if err != nil {
		t.Fatalf("Open: %v", err)
	}
	t.Cleanup(func() { _ = db.Close() })
	ctx := context.Background()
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
	if _, err := connA.ExecContext(ctx, "PRAGMA busy_timeout = 0"); err != nil {
		t.Fatalf("set busy_timeout A: %v", err)
	}
	if _, err := connB.ExecContext(ctx, "PRAGMA busy_timeout = 0"); err != nil {
		t.Fatalf("set busy_timeout B: %v", err)
	}
	if _, err := connA.ExecContext(ctx, "BEGIN IMMEDIATE"); err != nil {
		t.Fatalf("BEGIN IMMEDIATE A: %v", err)
	}
	defer func() { _, _ = connA.ExecContext(ctx, "ROLLBACK") }()
	_, busyErr := connB.ExecContext(ctx, "BEGIN IMMEDIATE")
	if busyErr == nil {
		t.Fatal("second BEGIN IMMEDIATE succeeded, want busy error")
	}
	var sqliteErr *modernsqlite.Error
	if !errors.As(busyErr, &sqliteErr) {
		t.Fatalf("busy error = %T %v, want *sqlite.Error", busyErr, busyErr)
	}
	if !conflictCode(sqliteErr.Code()) {
		t.Fatalf("busy code = %d, want conflict code", sqliteErr.Code())
	}
	dialect := Dialect()
	if !dialect.IsConflict(busyErr) {
		t.Errorf("IsConflict(%v) = false, want true", busyErr)
	}
	if dialect.IsConflict(errors.New("database is locked")) {
		t.Error("IsConflict matched an error by message text")
	}
	if _, err := connA.ExecContext(ctx, "CREATE TABLE unique_items (id INTEGER PRIMARY KEY)"); err != nil {
		t.Fatalf("create table: %v", err)
	}
	if _, err := connA.ExecContext(ctx, "INSERT INTO unique_items (id) VALUES (1)"); err != nil {
		t.Fatalf("insert 1: %v", err)
	}
	_, constraintErr := connA.ExecContext(ctx, "INSERT INTO unique_items (id) VALUES (1)")
	if constraintErr == nil {
		t.Fatal("duplicate insert succeeded, want constraint error")
	}
	if dialect.IsConflict(constraintErr) {
		t.Errorf("IsConflict(constraint error) = true, want false")
	}
	if dialect.IsConflict(nil) {
		t.Error("IsConflict(nil) = true")
	}
	for _, code := range []int{5, 6, 5 | (1 << 8), 5 | (2 << 8), 6 | (1 << 8), 6 | (2 << 8)} {
		if !conflictCode(code) {
			t.Errorf("conflictCode(%d) = false, want true", code)
		}
	}
	for _, code := range []int{1, 19, 19 | (1 << 8), 19 | (1 << 16), 2067} {
		if conflictCode(code) {
			t.Errorf("conflictCode(%d) = true, want false", code)
		}
	}
}

func TestRawDriverIgnoresReadOnlyAndIsolation(t *testing.T) {
	t.Parallel()
	path := filepath.Join(t.TempDir(), "raw.db")
	db, openErr := Open(path)
	if openErr != nil {
		t.Fatalf("Open: %v", openErr)
	}
	t.Cleanup(func() { _ = db.Close() })
	ctx := context.Background()
	if _, execErr := db.ExecContext(ctx, "CREATE TABLE items (id INTEGER PRIMARY KEY, value TEXT NOT NULL)"); execErr != nil {
		t.Fatalf("create table: %v", execErr)
	}
	readOnlyTx, txErr := db.BeginTx(ctx, &sql.TxOptions{ReadOnly: true})
	if txErr != nil {
		t.Fatalf("BeginTx ReadOnly: %v", txErr)
	}
	if _, err := readOnlyTx.ExecContext(ctx, "INSERT INTO items (id, value) VALUES (1, 'one')"); err != nil {
		t.Fatalf("insert in ReadOnly transaction: %v", err)
	}
	if err := readOnlyTx.Commit(); err != nil {
		t.Fatalf("Commit ReadOnly: %v", err)
	}
	var count int
	if err := db.QueryRowContext(ctx, "SELECT COUNT(*) FROM items WHERE id = 1").Scan(&count); err != nil {
		t.Fatalf("count: %v", err)
	}
	if count != 1 {
		t.Fatalf("count = %d, want 1 (the driver ignored ReadOnly)", count)
	}
	for _, level := range []sql.IsolationLevel{
		sql.LevelDefault,
		sql.LevelReadUncommitted,
		sql.LevelReadCommitted,
		sql.LevelWriteCommitted,
		sql.LevelRepeatableRead,
		sql.LevelSnapshot,
		sql.LevelSerializable,
		sql.LevelLinearizable,
	} {
		tx, beginErr := db.BeginTx(ctx, &sql.TxOptions{Isolation: level})
		if beginErr != nil {
			t.Errorf("raw BeginTx isolation %v = %v, want nil (driver accepts every level)", level, beginErr)
			continue
		}
		if rollbackErr := tx.Rollback(); rollbackErr != nil {
			t.Errorf("rollback isolation %v: %v", level, rollbackErr)
		}
	}
	if err := Dialect().CheckOptions(sql.TxOptions{ReadOnly: true}); err == nil {
		t.Error("adapter Dialect accepted ReadOnly")
	}
}

func TestCancelledTransactionCommitReturnsErrTxDone(t *testing.T) {
	t.Parallel()
	path := filepath.Join(t.TempDir(), "cancel2.db")
	db, openErr := Open(path)
	if openErr != nil {
		t.Fatalf("Open: %v", openErr)
	}
	t.Cleanup(func() { _ = db.Close() })
	ctx := context.Background()
	if _, execErr := db.ExecContext(ctx, "CREATE TABLE items (id INTEGER PRIMARY KEY)"); execErr != nil {
		t.Fatalf("create table: %v", execErr)
	}
	txCtx, cancel := context.WithCancel(ctx)
	tx, txErr := db.BeginTx(txCtx, nil)
	if txErr != nil {
		t.Fatalf("BeginTx: %v", txErr)
	}
	if _, err := tx.ExecContext(ctx, "INSERT INTO items (id) VALUES (1)"); err != nil {
		t.Fatalf("insert: %v", err)
	}
	cancel()
	commitErr := tx.Commit()
	if commitErr == nil {
		t.Fatal("Commit after cancel returned nil")
	}
	// database/sql returns sql.ErrTxDone when its rollback wins the race; with
	// modernc.org/sqlite v1.64.0 the driver's Commit returns the context error
	// when Commit reaches the driver with a done context.
	if !errors.Is(commitErr, sql.ErrTxDone) && !errors.Is(commitErr, context.Canceled) {
		t.Fatalf("Commit after cancel = %v, want sql.ErrTxDone or context.Canceled", commitErr)
	}
	var count int
	if err := db.QueryRowContext(ctx, "SELECT COUNT(*) FROM items").Scan(&count); err != nil {
		t.Fatalf("count: %v", err)
	}
	if count != 0 {
		t.Fatalf("rows after cancelled commit = %d, want 0", count)
	}
}

func TestIgnoredStatementErrorCommitsOtherRows(t *testing.T) {
	t.Parallel()
	path := filepath.Join(t.TempDir(), "ignored.db")
	db, openErr := Open(path)
	if openErr != nil {
		t.Fatalf("Open: %v", openErr)
	}
	t.Cleanup(func() { _ = db.Close() })
	ctx := context.Background()
	if _, execErr := db.ExecContext(ctx, "CREATE TABLE items (id INTEGER PRIMARY KEY, value TEXT NOT NULL)"); execErr != nil {
		t.Fatalf("create table: %v", execErr)
	}
	runner, runnerErr := persistence.NewRunner(db, Dialect())
	if runnerErr != nil {
		t.Fatalf("NewRunner: %v", runnerErr)
	}
	runErr := runner.Run(ctx, sql.TxOptions{}, func(callbackCtx context.Context, tx *persistence.Tx) error {
		_, _ = tx.ExecContext(callbackCtx, "INSERT INTO missing_table (id) VALUES (99)")
		_, _ = tx.ExecContext(callbackCtx, "INSERT INTO items (id, value) VALUES (1, 'one')")
		return nil
	})
	if runErr != nil {
		t.Fatalf("Run: %v", runErr)
	}
	ids := readItemIDs(t, db)
	if len(ids) != 1 || ids[0] != 1 {
		t.Fatalf("ids = %v, want [1]", ids)
	}
}

func TestSavepointTimeoutRollsBackSavepointAndOuterCommits(t *testing.T) {
	t.Parallel()
	path := filepath.Join(t.TempDir(), "savepoint.db")
	db, openErr := Open(path)
	if openErr != nil {
		t.Fatalf("Open: %v", openErr)
	}
	t.Cleanup(func() { _ = db.Close() })
	ctx := context.Background()
	if _, execErr := db.ExecContext(ctx, "CREATE TABLE items (id INTEGER PRIMARY KEY)"); execErr != nil {
		t.Fatalf("create table: %v", execErr)
	}
	runner, runnerErr := persistence.NewRunner(db, Dialect())
	if runnerErr != nil {
		t.Fatalf("NewRunner: %v", runnerErr)
	}
	const longQuery = "WITH RECURSIVE numbers(n) AS (SELECT 1 UNION ALL SELECT n + 1 FROM numbers WHERE n < 1000000000) SELECT COUNT(*) FROM numbers"
	var saveErr error
	runErr := runner.Run(ctx, sql.TxOptions{}, func(callbackCtx context.Context, tx *persistence.Tx) error {
		if _, execErr := tx.ExecContext(callbackCtx, "INSERT INTO items (id) VALUES (1)"); execErr != nil {
			return execErr
		}
		innerCtx, cancelInner := context.WithTimeout(callbackCtx, 50*time.Millisecond)
		defer cancelInner()
		saveErr = tx.Savepoint(innerCtx, func(innerCallbackCtx context.Context, inner *persistence.Tx) error {
			var count int
			return inner.QueryRowContext(innerCallbackCtx, longQuery).Scan(&count)
		})
		_, laterErr := tx.ExecContext(callbackCtx, "INSERT INTO items (id) VALUES (2)")
		return laterErr
	})
	if saveErr == nil {
		t.Fatal("timed-out savepoint query succeeded, want error")
	}
	if runErr != nil {
		t.Fatalf("Run: %v", runErr)
	}
	ids := readItemIDs(t, db)
	if len(ids) != 2 || ids[0] != 1 || ids[1] != 2 {
		t.Fatalf("ids = %v, want [1 2]", ids)
	}
}

func TestTwoTransactionsReadThenWriteDefaultLockingBusy(t *testing.T) {
	t.Parallel()
	path := filepath.Join(t.TempDir(), "defaultlock.db")
	connector, connectorErr := modernsqlite.NewConnector(fileDSN(path, true, false))
	if connectorErr != nil {
		t.Fatalf("NewConnector: %v", connectorErr)
	}
	db := sql.OpenDB(connector)
	t.Cleanup(func() { _ = db.Close() })
	ctx := context.Background()
	db.SetMaxOpenConns(2)
	if _, execErr := db.ExecContext(ctx, "CREATE TABLE items (id INTEGER PRIMARY KEY, value TEXT NOT NULL)"); execErr != nil {
		t.Fatalf("create table: %v", execErr)
	}
	if _, execErr := db.ExecContext(ctx, "INSERT INTO items (id, value) VALUES (1, 'a')"); execErr != nil {
		t.Fatalf("insert: %v", execErr)
	}
	conn, connErr := db.Conn(ctx)
	if connErr != nil {
		t.Fatalf("Conn: %v", connErr)
	}
	if got := pragmaInt(t, conn, "busy_timeout"); got != 5000 {
		t.Fatalf("busy_timeout = %d, want 5000", got)
	}
	_ = conn.Close()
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
	var value string
	if err := tx1.QueryRowContext(ctx, "SELECT value FROM items WHERE id = 1").Scan(&value); err != nil {
		t.Fatalf("read 1: %v", err)
	}
	if err := tx2.QueryRowContext(ctx, "SELECT value FROM items WHERE id = 1").Scan(&value); err != nil {
		t.Fatalf("read 2: %v", err)
	}
	if _, err := tx1.ExecContext(ctx, "UPDATE items SET value = 'b' WHERE id = 1"); err != nil {
		t.Fatalf("write 1: %v", err)
	}
	start := time.Now()
	_, writeErr := tx2.ExecContext(ctx, "UPDATE items SET value = 'c' WHERE id = 1")
	elapsed := time.Since(start)
	if writeErr == nil {
		t.Fatal("second write succeeded, want SQLITE_BUSY")
	}
	if !Dialect().IsConflict(writeErr) {
		t.Errorf("IsConflict(%v) = false, want true", writeErr)
	}
	if elapsed >= 2*time.Second {
		t.Errorf("second write took %v, want at once despite busy_timeout 5000", elapsed)
	}
}

func TestImmediateLockingWaitsThenWorks(t *testing.T) {
	t.Parallel()
	path := filepath.Join(t.TempDir(), "immediate.db")
	db, openErr := Open(path)
	if openErr != nil {
		t.Fatalf("Open: %v", openErr)
	}
	t.Cleanup(func() { _ = db.Close() })
	ctx := context.Background()
	if _, execErr := db.ExecContext(ctx, "CREATE TABLE items (id INTEGER PRIMARY KEY)"); execErr != nil {
		t.Fatalf("create table: %v", execErr)
	}
	runner, runnerErr := persistence.NewRunner(db, Dialect())
	if runnerErr != nil {
		t.Fatalf("NewRunner: %v", runnerErr)
	}
	firstStarted := make(chan struct{})
	releaseFirst := make(chan struct{})
	firstDone := make(chan error, 1)
	go func() {
		firstDone <- runner.Run(ctx, sql.TxOptions{}, func(callbackCtx context.Context, tx *persistence.Tx) error {
			close(firstStarted)
			<-releaseFirst
			_, execErr := tx.ExecContext(callbackCtx, "INSERT INTO items (id) VALUES (1)")
			return execErr
		})
	}()
	<-firstStarted
	secondEntered := make(chan struct{})
	secondDone := make(chan error, 1)
	go func() {
		secondDone <- runner.Run(ctx, sql.TxOptions{}, func(callbackCtx context.Context, tx *persistence.Tx) error {
			close(secondEntered)
			_, execErr := tx.ExecContext(callbackCtx, "INSERT INTO items (id) VALUES (2)")
			return execErr
		})
	}()
	select {
	case <-secondEntered:
		close(releaseFirst)
		firstErr := <-firstDone
		secondErr := <-secondDone
		t.Fatalf("second transaction entered while the first held the immediate lock (first=%v second=%v)", firstErr, secondErr)
	case <-time.After(100 * time.Millisecond):
	}
	close(releaseFirst)
	if err := <-firstDone; err != nil {
		t.Fatalf("first Run: %v", err)
	}
	select {
	case <-secondEntered:
	case <-time.After(5 * time.Second):
		t.Fatal("second transaction did not run after the first released the lock")
	}
	if err := <-secondDone; err != nil {
		t.Fatalf("second Run: %v", err)
	}
	ids := readItemIDs(t, db)
	if len(ids) != 2 || ids[0] != 1 || ids[1] != 2 {
		t.Fatalf("ids = %v, want [1 2]", ids)
	}
}

func readItemIDs(t *testing.T, db *sql.DB) []int {
	t.Helper()
	rows, err := db.QueryContext(context.Background(), "SELECT id FROM items ORDER BY id")
	if err != nil {
		t.Fatalf("select ids: %v", err)
	}
	defer func() { _ = rows.Close() }()
	var ids []int
	for rows.Next() {
		var id int
		if err := rows.Scan(&id); err != nil {
			t.Fatalf("scan id: %v", err)
		}
		ids = append(ids, id)
	}
	if err := rows.Err(); err != nil {
		t.Fatalf("rows: %v", err)
	}
	return ids
}

func TestConformance(t *testing.T) {
	t.Parallel()
	dir := t.TempDir()
	var counter atomic.Int64
	open := func() (*sql.DB, error) {
		path := filepath.Join(dir, fmt.Sprintf("conformance-%d.db", counter.Add(1)))
		return Open(path)
	}
	behaviour := conformance.Behaviour{
		ReadOnly:                        false,
		AcceptedIsolation:               []sql.IsolationLevel{sql.LevelSerializable},
		IgnoredStatementErrorKeepsRows:  true,
		SavepointTimeoutEndsTransaction: false,
		Conflict: func(t *testing.T, db *sql.DB, _ *persistence.Runner) error {
			t.Helper()
			ctx := context.Background()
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
			if _, err := connA.ExecContext(ctx, "PRAGMA busy_timeout = 0"); err != nil {
				t.Fatalf("set busy_timeout A: %v", err)
			}
			if _, err := connB.ExecContext(ctx, "PRAGMA busy_timeout = 0"); err != nil {
				t.Fatalf("set busy_timeout B: %v", err)
			}
			if _, err := connA.ExecContext(ctx, "BEGIN IMMEDIATE"); err != nil {
				t.Fatalf("BEGIN IMMEDIATE A: %v", err)
			}
			defer func() { _, _ = connA.ExecContext(ctx, "ROLLBACK") }()
			_, busyErr := connB.ExecContext(ctx, "BEGIN IMMEDIATE")
			return busyErr
		},
	}
	conformance.Run(t, open, Dialect(), behaviour)
}
