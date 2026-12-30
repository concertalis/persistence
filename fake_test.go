package persistence

import (
	"context"
	"database/sql"
	"database/sql/driver"
	"errors"
	"io"
	"runtime"
	"strings"
	"sync"
	"testing"
	"time"
)

type fakeDB struct {
	beginHook     func(context.Context, *sql.TxOptions) error
	execHook      func(context.Context, string) error
	commitHook    func() error
	rollbackHook  func() error
	statements    []string
	begins        []sql.TxOptions
	beginCalls    int
	commitCalls   int
	rollbackCalls int
	openTx        int
	openConns     int
	mu            sync.Mutex
}

func newFakeDB(t *testing.T) (*fakeDB, *sql.DB) {
	t.Helper()
	fake := &fakeDB{}
	db := sql.OpenDB(fakeConnector{fake: fake})
	t.Cleanup(func() {
		if err := db.Close(); err != nil {
			t.Errorf("Close: %v", err)
		}
		// A cancelled transaction can release its connection just after Run
		// returns, in database/sql's awaitDone goroutine. Wait for it to be
		// released before checking the counter.
		deadline := time.Now().Add(2 * time.Second)
		for db.Stats().InUse != 0 && time.Now().Before(deadline) {
			runtime.Gosched()
		}
		stats := db.Stats()
		if stats.InUse != 0 {
			t.Errorf("db.Stats().InUse = %d, want 0", stats.InUse)
		}
		fake.mu.Lock()
		openTx := fake.openTx
		openConns := fake.openConns
		fake.mu.Unlock()
		if openTx != 0 {
			t.Errorf("open transactions = %d, want 0", openTx)
		}
		if openConns != 0 {
			t.Errorf("open connections = %d, want 0", openConns)
		}
	})
	return fake, db
}

func (f *fakeDB) snapshot() (statements []string, begins int, commits int, rollbacks int) {
	f.mu.Lock()
	defer f.mu.Unlock()
	return append([]string(nil), f.statements...), f.beginCalls, f.commitCalls, f.rollbackCalls
}

func (f *fakeDB) setExecHook(hook func(context.Context, string) error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.execHook = hook
}

func (f *fakeDB) setCommitHook(hook func() error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.commitHook = hook
}

func (f *fakeDB) setRollbackHook(hook func() error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.rollbackHook = hook
}

func (f *fakeDB) setBeginHook(hook func(context.Context, *sql.TxOptions) error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.beginHook = hook
}

type fakeConnector struct{ fake *fakeDB }

func (c fakeConnector) Connect(context.Context) (driver.Conn, error) {
	c.fake.mu.Lock()
	c.fake.openConns++
	c.fake.mu.Unlock()
	return &fakeConn{fake: c.fake}, nil
}

func (c fakeConnector) Driver() driver.Driver { return fakeDriver{} }

type fakeDriver struct{}

func (fakeDriver) Open(string) (driver.Conn, error) {
	return nil, errors.New("fake driver must be opened with OpenDB")
}

type fakeConn struct {
	fake *fakeDB
}

func (c *fakeConn) Prepare(string) (driver.Stmt, error) {
	return nil, errors.New("fake driver uses ExecerContext")
}

func (c *fakeConn) Close() error {
	c.fake.mu.Lock()
	c.fake.openConns--
	c.fake.mu.Unlock()
	return nil
}

func (c *fakeConn) Begin() (driver.Tx, error) {
	return c.BeginTx(context.Background(), driver.TxOptions{})
}

func (c *fakeConn) BeginTx(ctx context.Context, opts driver.TxOptions) (driver.Tx, error) {
	f := c.fake
	f.mu.Lock()
	f.beginCalls++
	var txOptions sql.TxOptions
	if opts.Isolation != 0 {
		txOptions.Isolation = sql.IsolationLevel(opts.Isolation)
	}
	txOptions.ReadOnly = opts.ReadOnly
	f.begins = append(f.begins, txOptions)
	hook := f.beginHook
	f.mu.Unlock()
	if hook != nil {
		if err := hook(ctx, &txOptions); err != nil {
			return nil, err
		}
	}
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	f.mu.Lock()
	f.openTx++
	f.mu.Unlock()
	return &fakeTx{fake: f}, nil
}

func (c *fakeConn) ExecContext(ctx context.Context, query string, _ []driver.NamedValue) (driver.Result, error) {
	return c.fake.exec(ctx, query)
}

func (c *fakeConn) QueryContext(ctx context.Context, query string, _ []driver.NamedValue) (driver.Rows, error) {
	if _, err := c.fake.exec(ctx, query); err != nil {
		return nil, err
	}
	return emptyRows{}, nil
}

func (f *fakeDB) exec(ctx context.Context, query string) (driver.Result, error) {
	f.mu.Lock()
	f.statements = append(f.statements, query)
	hook := f.execHook
	f.mu.Unlock()
	if hook != nil {
		if err := hook(ctx, query); err != nil {
			return nil, err
		}
	}
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	return driver.RowsAffected(1), nil
}

type fakeTx struct {
	fake *fakeDB
	done bool
	mu   sync.Mutex
}

func (t *fakeTx) Commit() error {
	t.mu.Lock()
	if t.done {
		t.mu.Unlock()
		return driver.ErrBadConn
	}
	t.done = true
	t.mu.Unlock()
	f := t.fake
	f.mu.Lock()
	f.commitCalls++
	f.openTx--
	hook := f.commitHook
	f.mu.Unlock()
	if hook != nil {
		return hook()
	}
	return nil
}

func (t *fakeTx) Rollback() error {
	t.mu.Lock()
	if t.done {
		t.mu.Unlock()
		return driver.ErrBadConn
	}
	t.done = true
	t.mu.Unlock()
	f := t.fake
	f.mu.Lock()
	f.rollbackCalls++
	f.openTx--
	hook := f.rollbackHook
	f.mu.Unlock()
	if hook != nil {
		return hook()
	}
	return nil
}

type emptyRows struct{}

func (emptyRows) Columns() []string              { return []string{"value"} }
func (emptyRows) Close() error                   { return nil }
func (emptyRows) Next(dest []driver.Value) error { return io.EOF }

type fakeDialect struct {
	checkErr  error
	check     func(context.Context, *sql.Tx) error
	name      string
	checkOpts []sql.TxOptions
	conflicts []error
	checks    int
	mu        sync.Mutex
}

func (d *fakeDialect) Name() string { return d.name }

func (d *fakeDialect) CheckOptions(opts sql.TxOptions) error {
	d.mu.Lock()
	d.checks++
	d.checkOpts = append(d.checkOpts, opts)
	d.mu.Unlock()
	return d.checkErr
}

func (d *fakeDialect) CheckTransaction(ctx context.Context, tx *sql.Tx) error {
	if d.check == nil {
		return nil
	}
	return d.check(ctx, tx)
}

func (d *fakeDialect) IsConflict(err error) bool {
	if err == nil {
		return false
	}
	for _, target := range d.conflicts {
		if errors.Is(err, target) {
			return true
		}
	}
	return false
}

func statementsContaining(statements []string, prefix string) []string {
	var out []string
	for _, statement := range statements {
		if strings.HasPrefix(statement, prefix) {
			out = append(out, statement)
		}
	}
	return out
}
