package conformance_test

import (
	"context"
	"database/sql"
	"database/sql/driver"
	"errors"
	"fmt"
	"io"
	"maps"
	"os"
	"os/exec"
	"regexp"
	"slices"
	"sort"
	"strconv"
	"strings"
	"sync"
	"testing"

	"github.com/concertalis/persistence"
	"github.com/concertalis/persistence/conformance"
)

var errFakeConflict = errors.New("conformance fake conflict")

type fakeConfig struct {
	acceptedIsolation       []sql.IsolationLevel
	readOnly                bool
	refusesReadOnlyBegin    bool
	refusesReadOnlyRead     bool
	readOnlyWrites          bool
	rollbackNoop            bool
	ignoreSavepointRollback bool
	abortOnStatementError   bool
	conflict                bool
	ignoredErrorKeepsRows   bool
	timeoutEndsTx           bool
	writeTimeoutEndsTx      bool
	hidesLostTx             bool
}

func baseFakeConfig() fakeConfig {
	return fakeConfig{
		readOnly:              true,
		conflict:              true,
		acceptedIsolation:     []sql.IsolationLevel{sql.LevelSerializable},
		ignoredErrorKeepsRows: true,
		timeoutEndsTx:         false,
	}
}

type fakeDialect struct{ cfg fakeConfig }

func (d fakeDialect) Name() string { return "conformance-fake" }

func (d fakeDialect) CheckOptions(opts sql.TxOptions) error {
	accepted := opts.Isolation == sql.LevelDefault
	for _, level := range d.cfg.acceptedIsolation {
		if level == opts.Isolation {
			accepted = true
		}
	}
	if !accepted {
		return fmt.Errorf("isolation level %v refused", opts.Isolation)
	}
	if opts.ReadOnly && !d.cfg.readOnly {
		return errors.New("read-only transaction refused")
	}
	return nil
}

func (d fakeDialect) CheckTransaction(ctx context.Context, tx *sql.Tx) error {
	if d.cfg.hidesLostTx {
		return nil
	}
	var open bool
	if err := tx.QueryRowContext(ctx, "SELECT transaction_open").Scan(&open); err != nil {
		return err
	}
	if !open {
		return errors.New("fake transaction is gone")
	}
	return nil
}

func (d fakeDialect) IsConflict(err error) bool {
	return d.cfg.conflict && errors.Is(err, errFakeConflict)
}

func newFakeOpen(cfg fakeConfig) conformance.OpenFunc {
	return func() (*sql.DB, error) {
		engine := &fakeEngine{cfg: cfg, rows: make(map[int]string), committed: make(map[int]string)}
		return sql.OpenDB(fakeConnector{engine: engine}), nil
	}
}

func runFakeSuite(t *testing.T, cfg fakeConfig) {
	t.Helper()
	dialect := fakeDialect{cfg: cfg}
	conformance.Run(t, newFakeOpen(cfg), dialect, conformance.Behaviour{
		ReadOnly:                        cfg.readOnly,
		AcceptedIsolation:               cfg.acceptedIsolation,
		IgnoredStatementErrorKeepsRows:  cfg.ignoredErrorKeepsRows,
		SavepointTimeoutEndsTransaction: cfg.timeoutEndsTx,
		Conflict: func(*testing.T, *sql.DB, *persistence.Runner) error {
			return errFakeConflict
		},
	})
}

func TestConformingFakePassesSuite(t *testing.T) {
	t.Parallel()
	runFakeSuite(t, baseFakeConfig())
}

func TestFakeThatLosesTransactionsPassesSuite(t *testing.T) {
	t.Parallel()
	cfg := baseFakeConfig()
	cfg.writeTimeoutEndsTx = true
	runFakeSuite(t, cfg)
}

func TestSuiteFindsBrokenFakes(t *testing.T) {
	t.Parallel()
	cases := []struct {
		mutate  func(*fakeConfig)
		name    string
		subtest string
	}{
		{
			name:    "commits_on_error",
			subtest: "rollback_on_error",
			mutate:  func(cfg *fakeConfig) { cfg.rollbackNoop = true },
		},
		{
			name:    "ignores_savepoint_rollback",
			subtest: "nested_savepoints",
			mutate:  func(cfg *fakeConfig) { cfg.ignoreSavepointRollback = true },
		},
		{
			name:    "refuses_read_only_begin",
			subtest: "read_only",
			mutate:  func(cfg *fakeConfig) { cfg.refusesReadOnlyBegin = true },
		},
		{
			name:    "refuses_read_only_read",
			subtest: "read_only",
			mutate:  func(cfg *fakeConfig) { cfg.refusesReadOnlyRead = true },
		},
		{
			name:    "accepts_read_only_and_writes",
			subtest: "read_only",
			mutate:  func(cfg *fakeConfig) { cfg.readOnlyWrites = true },
		},
		{
			name:    "reports_no_conflict",
			subtest: "conflict_detection",
			mutate:  func(cfg *fakeConfig) { cfg.conflict = false },
		},
		{
			name:    "hides_a_lost_transaction",
			subtest: "write_timeout",
			mutate:  func(cfg *fakeConfig) { cfg.writeTimeoutEndsTx, cfg.hidesLostTx = true, true },
		},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			cmd := exec.Command(os.Args[0], "-test.run=^TestBrokenFakeSuite$", "-test.v")
			cmd.Env = append(os.Environ(), "CONFORMANCE_BROKEN="+tc.name)
			output, err := cmd.CombinedOutput()
			if err == nil {
				t.Fatalf("conformance suite passed broken fake %s:\n%s", tc.name, output)
			}
			want := "--- FAIL: TestBrokenFakeSuite/" + tc.subtest
			if !strings.Contains(string(output), want) {
				t.Fatalf("output for broken fake %s does not contain %q:\n%s", tc.name, want, output)
			}
		})
	}
}

func TestBrokenFakeSuite(t *testing.T) {
	name := os.Getenv("CONFORMANCE_BROKEN")
	if name == "" {
		return
	}
	cfg := baseFakeConfig()
	switch name {
	case "commits_on_error":
		cfg.rollbackNoop = true
	case "ignores_savepoint_rollback":
		cfg.ignoreSavepointRollback = true
	case "refuses_read_only_begin":
		cfg.refusesReadOnlyBegin = true
	case "refuses_read_only_read":
		cfg.refusesReadOnlyRead = true
	case "accepts_read_only_and_writes":
		cfg.readOnlyWrites = true
	case "reports_no_conflict":
		cfg.conflict = false
	case "hides_a_lost_transaction":
		cfg.writeTimeoutEndsTx, cfg.hidesLostTx = true, true
	default:
		t.Fatalf("unknown broken fake %q", name)
	}
	runFakeSuite(t, cfg)
}

type fakeEngine struct {
	rows       map[int]string
	committed  map[int]string
	base       map[int]string
	savepoints []fakeSavepoint
	cfg        fakeConfig
	mu         sync.Mutex
	inTx       bool
	readOnly   bool
	aborted    bool
	lost       bool
}

type fakeSavepoint struct {
	rows map[int]string
	name string
}

func copyRows(rows map[int]string) map[int]string {
	out := make(map[int]string, len(rows))
	maps.Copy(out, rows)
	return out
}

var fakeInsertPattern = regexp.MustCompile(`VALUES \((\d+), '([^']*)'\)`)

func parseFakeInsert(query string) (int, string, error) {
	match := fakeInsertPattern.FindStringSubmatch(query)
	if len(match) != 3 {
		return 0, "", fmt.Errorf("fake driver cannot parse insert %q", query)
	}
	id, err := strconv.Atoi(match[1])
	return id, match[2], err
}

func (e *fakeEngine) exec(query string) error {
	e.mu.Lock()
	defer e.mu.Unlock()
	if strings.HasPrefix(query, "CREATE TABLE") {
		return nil
	}
	if !e.inTx {
		return errors.New("no transaction")
	}
	if e.lost && strings.HasPrefix(query, "INSERT") {
		// Without a transaction the insert is saved at once.
		id, value, err := parseFakeInsert(query)
		if err == nil {
			e.committed[id] = value
		}
		return err
	}
	if e.aborted {
		return errors.New("transaction aborted")
	}
	if e.readOnly && !e.cfg.readOnlyWrites && strings.HasPrefix(query, "INSERT") {
		return errors.New("cannot execute INSERT in a read-only transaction")
	}
	switch {
	case strings.HasPrefix(query, "INSERT INTO missing_table"):
		if e.cfg.abortOnStatementError {
			e.aborted = true
		}
		return errors.New("missing table")
	case strings.HasPrefix(query, "INSERT INTO conformance_items"):
		id, value, err := parseFakeInsert(query)
		if err == nil {
			e.rows[id] = value
		}
		return err
	case strings.HasPrefix(query, "SAVEPOINT "):
		e.savepoints = append(e.savepoints, fakeSavepoint{name: strings.TrimPrefix(query, "SAVEPOINT "), rows: copyRows(e.rows)})
		return nil
	case strings.HasPrefix(query, "ROLLBACK TO SAVEPOINT "):
		name := strings.TrimPrefix(query, "ROLLBACK TO SAVEPOINT ")
		for _, savepoint := range slices.Backward(e.savepoints) {
			if savepoint.name == name {
				if !e.cfg.ignoreSavepointRollback {
					e.rows = copyRows(savepoint.rows)
				}
				return nil
			}
		}
		return fmt.Errorf("unknown savepoint %q", name)
	case strings.HasPrefix(query, "RELEASE SAVEPOINT "):
		name := strings.TrimPrefix(query, "RELEASE SAVEPOINT ")
		for index, savepoint := range slices.Backward(e.savepoints) {
			if savepoint.name == name {
				e.savepoints = e.savepoints[:index]
				return nil
			}
		}
		return fmt.Errorf("unknown savepoint %q", name)
	default:
		return fmt.Errorf("fake driver cannot execute %q", query)
	}
}

func (e *fakeEngine) query(ctx context.Context, conn *fakeConn, query string) (driver.Rows, error) {
	if strings.HasPrefix(query, "WITH RECURSIVE") {
		<-ctx.Done()
		return nil, ctx.Err()
	}
	e.mu.Lock()
	defer e.mu.Unlock()
	if conn.activeTx && e.aborted {
		return nil, errors.New("transaction aborted")
	}
	if query == "SELECT transaction_open" {
		return &fakeRows{columns: []string{"open"}, values: [][]driver.Value{{!e.lost}}}, nil
	}
	rows := e.committed
	if conn.activeTx {
		rows = e.rows
	}
	if strings.HasPrefix(query, "SELECT COUNT(*) FROM conformance_items") {
		return &fakeRows{columns: []string{"count"}, values: [][]driver.Value{{int64(len(rows))}}}, nil
	}
	if strings.HasPrefix(query, "SELECT id FROM conformance_items") {
		ids := make([]int, 0, len(rows))
		for id := range rows {
			ids = append(ids, id)
		}
		sort.Ints(ids)
		result := &fakeRows{columns: []string{"id"}}
		for _, id := range ids {
			result.values = append(result.values, []driver.Value{int64(id)})
		}
		return result, nil
	}
	return nil, fmt.Errorf("fake driver cannot query %q", query)
}

func (e *fakeEngine) begin(conn *fakeConn, opts driver.TxOptions) (driver.Tx, error) {
	e.mu.Lock()
	defer e.mu.Unlock()
	e.inTx = true
	conn.activeTx = true
	e.readOnly = opts.ReadOnly
	e.aborted = false
	e.lost = false
	e.base = copyRows(e.committed)
	e.rows = copyRows(e.committed)
	e.savepoints = nil
	return &fakeTx{engine: e, conn: conn}, nil
}

type fakeConnector struct{ engine *fakeEngine }

func (c fakeConnector) Connect(context.Context) (driver.Conn, error) {
	return &fakeConn{engine: c.engine}, nil
}

func (c fakeConnector) Driver() driver.Driver { return fakeDriver{} }

type fakeDriver struct{}

func (fakeDriver) Open(string) (driver.Conn, error) {
	return nil, errors.New("fake driver must be opened with OpenDB")
}

type fakeConn struct {
	engine   *fakeEngine
	activeTx bool
}

func (c *fakeConn) Prepare(string) (driver.Stmt, error) { return nil, errors.New("not supported") }
func (c *fakeConn) Close() error                        { return nil }
func (c *fakeConn) Begin() (driver.Tx, error)           { return c.engine.begin(c, driver.TxOptions{}) }

func (c *fakeConn) BeginTx(_ context.Context, opts driver.TxOptions) (driver.Tx, error) {
	if opts.ReadOnly && c.engine.cfg.refusesReadOnlyBegin {
		return nil, errors.New("fake refuses to begin read-only transactions")
	}
	return c.engine.begin(c, opts)
}

func (c *fakeConn) ExecContext(ctx context.Context, query string, _ []driver.NamedValue) (driver.Result, error) {
	if strings.Contains(query, "WITH RECURSIVE") {
		<-ctx.Done()
		c.engine.mu.Lock()
		defer c.engine.mu.Unlock()
		c.engine.lost = c.engine.cfg.writeTimeoutEndsTx
		return nil, ctx.Err()
	}
	if err := c.engine.exec(query); err != nil {
		return nil, err
	}
	return driver.RowsAffected(1), nil
}

func (c *fakeConn) QueryContext(ctx context.Context, query string, _ []driver.NamedValue) (driver.Rows, error) {
	if c.engine.cfg.refusesReadOnlyRead && query == "SELECT COUNT(*) FROM conformance_items" {
		return nil, errors.New("fake refuses the read-only query")
	}
	return c.engine.query(ctx, c, query)
}

type fakeTx struct {
	engine *fakeEngine
	conn   *fakeConn
}

func (t *fakeTx) Commit() error {
	e := t.engine
	e.mu.Lock()
	defer e.mu.Unlock()
	if e.lost {
		return errors.New("cannot commit: no transaction")
	}
	if e.aborted {
		e.rows = copyRows(e.base)
		e.inTx = false
		t.conn.activeTx = false
		e.aborted = false
		return errors.New("commit refused: transaction aborted")
	}
	e.committed = copyRows(e.rows)
	e.inTx = false
	t.conn.activeTx = false
	e.savepoints = nil
	return nil
}

func (t *fakeTx) Rollback() error {
	e := t.engine
	e.mu.Lock()
	defer e.mu.Unlock()
	if e.cfg.rollbackNoop {
		e.committed = copyRows(e.rows)
	} else {
		e.rows = copyRows(e.base)
	}
	e.inTx = false
	t.conn.activeTx = false
	e.aborted = false
	e.savepoints = nil
	return nil
}

type fakeRows struct {
	columns []string
	values  [][]driver.Value
	index   int
}

func (r *fakeRows) Columns() []string { return r.columns }
func (r *fakeRows) Close() error      { return nil }

func (r *fakeRows) Next(dest []driver.Value) error {
	if r.index >= len(r.values) {
		return io.EOF
	}
	copy(dest, r.values[r.index])
	r.index++
	return nil
}
