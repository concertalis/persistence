package persistence

import (
	"context"
	"database/sql"
	"database/sql/driver"
)

type errorRowKey struct{}

// errorRow returns a *sql.Row whose Scan reports err. database/sql does not
// export a constructor for a row with an error, so a tiny in-process driver
// returns the error stored in the context. The short-lived *sql.DB is closed
// as soon as QueryRowContext has captured the error.
//
//nolint:contextcheck // A synthetic row must report its error even without a usable caller context.
func errorRow(ctx context.Context, err error) *sql.Row {
	if err == nil {
		err = ErrTxClosed
	}
	if ctx == nil {
		ctx = context.Background()
	}
	rowCtx := context.WithValue(context.WithoutCancel(ctx), errorRowKey{}, err)
	db := sql.OpenDB(errorRowConnector{})
	row := db.QueryRowContext(rowCtx, "")
	_ = db.Close()
	return row
}

type errorRowConnector struct{}

func (errorRowConnector) Connect(context.Context) (driver.Conn, error) {
	return errorRowConn{}, nil
}

func (errorRowConnector) Driver() driver.Driver { return errorRowDriver{} }

type errorRowDriver struct{}

func (errorRowDriver) Open(string) (driver.Conn, error) { return errorRowConn{}, nil }

type errorRowConn struct{}

func (errorRowConn) Prepare(string) (driver.Stmt, error) { return nil, ErrTxClosed }
func (errorRowConn) Close() error                        { return nil }
func (errorRowConn) Begin() (driver.Tx, error)           { return nil, ErrTxClosed }

func (errorRowConn) QueryContext(ctx context.Context, _ string, _ []driver.NamedValue) (driver.Rows, error) {
	if err, ok := ctx.Value(errorRowKey{}).(error); ok && err != nil {
		return nil, err
	}
	return nil, ErrTxClosed
}
