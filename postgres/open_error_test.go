package postgres

import (
	"context"
	"errors"
	"fmt"
	"net"
	"strings"
	"testing"

	"github.com/jackc/pgx/v5/pgconn"
)

func TestOpenTimeoutKeepsErrorIdentity(t *testing.T) {
	t.Parallel()
	// The kernel accepts the connection and nothing ever answers it.
	listener, err := (&net.ListenConfig{}).Listen(t.Context(), "tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatalf("Listen: %v", err)
	}
	defer func() { _ = listener.Close() }()
	db, err := Open(fmt.Sprintf("postgres://alice:timeout-secret@%s/persistence?sslmode=disable&connect_timeout=1", listener.Addr()))
	if err == nil {
		_ = db.Close()
		t.Fatal("Open succeeded without a server")
	}
	if !errors.Is(err, context.DeadlineExceeded) {
		t.Errorf("Open = %v, want context.DeadlineExceeded", err)
	}
	if strings.Contains(err.Error(), "timeout-secret") {
		t.Errorf("error %q contains the password", err)
	}
}

func TestSanitizedErrorHidesTheOriginal(t *testing.T) {
	t.Parallel()
	server := &pgconn.PgError{Code: "28P01", Message: "password authentication failed"}
	err := sanitizeError(fmt.Errorf("dial with s3cret: %w", server), "s3cret")
	if strings.Contains(err.Error(), "s3cret") {
		t.Errorf("error %q contains the password", err)
	}
	if errors.Unwrap(err) != nil {
		t.Error("Unwrap exposes the original error, whose text can contain the password")
	}
	if code := pgErrorCode(err); code != "28P01" {
		t.Errorf("SQLSTATE = %q, want 28P01", code)
	}
}
