package ddl

import (
	"context"
	"os"
	"testing"

	"github.com/jackc/pgx/v5"
)

// A sidecar that starts against a primary that already carries this capture rewrites
// nothing on the primary (Setup). Run against a live primary (QS_DDL_TEST_DSN, e.g.
// "host=/tmp port=5580 dbname=app user=postgres"); skipped otherwise. The check is the
// transaction that last wrote the function's and the event trigger's catalog rows: a
// rewrite changes it, and unrelated WAL does not.
func TestSetupRewritesNothingWhenInstalled(t *testing.T) {
	dsn := os.Getenv("QS_DDL_TEST_DSN")
	if dsn == "" {
		t.Skip("QS_DDL_TEST_DSN is not set")
	}
	ctx := context.Background()
	conn, err := pgx.Connect(ctx, dsn)
	if err != nil {
		t.Fatal(err)
	}
	defer conn.Close(ctx)

	if err := Setup(ctx, conn); err != nil {
		t.Fatalf("first Setup: %v", err)
	}
	const stamp = `SELECT (SELECT p.xmin::text FROM pg_proc p WHERE p.oid = 'quicksilver.on_ddl()'::regprocedure)
		|| ' ' || (SELECT e.xmin::text FROM pg_event_trigger e WHERE e.evtname = 'quicksilver_ddl')`
	var before, after string
	if err := conn.QueryRow(ctx, stamp).Scan(&before); err != nil {
		t.Fatal(err)
	}
	if err := Setup(ctx, conn); err != nil {
		t.Fatalf("second Setup: %v", err)
	}
	if err := conn.QueryRow(ctx, stamp).Scan(&after); err != nil {
		t.Fatal(err)
	}
	if before != after {
		t.Errorf("Setup against an installed capture rewrote the capture: xmin %s -> %s", before, after)
	}
}
