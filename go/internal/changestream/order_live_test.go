package changestream

// A live check of the one property the sidecar's applied position relies on:
// the stream delivers transactions in commit order, and each one's commit end
// (NextLSN) is at or below the commit of every transaction delivered after it.
//
// It needs a primary it may reconfigure: QS_TEST_PRIMARY_DSN (for example
// "host=/tmp port=8400 user=postgres dbname=app"). Without it the test is
// skipped. It creates its own tables, publication and slot, drops them after,
// and sets logical_decoding_work_mem low for the duration so that a long
// transaction is streamed in progress (protocol version 2, streaming 'on', the
// sidecar's settings) while short transactions commit in between.

import (
	"context"
	"fmt"
	"os"
	"testing"
	"time"

	"github.com/jackc/pgx/v5"
)

func TestDeliveryIsInCommitOrderWithStreamedTransactions(t *testing.T) {
	dsn := os.Getenv("QS_TEST_PRIMARY_DSN")
	if dsn == "" {
		t.Skip("QS_TEST_PRIMARY_DSN not set: needs a primary the test may reconfigure")
	}
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Minute)
	defer cancel()
	admin, err := pgx.Connect(ctx, dsn)
	if err != nil {
		t.Fatalf("connect: %v", err)
	}
	defer admin.Close(ctx)

	const suffix = "qs_order_t"
	busy, static := "public."+suffix+"_busy", "public."+suffix+"_static"
	slot := suffix + "_slot"
	pub := suffix + "_pub"
	exec := func(sql string) {
		t.Helper()
		if _, err := admin.Exec(ctx, sql); err != nil {
			t.Fatalf("%s: %v", sql, err)
		}
	}
	exec(fmt.Sprintf("DROP PUBLICATION IF EXISTS %s", pub))
	exec(fmt.Sprintf("SELECT pg_drop_replication_slot(slot_name) FROM pg_replication_slots WHERE slot_name = '%s'", slot))
	exec(fmt.Sprintf("DROP TABLE IF EXISTS %s, %s", busy, static))
	exec(fmt.Sprintf("CREATE TABLE %s (id bigint primary key, v text)", busy))
	exec(fmt.Sprintf("CREATE TABLE %s (id bigint primary key, v text)", static))
	exec(fmt.Sprintf("CREATE PUBLICATION %s FOR TABLE %s, %s", pub, busy, static))
	exec("ALTER SYSTEM SET logical_decoding_work_mem = '64kB'")
	exec("SELECT pg_reload_conf()")
	defer func() {
		exec("ALTER SYSTEM RESET logical_decoding_work_mem")
		exec("SELECT pg_reload_conf()")
		exec(fmt.Sprintf("DROP PUBLICATION IF EXISTS %s", pub))
		exec(fmt.Sprintf("SELECT pg_drop_replication_slot(slot_name) FROM pg_replication_slots WHERE slot_name = '%s'", slot))
		exec(fmt.Sprintf("DROP TABLE IF EXISTS %s, %s", busy, static))
	}()

	st, err := NewStreaming(ctx, dsn, slot, pub, []string{busy, static})
	if err != nil {
		t.Fatalf("NewStreaming: %v", err)
	}
	st.InProgress = true
	if _, _, err := st.CreateSlot(ctx); err != nil {
		t.Fatalf("CreateSlot: %v", err)
	}
	if err := st.Start(ctx, 0); err != nil {
		t.Fatalf("Start: %v", err)
	}
	defer st.Close(ctx)

	// The long transaction: begins first, streams in progress, commits last.
	// The short ones commit in between, some touching the static table.
	writer, err := pgx.Connect(ctx, dsn)
	if err != nil {
		t.Fatalf("writer connect: %v", err)
	}
	defer writer.Close(ctx)
	shorts_conn, err := pgx.Connect(ctx, dsn) // autocommit: each short is its own transaction
	if err != nil {
		t.Fatalf("short connect: %v", err)
	}
	defer shorts_conn.Close(ctx)
	long, err := writer.Begin(ctx)
	if err != nil {
		t.Fatalf("begin: %v", err)
	}
	if _, err := long.Exec(ctx, fmt.Sprintf("INSERT INTO %s SELECT g, repeat('x', 200) FROM generate_series(1, 4000) g", busy)); err != nil {
		t.Fatalf("long insert: %v", err)
	}
	const shorts = 30
	for i := 0; i < shorts; i++ {
		tbl := busy
		if i%3 == 0 {
			tbl = static
		}
		if _, err := shorts_conn.Exec(ctx, fmt.Sprintf("INSERT INTO %s VALUES (%d, 'short')", tbl, 1_000_000+i)); err != nil {
			t.Fatalf("short %d: %v", i, err)
		}
	}
	// the long transaction streams its rows now (more than logical_decoding_work_mem)
	if _, err := long.Exec(ctx, fmt.Sprintf("INSERT INTO %s SELECT g, repeat('y', 200) FROM generate_series(5000, 9000) g", busy)); err != nil {
		t.Fatalf("long insert 2: %v", err)
	}
	time.Sleep(300 * time.Millisecond)
	if err := long.Commit(ctx); err != nil {
		t.Fatalf("long commit: %v", err)
	}

	want := shorts + 1
	var got []Transaction
	deadline := time.Now().Add(2 * time.Minute)
	for len(got) < want && time.Now().Before(deadline) {
		txns, err := st.Transactions(ctx)
		if err != nil {
			t.Fatalf("Transactions: %v", err)
		}
		got = append(got, txns...)
		if len(txns) == 0 {
			time.Sleep(5 * time.Millisecond)
		}
	}
	if len(got) != want {
		t.Fatalf("delivered %d transactions, want %d", len(got), want)
	}

	// The protocol property. Delivery order is commit order, and once the
	// prefix through a transaction's commit end is applied, nothing delivered
	// later commits at or below that end.
	for i := 1; i < len(got); i++ {
		prevEnd := ParseLSN(got[i-1].NextLSN)
		cur := ParseLSN(got[i].CommitLSN)
		if cur < prevEnd {
			t.Fatalf("transaction %d commits at %s, below the commit end %s of the one delivered before it",
				i, got[i].CommitLSN, got[i-1].NextLSN)
		}
		if cur <= ParseLSN(got[i-1].CommitLSN) {
			t.Fatalf("delivery is not in commit order at %d: %s after %s", i, got[i].CommitLSN, got[i-1].CommitLSN)
		}
	}
	// The long transaction is the last one, and it was streamed: the server
	// counted the stream in pg_stat_replication_slots.
	var streamed int64
	if err := admin.QueryRow(ctx, "SELECT coalesce(stream_txns, 0) FROM pg_stat_replication_slots WHERE slot_name = $1", slot).Scan(&streamed); err != nil {
		t.Logf("pg_stat_replication_slots: %v", err)
	} else if streamed < 1 {
		t.Errorf("the long transaction was not streamed in progress (stream_txns=%d); the test did not exercise it", streamed)
	}
	if n := ParseLSN(got[len(got)-1].CommitLSN); n <= ParseLSN(got[0].CommitLSN) {
		t.Fatalf("last delivered commit %s is not after the first %s", got[len(got)-1].CommitLSN, got[0].CommitLSN)
	}
}
