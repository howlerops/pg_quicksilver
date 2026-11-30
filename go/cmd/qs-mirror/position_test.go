package main

import (
	"log/slog"
	"os"
	"testing"

	"github.com/howlerops/pg_quicksilver/go/internal/changestream"
)

// The reporter's position while the pump is mid-tick. Before, position was zero
// whenever the pump was not idle, so a table none of whose changes were recent
// (a static table) had its report left at its last instant of idleness while
// the primary wrote to other tables: 88 MB behind on a table nobody wrote to,
// under a load that kept the pump busy (the live run in validate/real/idle_lag.sh).
func TestPositionIsAppliedWhileTheStreamIsBusy(t *testing.T) {
	e := newExtLink(slog.New(slog.NewTextHandler(os.Stderr, nil)), options{tables: []string{"public.a"}})
	e.attachStream(&changestream.Streaming{}) // a zero stream: IdleLSN is 0

	e.applyThrough(100)
	e.pumpBusy() // the pump is taking more from the stream: nothing it holds is unapplied, nothing it applied is lost
	if got := e.position(); got != 100 {
		t.Fatalf("busy pump: position = %d, want the applied prefix 100", got)
	}
	e.pumpIdle(150)
	if got := e.position(); got != 150 {
		t.Fatalf("idle pump: position = %d, want 150", got)
	}
	e.applyThrough(120) // an older prefix never moves the position back
	if got := e.position(); got != 150 {
		t.Fatalf("position moved back to %d", got)
	}
	e.pumpBusy()
	e.applyThrough(200)
	if got := e.position(); got != 200 {
		t.Fatalf("busy again: position = %d, want 200", got)
	}
}

// Nothing is vouched for before a stream is attached, whatever was applied.
func TestPositionWithoutAStreamIsZero(t *testing.T) {
	e := newExtLink(slog.New(slog.NewTextHandler(os.Stderr, nil)), options{tables: []string{"public.a"}})
	e.applyThrough(100)
	if got := e.position(); got != 0 {
		t.Fatalf("no stream: position = %d, want 0", got)
	}
	var none *extLink
	none.applyThrough(5) // every hook is safe on a nil link
}
