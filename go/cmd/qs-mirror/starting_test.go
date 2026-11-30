package main

// The reports a sidecar makes while it starts, and the marks it leaves (docs/40,
// "Starting"): what the reporter sends for each table in each state, and which
// tables a starting sidecar may mark as starting at all.

import (
	"log/slog"
	"os"
	"path/filepath"
	"testing"

	"github.com/howlerops/pg_quicksilver/go/internal/mirror"
)

func startingTestLink(tables ...string) *extLink {
	log := slog.New(slog.NewTextHandler(os.Stderr, &slog.HandlerOptions{Level: slog.LevelError}))
	return newExtLink(log, options{tables: tables})
}

// A table that this process has not vouched for is left to the mark blankOn wrote:
// the reporter sends nothing for it ("") so the starting window is not refreshed
// by heartbeats. A halted table is 0/0 whatever the mark.
func TestStartingTableIsLeftToItsMark(t *testing.T) {
	e := startingTestLink("public.a", "public.b")
	e.blocked["public.b"] = true
	got := e.lsns()
	if got["public.a"] != "" {
		t.Errorf("a table not vouched for and not halted: %q, want \"\" (its starting mark stands)", got["public.a"])
	}
	if got["public.b"] != "0/0" {
		t.Errorf("a halted table: %q, want 0/0", got["public.b"])
	}
}

// A real LSN this process sent before an attempt began must not stand once the
// attempt has not vouched for the table: it is cleared to 0/0, and the mark is
// not put back in its place by the reporter.
func TestStaleLSNOfAnEarlierAttemptIsCleared(t *testing.T) {
	e := startingTestLink("public.a")
	e.live["public.a"] = true
	if got := e.lsns()["public.a"]; got != "0/0" {
		t.Errorf("a table whose real LSN stands from an earlier attempt: %q, want 0/0", got)
	}
}

// A table the lake published past what this node has replayed is pending (reportFor says
// it is not readable yet), and pending is a state of its own: not an LSN, and not 0/0,
// which says halted or not published. The reporter turns pending into report_starting.
func TestPendingIsNeitherAnLSNNorZero(t *testing.T) {
	if _, ok := reportFor(200, 0, 100, true); ok {
		t.Fatal("a publication past replay is reported as readable")
	}
	if pendingReport == "" || pendingReport == "0/0" {
		t.Errorf("pendingReport %q collides with the starting mark or with 0/0", pendingReport)
	}
}

// Which configured tables a starting sidecar may mark: not the halted ones, whether the
// halt is recorded in their manifest or not yet known to the pump. A manifest that cannot
// be read, and a table with no manifest, are not halted.
func TestStartingTablesLeaveOutHaltedOnes(t *testing.T) {
	root := t.TempDir()
	writeState := func(name, body string) {
		dir := filepath.Join(root, name)
		if err := os.MkdirAll(dir, 0o755); err != nil {
			t.Fatal(err)
		}
		if err := os.WriteFile(filepath.Join(dir, "state.json"), []byte(body), 0o644); err != nil {
			t.Fatal(err)
		}
	}
	writeState("public.halted", `{"halted": "NaN in column amount"}`)
	writeState("public.fine", `{"applied_lsn": "0/10"}`)
	writeState("public.broken", `{not json`)
	// public.absent has no manifest at all
	configured := []string{"public.halted", "public.fine", "public.broken", "public.absent", "unqualified"}
	got := startingTables(root, configured)
	want := []string{"public.fine", "public.broken", "public.absent"}
	if len(got) != len(want) {
		t.Fatalf("startingTables = %v, want %v", got, want)
	}
	for i := range want {
		if got[i] != want[i] {
			t.Fatalf("startingTables = %v, want %v", got, want)
		}
	}
	if startingTables(root, nil) == nil {
		t.Error("no configured tables: nil, want an empty list (blankOn passes it to the statement)")
	}
	if mirror.HaltedOnDisk(root, "public", "halted") == "" {
		t.Error("the fixture is not halted on disk")
	}
}
