package main

import (
	"bytes"
	"log/slog"
	"strings"
	"testing"
	"time"
)

// The slow-tick line sums each phase over the tables of a tick, names the
// Apply phases apart from the loop's own, and drops a sub-millisecond phase
// that has no events. Without the summing, a tick with eight tables would log
// eight "apply_write_files_ms" fields, and the reader would have to add them.
func TestTickTimerSumsAppliedPhasesAcrossTables(t *testing.T) {
	defer func(prev time.Duration) { slowTick = prev }(slowTick)
	slowTick = 0

	tt := newTickTimer()
	tt.applied(map[string]time.Duration{
		"write_files": 30 * time.Millisecond,
		"save_state":  5 * time.Millisecond,
		"stage":       200 * time.Microsecond,
	})
	tt.applied(map[string]time.Duration{
		"write_files": 10 * time.Millisecond,
		"markdead":    2 * time.Millisecond,
	})
	tt.add("tiny", 900*time.Microsecond, 0)
	tt.add("nothing", 0, 0)

	var buf bytes.Buffer
	tt.report(slog.New(slog.NewTextHandler(&buf, nil)))
	out := buf.String()
	for _, want := range []string{"apply_write_files_ms=40", "apply_save_state_ms=5", "apply_markdead_ms=2"} {
		if !strings.Contains(out, want) {
			t.Errorf("slow-tick line lacks %q:\n%s", want, out)
		}
	}
	if n := strings.Count(out, "apply_write_files_ms="); n != 1 {
		t.Errorf("apply_write_files_ms appears %d times, want once:\n%s", n, out)
	}
	for _, not := range []string{"apply_stage_ms", "tiny_ms", "nothing_ms"} {
		if strings.Contains(out, not) {
			t.Errorf("sub-millisecond or empty phase %s was logged:\n%s", not, out)
		}
	}
	// Worst first: write_files (40) before save_state (5).
	if strings.Index(out, "apply_write_files_ms") > strings.Index(out, "apply_save_state_ms") {
		t.Errorf("phases are not worst first:\n%s", out)
	}
}

// A phase that counted events logs the count beside its time.
func TestTickTimerLogsEventCounts(t *testing.T) {
	defer func(prev time.Duration) { slowTick = prev }(slowTick)
	slowTick = 0

	tt := newTickTimer()
	tt.add("fsync", 3*time.Millisecond, 4)
	tt.add("fsync", 2*time.Millisecond, 1)
	var buf bytes.Buffer
	tt.report(slog.New(slog.NewTextHandler(&buf, nil)))
	out := buf.String()
	if !strings.Contains(out, "fsync_ms=5") || !strings.Contains(out, "fsync_n=5") {
		t.Errorf("fsync time and count not summed:\n%s", out)
	}
}

// A tick under the threshold says nothing, whatever it recorded.
func TestTickTimerSilentUnderThreshold(t *testing.T) {
	defer func(prev time.Duration) { slowTick = prev }(slowTick)
	slowTick = time.Hour

	tt := newTickTimer()
	tt.applied(map[string]time.Duration{"write_files": time.Second})
	var buf bytes.Buffer
	tt.report(slog.New(slog.NewTextHandler(&buf, nil)))
	if buf.Len() != 0 {
		t.Errorf("a tick under the threshold logged: %s", buf.String())
	}
}
