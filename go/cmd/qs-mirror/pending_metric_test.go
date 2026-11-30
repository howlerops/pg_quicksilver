package main

import (
	"strings"
	"testing"
)

// The pump's queue depth is exported so a memory bound can be checked against
// what the loop actually held, not against the configured cap alone. The gauge
// is the last tick's depth and the peak is the most any tick held; the peak
// must not fall when a later tick is shallower.
func TestPendingGaugeTracksLastTickAndPeak(t *testing.T) {
	var w wakeCounts
	for _, n := range []int{10, 500, 30} {
		w.notePending(n)
	}
	out := w.Metrics()
	for _, want := range []string{
		"quicksilver_pending_changes 30\n",
		"quicksilver_pending_changes_peak 500\n",
	} {
		if !strings.Contains(out, want) {
			t.Errorf("Metrics() lacks %q:\n%s", want, out)
		}
	}
}
