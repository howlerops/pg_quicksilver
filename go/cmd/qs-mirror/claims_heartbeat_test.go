package main

import (
	"testing"
	"time"
)

// The heartbeat is tied to the grace, not fixed: at the default hour a live sidecar
// refreshes its claim every five minutes, which is twelve writes an hour and not
// the 120 that a fixed thirty seconds made. The janitor's verdict does not change:
// a claim is live for the whole grace, so a sidecar that heartbeats at grace/12
// is never judged gone while it runs.
func TestHeartbeatIntervalFollowsTheGrace(t *testing.T) {
	if got, want := heartbeatInterval(time.Hour), 5*time.Minute; got != want {
		t.Fatalf("heartbeat for the default grace = %v, want %v", got, want)
	}
	if got := heartbeatInterval(24 * time.Hour); got != 2*time.Hour {
		t.Fatalf("heartbeat for a day's grace = %v, want 2h", got)
	}
}

// Many heartbeats must fit inside one grace, with margin: a sidecar that misses
// several in a row (a slow primary, a restart) must still be live when the grace
// is checked. Twelve per grace is eleven missed ones of margin.
func TestHeartbeatLeavesMarginInsideTheGrace(t *testing.T) {
	for _, g := range []time.Duration{time.Minute, 10 * time.Minute, time.Hour, 6 * time.Hour} {
		hb := heartbeatInterval(g)
		if hb*10 > g {
			t.Errorf("grace %v: heartbeat %v leaves less than 10 heartbeats of margin", g, hb)
		}
	}
}

// A very short grace must not heartbeat faster than the floor.
func TestHeartbeatFloor(t *testing.T) {
	if got := heartbeatInterval(time.Second); got != 5*time.Second {
		t.Fatalf("heartbeat for a 1s grace = %v, want the 5s floor", got)
	}
}
