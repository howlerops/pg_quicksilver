package health

import (
	"testing"
	"time"
)

// A process that has not yet observed the source is not ready, whatever it was
// before: the lag of a position nothing has been observed at cannot be measured.
// A restarted sidecar answered 200 from its start in the outage test
// (validate/real/idle_lag.sh).
func TestNotReadyBeforeTheFirstObservation(t *testing.T) {
	h := New(30 * time.Second)
	h.RecordBootstrapped()
	if ok, why := h.Ready(); ok {
		t.Fatalf("ready before any observation of the source: %q", why)
	}
	h.RecordProgress(7, 7, time.Now())
	if ok, why := h.Ready(); !ok {
		t.Fatalf("not ready once caught up with an observation: %q", why)
	}
}
