package health

import (
	"testing"
	"time"
)

// t0 is an arbitrary origin; every test uses offsets from it so the lag is exact.
var t0 = time.Date(2026, 11, 29, 12, 0, 0, 0, time.UTC)

func at(d time.Duration) time.Time { return t0.Add(d) }

// lag is the lag at now, for a Health that has been fed the given observations.
func lagOf(h *Health, now time.Time) (float64, bool) {
	h.mu.Lock()
	defer h.mu.Unlock()
	return h.lagLocked(now)
}

// A source that is written to continuously, and a mirror that applies each
// observed commit 1 second after it: the lag is that second, not the time since
// the last empty poll (the old measure, which grew for as long as the stream ran).
func TestLagUnderContinuousWritesIsTheApplyDelay(t *testing.T) {
	h := New(30 * time.Second)
	const step = 10 * time.Millisecond
	for i := 0; i < 60*100; i++ { // a minute, one head observation per 10 ms
		now := at(time.Duration(i) * step)
		head := uint64(1_000_000 + i*100) // the source moves every tick
		processed := head - 100*100       // what was written a second ago is processed
		if i < 100 {
			processed = 0
		}
		h.RecordProgress(processed, head, now)
	}
	now := at(60 * 100 * step)
	got, undated := lagOf(h, now)
	if undated {
		t.Fatal("a mirror that has processed what was written a second ago is undated")
	}
	if got < 0.9 || got > 1.2 {
		t.Fatalf("lag = %.3fs under a steady one-second apply delay, want about 1s", got)
	}
}

// A mirror that stops processing while the source keeps writing: the lag grows
// with time, from the last position it reached.
func TestLagGrowsWhileTheMirrorIsStuck(t *testing.T) {
	h := New(30 * time.Second)
	h.RecordProgress(1000, 1000, at(0)) // caught up at t=0
	for i := 1; i <= 50; i++ {          // source moves on, mirror does not
		h.RecordProgress(1000, uint64(1000+i*10), at(time.Duration(i)*time.Second))
	}
	got, undated := lagOf(h, at(50*time.Second))
	if undated || got < 49.9 || got > 50.1 {
		t.Fatalf("stuck mirror: lag = %.3fs undated=%v, want 50s", got, undated)
	}
}

// A quiet source the mirror has fully processed is not behind, however long it
// has been quiet. Its lag is the time since it was last looked at (one sampling
// interval, here 1s), so a pump that stops looking shows up as lag.
func TestQuietCaughtUpMirrorHasNoLag(t *testing.T) {
	h := New(30 * time.Second)
	for i := 0; i < 600; i++ {
		h.RecordProgress(5000, 5000, at(time.Duration(i)*time.Second))
	}
	if got, undated := lagOf(h, at(600*time.Second)); got != 1 || undated {
		t.Fatalf("a caught-up mirror of a quiet source: lag %.3fs undated=%v, want the 1s sampling interval", got, undated)
	}
	if got, _ := lagOf(h, at(650*time.Second)); got != 51 {
		t.Fatalf("a pump that stopped looking at 599s reads %.3fs at 650s, want 51s", got)
	}
}

// A quiet source that the mirror has NOT processed (its position stops short of
// the head): the lag is the time since the head was last at the mirror's position.
func TestQuietButBehindMirrorGrows(t *testing.T) {
	h := New(30 * time.Second)
	h.RecordProgress(4000, 4000, at(0)) // at the head at 0s
	for i := 1; i <= 100; i++ {         // the source moves on in one step, the mirror does not
		h.RecordProgress(4000, 5000, at(time.Duration(i)*time.Second))
	}
	got, undated := lagOf(h, at(100*time.Second))
	if undated || got < 99.9 || got > 100.1 {
		t.Fatalf("lag = %.3fs undated=%v, want 100s", got, undated)
	}
}

// After a restart the mirror is behind the source at a position this process has
// never observed: it cannot be dated, so it is Undated, however recently the
// process started. The reported lag is a lower bound.
func TestPositionBeforeAnyObservationIsUndated(t *testing.T) {
	h := New(30 * time.Second)
	h.RecordProgress(100, 552_000_000, at(0))
	got, undated := lagOf(h, at(2*time.Second))
	if !undated {
		t.Fatal("a mirror behind every observation of this process is dated")
	}
	if got < 1.9 || got > 2.1 {
		t.Fatalf("undated lower bound = %.3fs, want 2s", got)
	}
	s := Snapshot{Bootstrapped: true, LagSeconds: got, Undated: true, LagBytes: 552_000_000}
	if ok, why := h.readyApartFromHalts(s); ok || why == "" {
		t.Fatalf("an undated mirror is ready: %q", why)
	}
}

// Once the mirror reaches a position that this process observed, it is dated
// again, and the earlier undated state does not come back for that position.
func TestReachingAnObservedPositionDatesTheMirror(t *testing.T) {
	h := New(30 * time.Second)
	h.RecordProgress(100, 500, at(0))
	h.RecordProgress(500, 900, at(time.Second))
	got, undated := lagOf(h, at(time.Second))
	if undated {
		t.Fatal("a mirror at an observed position is undated")
	}
	if got != 1 {
		t.Fatalf("lag = %.3fs; the mirror reached head 500, observed at 0s, and is one second past that", got)
	}
}

// The processed position only moves forward: a later observation with a lower
// position (a reconnect that resumes from a lower slot point) does not undo it.
func TestProcessedIsMonotone(t *testing.T) {
	h := New(30 * time.Second)
	h.RecordProgress(800, 800, at(0))
	h.RecordProgress(300, 800, at(time.Second))
	if got, undated := lagOf(h, at(time.Second)); got != 0 || undated {
		t.Fatalf("a lower processed position undid the mirror's: lag %.3fs undated=%v", got, undated)
	}
}

// Observations within the resolution are not kept, and that only ever dates the
// mirror further back: a head that moved inside the window is not claimed at the
// older time.
func TestCloseObservationsAreNotKept(t *testing.T) {
	h := New(30 * time.Second)
	h.RecordProgress(1000, 1000, at(0))
	h.RecordProgress(1000, 2000, at(10*time.Millisecond)) // inside progressGap: dropped
	h.RecordProgress(1500, 2000, at(20*time.Millisecond)) // inside progressGap: dropped
	if got, undated := lagOf(h, at(20*time.Millisecond)); undated || got > 0.021 {
		t.Fatalf("lag %.3fs undated=%v with the mirror at 1500 of 2000", got, undated)
	}
	// After a second the mirror at 1500 is behind the head seen at 0.2s, and
	// the newest dated position it can claim is the one at 0s.
	h.RecordProgress(1500, 2000, at(200*time.Millisecond))
	if got, _ := lagOf(h, at(time.Second)); got < 0.99 || got > 1.01 {
		t.Fatalf("lag = %.3fs, want 1s (dated to the head at 0s)", got)
	}
}

// A ring that has been overrun by a long backlog still answers, and the answer is
// a lower bound that grows: never zero for a mirror behind everything it kept.
func TestRingOverflowKeepsALowerBound(t *testing.T) {
	h := New(30 * time.Second)
	for i := 0; i < progressRingSize+100; i++ {
		h.RecordProgress(1, uint64(10+i), at(time.Duration(i)*progressGap))
	}
	now := at(time.Duration(progressRingSize+100) * progressGap)
	got, undated := lagOf(h, now)
	if !undated || got <= 0 {
		t.Fatalf("overrun mirror: lag %.3fs undated=%v", got, undated)
	}
}

// A source that goes backwards (another server) starts a new history.
func TestHeadGoingBackwardsStartsAgain(t *testing.T) {
	h := New(30 * time.Second)
	h.RecordProgress(9000, 9000, at(0))
	h.RecordProgress(100, 100, at(time.Second))
	if got, undated := lagOf(h, at(time.Second)); got != 0 || undated {
		t.Fatalf("after a source that went backwards: lag %.3fs undated=%v", got, undated)
	}
}

// A head that could not be read leaves the observations alone.
func TestUnknownHeadKeepsTheObservations(t *testing.T) {
	h := New(30 * time.Second)
	h.RecordProgress(10, 10, at(0))
	h.RecordProgress(10, 0, at(time.Second))
	if got, _ := lagOf(h, at(2*time.Second)); got != 2 {
		t.Fatalf("lag = %.3fs with no head since 0s, want 2s", got)
	}
}

// Lag bytes are measured to the processed position, not to the start of the last
// commit: an idle, caught-up mirror has none.
func TestLagBytesIsHeadMinusProcessed(t *testing.T) {
	h := New(30 * time.Second)
	h.RecordApply("0/C73CBF0", "0/C73CC20", 0) // last commit starts 48 bytes before head
	h.RecordProgress(0xC73CC20, 0xC73CC20, at(0))
	if s := h.Snapshot(); s.LagBytes != 0 {
		t.Fatalf("an idle mirror is %d bytes behind; it has processed the head", s.LagBytes)
	}
	h.RecordProgress(0xC73CC20, 0xC73CC20+600, at(time.Second))
	if s := h.Snapshot(); s.LagBytes != 600 {
		t.Fatalf("lag bytes = %d, want 600", s.LagBytes)
	}
}

// The readiness rules that depend on the lag still hold: a lag over the SLO fails,
// and a caught-up mirror is ready.
func TestReadinessOnDatedLag(t *testing.T) {
	h := New(30 * time.Second)
	h.RecordBootstrapped()
	if ok, why := h.readyApartFromHalts(Snapshot{Bootstrapped: true, LagSeconds: 31}); ok {
		t.Fatalf("a lag over the SLO is ready: %s", why)
	}
	if ok, why := h.readyApartFromHalts(Snapshot{Bootstrapped: true, LagSeconds: 0.2}); !ok {
		t.Fatalf("a caught-up mirror is not ready: %s", why)
	}
}
