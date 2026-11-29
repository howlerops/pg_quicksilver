package health

// How far behind the source the mirror is, in time, measured against what this
// process has actually observed of the source. See RecordProgress.
//
// The old measure was time since the last EMPTY poll (RecordCaughtUp): a mirror
// that never had an empty poll under a steady stream of commits read as stale
// for as long as the stream ran, however little it was behind. A mirror that
// had just restarted read as current from process start, however far behind it
// was. Neither is a lag of anything.

import (
	"fmt"
	"time"
)

// progressRingSize bounds the head observations kept: at most one per
// progressGap, so this is about 27 minutes of observations. A mirror behind for
// longer than that is past the ring, and is reported undated (see lagLocked).
const progressRingSize = 1 << 14

// progressGap is the finest time resolution of the observations. Within it a
// new head replaces the newest observation's position and keeps its time: the
// lag that results is then never understated (see RecordProgress).
const progressGap = 100 * time.Millisecond

// headObs is "the source's WAL position was at least lsn at time at". Observed
// in order, both fields are non-decreasing.
type headObs struct {
	lsn uint64
	at  time.Time
}

// headRing is a fixed-size ring of observations, oldest first.
type headRing struct {
	buf   [progressRingSize]headObs
	start int // index of the oldest
	n     int
}

func (r *headRing) at(i int) headObs { // i in [0, n): oldest first
	return r.buf[(r.start+i)%progressRingSize]
}

func (r *headRing) newest() *headObs { return &r.buf[(r.start+r.n-1)%progressRingSize] }

func (r *headRing) push(o headObs) {
	if r.n == progressRingSize {
		r.start = (r.start + 1) % progressRingSize
		r.n--
	}
	r.buf[(r.start+r.n)%progressRingSize] = o
	r.n++
}

// RecordProgress says how far the mirror has got and where the source is.
//
// processed is a WAL position below which every commit of the source that
// changes a mirrored table is applied (the sidecar's position: the end of the
// last applied transaction, or the stream's idle position while the pump holds
// nothing unapplied; qs-mirror's extLink.position). It only moves forward: a
// reconnect resumes from what the mirror holds, and that does not go back.
//
// head is the source's current WAL insert position, sampled at now. An idle
// source keeps moving its head (vacuum, checkpoints, other tables), and the
// mirror is not behind for that: it is caught up when processed reaches the
// head sampled at an instant, and the lag is how long ago the newest instant at
// which processed had reached the head was. Concretely, the lag is now minus
// the time of the newest observation whose head is at or below processed. A
// steady stream of commits keeps that a fraction of a second behind; a stuck
// stream, or one that is behind by more than the freshness SLO, grows it.
//
// A processed position below every observation this process has kept cannot be
// dated: the mirror was behind before this process first looked at the source.
// That is reported as Undated (readiness refuses it) rather than as zero.
func (h *Health) RecordProgress(processed, head uint64, now time.Time) {
	h.mu.Lock()
	defer h.mu.Unlock()
	h.progressSeen = true
	if processed > h.processed {
		h.processed = processed
	}
	if head == 0 {
		return // the source's position is unknown this time: keep the last
	}
	if h.heads.n > 0 {
		last := h.heads.newest()
		switch {
		case head < last.lsn:
			// The source went backwards: another server, or a restore. Nothing
			// observed before is about it.
			h.heads.start, h.heads.n = 0, 0
			h.heads.push(headObs{head, now})
		case head == last.lsn:
			// Unchanged since the newest observation, so it was that position at
			// now too: keep the observation current.
			last.at = now
		case now.Sub(last.at) < progressGap:
			// Moved, but within the resolution: not kept. Dropping an observation
			// only ever dates the mirror further back (the lag is measured to an
			// older one), so it is conservative. Raising the newest one's position
			// instead would make a mirror that had reached the old position look
			// behind everything it had been dated against.
		default:
			h.heads.push(headObs{head, now})
		}
	} else {
		h.heads.push(headObs{head, now})
	}
	h.headLSN = lsnString(head)
	if head > h.processed {
		h.lagBytes = head - h.processed
	} else {
		h.lagBytes = 0
	}
}

func lsnString(p uint64) string { return fmt.Sprintf("%X/%X", uint32(p>>32), uint32(p)) }

// lagLocked is the lag at now and whether it is dated. Caller holds mu.
func (h *Health) lagLocked(now time.Time) (seconds float64, undated bool) {
	n := h.heads.n
	if n == 0 {
		return 0, false
	}
	// The newest observation whose head is at or below processed: heads are
	// non-decreasing, so a binary search finds it.
	lo, hi := 0, n // first index whose lsn is above processed
	for lo < hi {
		mid := (lo + hi) / 2
		if h.heads.at(mid).lsn <= h.processed {
			lo = mid + 1
		} else {
			hi = mid
		}
	}
	if lo == 0 {
		// Behind everything kept: the oldest observation bounds the lag from
		// below and cannot be exceeded by anything dated.
		return now.Sub(h.heads.at(0).at).Seconds(), true
	}
	return now.Sub(h.heads.at(lo - 1).at).Seconds(), false
}
