package mirror

// The timeline a mirrored position was decoded on.
//
// An applied LSN says how far a table has come, not whose history it came from
// (changestream/timeline.go). After a promotion the old primary may have sent
// transactions above the new primary's fork that the new primary never made,
// and a position above the fork is then not a position of the history the
// server now has. So every position is stored WITH the timeline it was decoded
// on, and the resume decision (cmd/qs-mirror/resume.go) checks that timeline
// against the server's history.
//
// The timeline belongs to the stream, and the stream belongs to a connection:
// the sidecar reads it once per connection (IDENTIFY_SYSTEM) and sets it here
// before anything applies or snapshots. Only one stream runs in a process at a
// time, and it runs the apply loop's goroutine, so one value is enough.

import (
	"sync/atomic"

	"github.com/howlerops/pg_quicksilver/go/internal/changestream"
)

var decodingTimeline atomic.Uint32

// SetDecodingTimeline sets the timeline the stream now feeding this process is
// on. Zero means unknown, and what is recorded under zero is treated as unknown
// by the resume decision.
func SetDecodingTimeline(tli uint32) { decodingTimeline.Store(tli) }

// DecodingTimeline is the timeline positions are recorded with.
func DecodingTimeline() uint32 { return decodingTimeline.Load() }

// advance moves the table's applied position to lsn. The timeline is recorded
// only when the position MOVES: a position that did not move was decoded on
// whichever timeline it was first applied on, and relabelling it would make a
// restart trust it for a history it may not be in.
func (t *Table) advance(lsn string) {
	if lsn != t.State.AppliedLSN {
		t.State.Timeline = DecodingTimeline()
	}
	t.State.AppliedLSN = lsn
}

// effectiveApplied is effectiveLSN for the timeline as well: the position a
// table has applied through, and the timeline that position was decoded on. The
// two always come from the same source, so they cannot disagree.
func effectiveApplied(qualified, manifestLSN string, manifestTLI uint32, w *Watermark) (string, uint32) {
	if w == nil || manifestLSN == "" {
		return manifestLSN, manifestTLI
	}
	seen, named := w.Tables[qualified]
	if !named || seen != manifestLSN {
		return manifestLSN, manifestTLI
	}
	if changestream.ParseLSN(w.AppliedLSN) > changestream.ParseLSN(manifestLSN) {
		return w.AppliedLSN, w.Timeline
	}
	return manifestLSN, manifestTLI
}
