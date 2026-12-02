package main

import (
	"log/slog"
	"os"
	"reflect"
	"strings"
	"testing"

	"github.com/howlerops/pg_quicksilver/go/internal/changestream"
	"github.com/howlerops/pg_quicksilver/go/internal/mirror"
)

// The server's history for timeline 3, which forked from 2 at 0/3000 and 2
// from 1 at 0/1000: timeline 1 ended at 0/1000, timeline 2 at 0/3000.
func threeTimelines() []changestream.TimelineFork {
	return []changestream.TimelineFork{
		{TLI: 1, End: changestream.ParseLSN("0/1000")},
		{TLI: 2, End: changestream.ParseLSN("0/3000")},
	}
}

func TestTimelineVerdict(t *testing.T) {
	for _, c := range []struct {
		name     string
		applied  string
		recorded uint32
		cur      uint32
		forks    []changestream.TimelineFork
		ok       bool
		why      string // a fragment the reason must carry, when not ok
	}{
		// Same timeline: nothing forked since the position was decoded.
		{"same timeline, far ahead", "0/9000", 3, 3, threeTimelines(), true, ""},
		{"same timeline, first timeline", "0/10", 1, 1, nil, true, ""},

		// Decoded on an ancestor, applied below, equal to, and above its fork.
		// Timeline 1 ended at 0/1000.
		{"ancestor, below its fork", "0/500", 1, 3, threeTimelines(), true, ""},
		{"ancestor, equal to its fork", "0/1000", 1, 3, threeTimelines(), true, ""},
		{"ancestor, above its fork", "0/1001", 1, 3, threeTimelines(), false, "0/1000"},
		// Timeline 2 ended at 0/3000: a position above it is from the abandoned history.
		{"second ancestor, below its fork", "0/2000", 2, 3, threeTimelines(), true, ""},
		{"second ancestor, above its fork", "0/3500", 2, 3, threeTimelines(), false, "0/3000"},

		// The recorded timeline is not an ancestor of the server's: its history
		// cannot be shown to be this one's.
		{"timeline not in history", "0/500", 7, 3, threeTimelines(), false, "timeline 7"},
		{"timeline 1 after a rebuild on a different lineage", "0/500", 1, 2,
			[]changestream.TimelineFork{{TLI: 2, End: changestream.ParseLSN("0/3000")}}, false, "timeline 1"},

		// A recorded timeline AFTER the server's: the server went back in time.
		{"recorded ahead of server", "0/500", 4, 3, threeTimelines(), false, "ahead"},

		// No timeline recorded (state written by an older sidecar). On the first
		// timeline nothing can have forked, so it is safe. Past it, the decoding
		// timeline is unknown, so the position must lie before EVERY fork: that is
		// the only bound that holds whichever ancestor it came from.
		{"unknown, server on first timeline", "0/9000", 0, 1, nil, true, ""},
		{"unknown, below every fork", "0/500", 0, 3, threeTimelines(), true, ""},
		{"unknown, at the earliest fork", "0/1000", 0, 3, threeTimelines(), true, ""},
		{"unknown, past the earliest fork", "0/1001", 0, 3, threeTimelines(), false, "no timeline was recorded"},
		{"unknown, past every fork", "0/9000", 0, 3, threeTimelines(), false, "no timeline was recorded"},
		{"unknown, server past timeline 1 with no history", "0/500", 0, 2, nil, false, "no timeline was recorded"},
	} {
		t.Run(c.name, func(t *testing.T) {
			reason, ok := timelineVerdict(changestream.ParseLSN(c.applied), c.recorded, c.cur, c.forks)
			if ok != c.ok {
				t.Fatalf("ok = %v (reason %q), want %v", ok, reason, c.ok)
			}
			if !ok && reason == "" {
				t.Errorf("a re-snapshot without a reason")
			}
			if !ok && c.why != "" && !strings.Contains(reason, c.why) {
				t.Errorf("reason %q does not carry %q", reason, c.why)
			}
		})
	}
}

// The plan is per table, and the keys it names are the ones planResume would
// not already name. A table with no LSN is planResume's (never snapshotted).
func TestPlanTimeline(t *testing.T) {
	applied := map[string]string{
		"public.past":   "0/1500", // timeline 1, above its fork: re-snapshot
		"public.before": "0/500",  // timeline 1, below its fork: resume
		"public.now":    "0/4000", // the current timeline: resume
		"public.old":    "0/1500", // unknown timeline on a forked server, past the earliest fork: re-snapshot
		"public.empty":  "",       // planResume's
	}
	recorded := map[string]uint32{
		"public.past": 1, "public.before": 1, "public.now": 3, "public.old": 0, "public.empty": 0,
	}
	got := planTimeline(applied, recorded, 3, threeTimelines())
	want := []string{"public.old", "public.past"}
	if !reflect.DeepEqual(tablesOf(got), want) {
		t.Fatalf("re-snapshot %v, want %v", tablesOf(got), want)
	}
}

// planResume and planTimeline name the same table for different reasons; the
// merge keeps one entry, and it keeps the first reason, which is planResume's.
func TestMergePlansKeepsOneEntryPerTable(t *testing.T) {
	a := []resnapshot{{"public.a", "behind the slot"}, {"public.c", "c by slot"}}
	b := []resnapshot{{"public.a", "forked"}, {"public.b", "b by timeline"}}
	got := mergePlans(a, b)
	want := []resnapshot{
		{"public.a", "behind the slot"}, {"public.b", "b by timeline"}, {"public.c", "c by slot"},
	}
	if !reflect.DeepEqual(got, want) {
		t.Fatalf("merged plan %v, want %v", got, want)
	}
}

// The case the timeline rule exists for. The slot on the promoted standby is
// behind the mirror, so planResume resumes: nothing it knows about says
// otherwise. Only the history does.
func TestPlanResumeAloneResumesAbandonedHistory(t *testing.T) {
	applied := map[string]string{"public.orders": "0/5000"}
	confirmed := changestream.ParseLSN("0/2000") // the synced slot, behind the mirror
	if got := planResume(applied, confirmed); len(got) != 0 {
		t.Fatalf("planResume re-snapshots %v; the case is meant to look healthy to it", tablesOf(got))
	}
	forks := []changestream.TimelineFork{{TLI: 1, End: changestream.ParseLSN("0/3000")}}
	got := planTimeline(applied, map[string]uint32{"public.orders": 1}, 2, forks)
	if want := []string{"public.orders"}; !reflect.DeepEqual(tablesOf(got), want) {
		t.Fatalf("planTimeline re-snapshots %v, want %v", tablesOf(got), want)
	}
}

// A table waiting for its re-snapshot is never vouched for, and its report is
// 0/0 while it waits, even though the table is not halted. Vouching for it
// would let the node's reports (and so the router) read a table that still holds
// the abandoned history.
func TestTableAwaitingItsSnapshotIsNotVouched(t *testing.T) {
	e := newExtLink(slog.New(slog.NewTextHandler(os.Stderr, nil)),
		options{tables: []string{"public.a", "public.b"}})
	tables := map[string]*mirror.Table{"public.a": {}, "public.b": {}}

	e.awaitRebuild("public.a", true)
	e.vouch(tables)
	e.mu.Lock()
	a, b := e.vouched["public.a"], e.vouched["public.b"]
	e.mu.Unlock()
	if a || !b {
		t.Fatalf("vouched a=%v b=%v; a table waiting for its snapshot must not be vouched, and the other must be", a, b)
	}
	if got := e.lsns(); got["public.a"] != "0/0" {
		t.Fatalf("a table waiting for its snapshot must read 0/0; got %v", got)
	}

	// Once the snapshot is taken the mark is taken off, and the table can be vouched.
	e.awaitRebuild("public.a", false)
	e.vouch(tables)
	e.mu.Lock()
	a = e.vouched["public.a"]
	e.mu.Unlock()
	if !a {
		t.Fatal("after its snapshot the table must be vouchable again")
	}
}
