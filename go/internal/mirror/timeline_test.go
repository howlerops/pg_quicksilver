package mirror

import "testing"

// A position is its LSN AND the timeline that LSN was decoded on, and the two
// are taken from the same source: the manifest, or the watermark when it speaks
// for the table.
func TestEffectiveAppliedTakesTheWatermarksTimeline(t *testing.T) {
	w := &Watermark{AppliedLSN: "0/5000", Timeline: 2, Tables: map[string]string{
		"public.a": "0/1000", // manifest untouched since the watermark saw it
		"public.b": "0/9000", // manifest already past the watermark
	}}
	for _, c := range []struct {
		name     string
		q, lsn   string
		tli      uint32
		wantLSN  string
		wantTLI  uint32
		wantNote string
	}{
		{"watermark speaks and is later", "public.a", "0/1000", 1, "0/5000", 2, "W and its timeline"},
		{"manifest is later than the watermark", "public.b", "0/9000", 1, "0/9000", 1, "manifest's own"},
		{"table not named", "public.c", "0/1000", 1, "0/1000", 1, "manifest's own"},
		{"manifest moved on since the watermark", "public.a", "0/2000", 1, "0/2000", 1, "manifest's own"},
		{"manifest from before timelines were recorded", "public.a", "0/1000", 0, "0/5000", 2, "W and its timeline"},
	} {
		t.Run(c.name, func(t *testing.T) {
			lsn, tli := effectiveApplied(c.q, c.lsn, c.tli, w)
			if lsn != c.wantLSN || tli != c.wantTLI {
				t.Errorf("(%s, %d), want (%s, %d) (%s)", lsn, tli, c.wantLSN, c.wantTLI, c.wantNote)
			}
		})
	}
	// Without a watermark the manifest stands as it is.
	if lsn, tli := effectiveApplied("public.a", "0/1000", 1, nil); lsn != "0/1000" || tli != 1 {
		t.Errorf("no watermark: (%s, %d)", lsn, tli)
	}
}

// The timeline is recorded when the applied position moves, and only then: an
// Apply that changed nothing must not claim the old position for the new
// timeline, because a restart would then trust it.
func TestAdvanceRecordsTheDecodingTimeline(t *testing.T) {
	defer SetDecodingTimeline(0)
	tb := &Table{}
	tb.State.AppliedLSN, tb.State.Timeline = "0/5", 1

	SetDecodingTimeline(2)
	tb.advance("0/5")
	if tb.State.Timeline != 1 {
		t.Errorf("unmoved position re-labelled: timeline %d, want 1", tb.State.Timeline)
	}
	tb.advance("0/10")
	if tb.State.AppliedLSN != "0/10" || tb.State.Timeline != 2 {
		t.Errorf("moved position: (%s, %d), want (0/10, 2)", tb.State.AppliedLSN, tb.State.Timeline)
	}
}
