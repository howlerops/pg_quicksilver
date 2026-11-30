package mirror

// An UPDATE that changes the primary key arrives as the OLD key plus the NEW
// tuple (pgoutput under REPLICA IDENTITY DEFAULT). apply used to read only the
// new tuple, so the row under the old key stayed live beside the new one: the
// mirror held one row too many and nothing reported it. See moveKey.

import (
	"fmt"
	"testing"

	"github.com/howlerops/pg_quicksilver/go/internal/changestream"
)

// keyLiveRows is the mirror's live rows by id, in the form the tests compare.
func keyLiveRows(t *testing.T, tbl *Table) map[string]map[string]any {
	t.Helper()
	out := map[string]map[string]any{}
	if err := tbl.ForEachLive(func(r map[string]any) error {
		id := Render(r["id"])
		if _, dup := out[id]; dup {
			t.Errorf("key %s is live twice", id)
		}
		out[id] = r
		return nil
	}); err != nil {
		t.Fatal(err)
	}
	return out
}

// updKey is an UPDATE whose old key is oldID and whose new tuple is row. A
// column absent from row is one pgoutput did not resend (an unchanged TOAST
// value), so it means "carry it forward".
func updKey(oldID string, row map[string]any) changestream.Change {
	return changestream.Change{
		Op: changestream.OpUpdate, Schema: "public", Table: "r",
		Row: row, Key: map[string]any{"id": oldID},
	}
}

// applyOne lands ops as one transaction committed at LSN 0/n. Commit LSNs must
// rise: a transaction below the table's applied LSN is skipped as already applied.
func applyOne(t *testing.T, tbl *Table, n int, ops ...changestream.Change) {
	t.Helper()
	lsn := fmt.Sprintf("0/%X", n)
	if _, err := tbl.Apply([]changestream.Transaction{{
		CommitLSN: lsn, NextLSN: lsn, Changes: ops,
	}}); err != nil {
		t.Fatal(err)
	}
}

func TestKeyChangingUpdateMovesTheRow(t *testing.T) {
	tbl := racyTable(t)
	applyOne(t, tbl, 1, insR("1", "a", "1"))
	applyOne(t, tbl, 2, updKey("1", map[string]any{"id": "2", "v": "a", "n": "1"}))
	checkInvariants(t, tbl, "after the move")

	got := keyLiveRows(t, tbl)
	if _, ok := got["1"]; ok {
		t.Fatalf("the row under the old key 1 is still live: %v", got["1"])
	}
	if r := got["2"]; r == nil || Render(r["v"]) != "a" || Render(r["n"]) != "1" {
		t.Fatalf("row 2 = %v, want v=a n=1", r)
	}
}

func TestKeyChangingUpdateCarriesAbsentColumnsFromOldKey(t *testing.T) {
	// The unchanged column v is not resent. It has to come from the row under
	// the OLD key, in files that predate this batch, and land under the new one.
	for _, tc := range []struct {
		name string
		prep []changestream.Change // earlier, in their own batch
	}{
		{name: "row in a base-or-delta file", prep: []changestream.Change{insR("1", "kept", "1")}},
		{name: "row patched since its insert", prep: []changestream.Change{
			insR("1", "kept", "1"),
			updKey("1", map[string]any{"id": "1", "n": "5"}),
		}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			tbl := racyTable(t)
			for i, c := range tc.prep {
				applyOne(t, tbl, i+1, c)
			}
			applyOne(t, tbl, len(tc.prep)+1, updKey("1", map[string]any{"id": "2", "n": "7"}))
			checkInvariants(t, tbl, "after the move")

			got := keyLiveRows(t, tbl)
			if _, ok := got["1"]; ok {
				t.Fatalf("old key 1 still live: %v", got["1"])
			}
			r := got["2"]
			if r == nil {
				t.Fatalf("row 2 missing; live = %v", got)
			}
			if Render(r["v"]) != "kept" || Render(r["n"]) != "7" {
				t.Fatalf("row 2 = %v, want v=kept n=7", r)
			}
		})
	}
}

func TestKeyChangeInsideOneBatch(t *testing.T) {
	// Every ordering the apply loop can see for one key moved inside one
	// transaction. want maps each id that must be live to its v.
	for _, tc := range []struct {
		name string
		ops  []changestream.Change
		want map[string]string
	}{
		{
			name: "insert then move",
			ops: []changestream.Change{
				insR("1", "a", "1"),
				updKey("1", map[string]any{"id": "2", "v": "a", "n": "1"}),
			},
			want: map[string]string{"2": "a"},
		},
		{
			name: "insert, move, move back",
			ops: []changestream.Change{
				insR("1", "a", "1"),
				updKey("1", map[string]any{"id": "2", "v": "a", "n": "1"}),
				updKey("2", map[string]any{"id": "1", "v": "b", "n": "2"}),
			},
			want: map[string]string{"1": "b"},
		},
		{
			name: "move, then the old key is re-inserted",
			ops: []changestream.Change{
				updKey("1", map[string]any{"id": "2", "v": "a", "n": "1"}),
				insR("1", "re", "9"),
			},
			want: map[string]string{"1": "re", "2": "a"},
		},
		{
			name: "delete the target, then move into it",
			ops: []changestream.Change{
				insR("2", "gone", "0"),
				delR("2"),
				updKey("1", map[string]any{"id": "2", "v": "a", "n": "1"}),
			},
			want: map[string]string{"2": "a"},
		},
		{
			name: "two moves of two keys cross",
			ops: []changestream.Change{
				insR("1", "x", "1"), insR("2", "y", "2"),
				updKey("1", map[string]any{"id": "3", "v": "x", "n": "1"}),
				updKey("2", map[string]any{"id": "1", "v": "y", "n": "2"}),
			},
			want: map[string]string{"1": "y", "3": "x"},
		},
	} {
		t.Run(tc.name, func(t *testing.T) {
			tbl := racyTable(t)
			applyOne(t, tbl, 1, tc.ops...)
			checkInvariants(t, tbl, "after one batch")
			got := keyLiveRows(t, tbl)
			if len(got) != len(tc.want) {
				t.Fatalf("live rows = %v, want exactly %v", got, tc.want)
			}
			for id, v := range tc.want {
				r := got[id]
				if r == nil || Render(r["v"]) != v {
					t.Errorf("row %s = %v, want v=%s", id, r, v)
				}
			}
		})
	}
}
