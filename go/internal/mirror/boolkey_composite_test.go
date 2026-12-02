package mirror

// A composite primary key with a boolean member. The member is keyed by the
// same canonical spelling as a single boolean key ("t" or "f"), so a row is
// found whichever form its member arrives in, and after a reopen.

import (
	"testing"

	"github.com/howlerops/pg_quicksilver/go/internal/changestream"
)

// TestCompositeKeyWithBooleanMember runs inserts, a key-preserving update, a
// delete and a re-insert on a table keyed by (flag boolean, id bigint).
func TestCompositeKeyWithBooleanMember(t *testing.T) {
	cols := map[string]string{"flag": "boolean", "id": "bigint", "v": "bigint"}
	order := []string{"flag", "id", "v"}
	dir := t.TempDir()
	open := func() *Table {
		t.Helper()
		tbl, err := NewKeyed(dir, "public", "cb", []string{"flag", "id"}, cols, order)
		if err != nil {
			t.Fatal(err)
		}
		return tbl
	}
	tbl := open()
	lsn := 0
	apply := func(ops ...changestream.Change) {
		t.Helper()
		lsn++
		applyOne(t, tbl, lsn, ops...)
		checkInvariants(t, tbl, "after a batch")
	}
	reopen := func() {
		t.Helper()
		tbl.Close()
		tbl = open()
		if _, err := tbl.BuildIndex(); err != nil {
			t.Fatal(err)
		}
	}
	// want is the live rows by "flag/id", the flag spelled as the stream does.
	want := func(step string, w map[string]string) {
		t.Helper()
		got := map[string]string{}
		if err := tbl.ForEachLive(func(r map[string]any) error {
			f := "f"
			if b, ok := r["flag"].(bool); ok && b {
				f = "t"
			} else if s, ok := r["flag"].(string); ok && (s == "t" || s == "true") {
				f = "t"
			}
			k := f + "/" + Render(r["id"])
			if _, dup := got[k]; dup {
				t.Errorf("%s: key %s is live twice", step, k)
			}
			got[k] = Render(r["v"])
			return nil
		}); err != nil {
			t.Fatal(err)
		}
		if len(got) != len(w) {
			t.Fatalf("%s: live %v, want %v", step, got, w)
		}
		for k, v := range w {
			if got[k] != v {
				t.Fatalf("%s: live %v, want %v", step, got, w)
			}
		}
	}
	cins := func(flag, id, v string) changestream.Change {
		row := map[string]any{"flag": flag, "id": id, "v": v}
		return changestream.Change{Op: changestream.OpInsert, Schema: "public", Table: "cb", Row: row, Key: row}
	}

	apply(cins("t", "1", "1"), cins("f", "1", "2"), cins("t", "2", "3"))
	reopen()
	want("insert", map[string]string{"t/1": "1", "f/1": "2", "t/2": "3"})

	apply(changestream.Change{Op: changestream.OpUpdate, Schema: "public", Table: "cb",
		Row: map[string]any{"flag": "t", "id": "1", "v": "10"}, Key: map[string]any{"flag": "t", "id": "1"}})
	reopen()
	want("update (t,1)", map[string]string{"t/1": "10", "f/1": "2", "t/2": "3"})

	apply(changestream.Change{Op: changestream.OpDelete, Schema: "public", Table: "cb",
		Key: map[string]any{"flag": "f", "id": "1"}})
	reopen()
	want("delete (f,1)", map[string]string{"t/1": "10", "t/2": "3"})

	apply(cins("f", "1", "4"))
	reopen()
	want("re-insert (f,1)", map[string]string{"t/1": "10", "t/2": "3", "f/1": "4"})
}
