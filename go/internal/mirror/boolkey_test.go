package mirror

// A single-column boolean primary key, at the apply level. The stream sends a
// boolean as PostgreSQL's text ('t' or 'f'); a row that has been written to a
// Parquet file and read back carries a Go bool, whose text is "true". The key
// index must find a row under the same key whichever of those it was given,
// both before and after the table is reopened, with and without the disk index.

import (
	"testing"

	"github.com/howlerops/pg_quicksilver/go/internal/changestream"
)

func boolKeyTable(t *testing.T, dir string) *Table {
	t.Helper()
	cols := map[string]string{"flag": "boolean", "v": "bigint"}
	tbl, err := NewKeyed(dir, "public", "cfg", []string{"flag"}, cols, []string{"flag", "v"})
	if err != nil {
		t.Fatal(err)
	}
	return tbl
}

// boolLive is the live rows by key, the key spelled as the stream spells it.
func boolLive(t *testing.T, tbl *Table) map[string]string {
	t.Helper()
	out := map[string]string{}
	if err := tbl.ForEachLive(func(r map[string]any) error {
		k := "f"
		if b, ok := r["flag"].(bool); ok && b {
			k = "t"
		} else if s, ok := r["flag"].(string); ok && (s == "t" || s == "true") {
			k = "t"
		}
		if _, dup := out[k]; dup {
			t.Errorf("key %s is live twice", k)
		}
		out[k] = Render(r["v"])
		return nil
	}); err != nil {
		t.Fatal(err)
	}
	return out
}

func boolIns(flag, v string) changestream.Change {
	row := map[string]any{"flag": flag, "v": v}
	return changestream.Change{Op: changestream.OpInsert, Schema: "public", Table: "cfg", Row: row, Key: row}
}

func boolUpd(oldFlag, flag, v string) changestream.Change {
	return changestream.Change{Op: changestream.OpUpdate, Schema: "public", Table: "cfg",
		Row: map[string]any{"flag": flag, "v": v}, Key: map[string]any{"flag": oldFlag}}
}

func boolDel(flag string) changestream.Change {
	return changestream.Change{Op: changestream.OpDelete, Schema: "public", Table: "cfg",
		Key: map[string]any{"flag": flag}}
}

// TestBooleanKeyUpdateAndDeleteFindTheRow runs the singleton's life: insert,
// update of a value, a key flip, a delete, a re-insert, each step after a
// reopen of the table, so that the key is read back from Parquet and not only
// from the index written at apply time.
func TestBooleanKeyUpdateAndDeleteFindTheRow(t *testing.T) {
	for _, disk := range []bool{true, false} {
		t.Run(map[bool]string{true: "disk index", false: "rebuilt index"}[disk], func(t *testing.T) {
			old := DiskIndex
			DiskIndex = disk
			t.Cleanup(func() { DiskIndex = old })

			dir := t.TempDir()
			tbl := boolKeyTable(t, dir)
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
				var err error
				if tbl, err = NewKeyed(dir, "public", "cfg", []string{"flag"},
					map[string]string{"flag": "boolean", "v": "bigint"}, []string{"flag", "v"}); err != nil {
					t.Fatal(err)
				}
				if _, err := tbl.BuildIndex(); err != nil {
					t.Fatal(err)
				}
			}
			want := func(step string, w map[string]string) {
				t.Helper()
				got := boolLive(t, tbl)
				if len(got) != len(w) {
					t.Fatalf("%s: live rows %v, want %v", step, got, w)
				}
				for k, v := range w {
					if got[k] != v {
						t.Fatalf("%s: live rows %v, want %v", step, got, w)
					}
				}
			}

			apply(boolIns("t", "1"), boolIns("f", "2"))
			reopen()
			want("insert", map[string]string{"t": "1", "f": "2"})

			apply(boolUpd("t", "t", "10"))
			reopen()
			want("update v of true", map[string]string{"t": "10", "f": "2"})

			apply(boolDel("f"), boolUpd("t", "f", "10"))
			reopen()
			want("flip true to false", map[string]string{"f": "10"})

			apply(boolDel("f"))
			reopen()
			want("delete", map[string]string{})

			apply(boolIns("t", "7"), boolIns("f", "8"))
			reopen()
			want("re-insert both", map[string]string{"t": "7", "f": "8"})
		})
	}
}
