package mirror

import (
	"fmt"
	"math/rand/v2"
	"strings"
	"testing"
	"time"

	"github.com/howlerops/pg_quicksilver/go/internal/changestream"
)

// A table keyed by (a, b): a text member and an integer member, the shape of a
// link table, with a value column.
func compositeTable(t *testing.T, dir string) *Table {
	t.Helper()
	cols := map[string]string{"a": "text", "b": "integer", "v": "text"}
	tbl, err := NewKeyed(dir, "public", "ck", []string{"a", "b"}, cols, []string{"a", "b", "v"})
	if err != nil {
		t.Fatal(err)
	}
	return tbl
}

// compRow is one row of the composite table as a change carries it.
func compRow(a string, b int, v string) map[string]any {
	return map[string]any{"a": a, "b": fmt.Sprint(b), "v": v}
}

func compKey(a string, b int) map[string]any {
	return map[string]any{"a": a, "b": fmt.Sprint(b)}
}

// TestCompositeKeyEncodingHasNoCollisions: distinct tuples never share a key,
// whatever the members' bytes. The pairs that a plain concatenation would
// merge are the first ones.
func TestCompositeKeyEncodingHasNoCollisions(t *testing.T) {
	for _, tc := range []struct {
		name   string
		cols   map[string]string
		keys   []string
		tuples [][]any
	}{
		{
			name: "two text members, the concatenations agree",
			cols: map[string]string{"x": "text", "y": "text"},
			keys: []string{"x", "y"},
			tuples: [][]any{
				{"ab", "c"}, {"a", "bc"}, {"abc", ""}, {"", "abc"}, {"a", "b"}, {"ab", ""}, {"", ""},
				// a member may hold any bytes, including what a separator would be
				{"a\x00b", "c"}, {"a", "\x00bc"}, {"\x02ab", "c"}, {"", "\x02ab\x01c"},
			},
		},
		{
			name: "a text and an integer",
			cols: map[string]string{"x": "text", "n": "bigint"},
			keys: []string{"x", "n"},
			tuples: [][]any{
				{"1", int64(23)}, {"12", int64(3)}, {"123", int64(0)}, {"", int64(123)},
				{"-1", int64(0)}, {"-", int64(10)}, {"-1", int64(-10)},
			},
		},
		{
			name: "three members of mixed types",
			cols: map[string]string{"u": "uuid", "n": "integer", "s": "text"},
			keys: []string{"u", "n", "s"},
			tuples: [][]any{
				{"a0eebc99-9c0b-4ef8-bb6d-6bb9bd380a11", int64(1), "x"},
				{"a0eebc99-9c0b-4ef8-bb6d-6bb9bd380a11", int64(1), ""},
				{"a0eebc99-9c0b-4ef8-bb6d-6bb9bd380a11", int64(11), ""},
				{"a0eebc99-9c0b-4ef8-bb6d-6bb9bd380a1", int64(1), "1x"},
			},
		},
	} {
		t.Run(tc.name, func(t *testing.T) {
			tbl, err := NewKeyed(t.TempDir(), "public", "c", tc.keys, tc.cols, tc.keys)
			if err != nil {
				t.Fatal(err)
			}
			seen := map[rowKey]string{}
			for _, tup := range tc.tuples {
				row := map[string]any{}
				for i, c := range tc.keys {
					row[c] = tup[i]
				}
				k := tbl.rowKey(row)
				if prev, dup := seen[k]; dup {
					t.Fatalf("%q and %q have one key", prev, fmt.Sprint(tup))
				}
				seen[k] = fmt.Sprint(tup)
			}
		})
	}
}

// TestCompositeKeyOfTheSameValuesAgrees: the same key reaches the same rowKey
// whether it came from pgoutput's text, from a snapshot's text, or from a
// Parquet read's typed values.
func TestCompositeKeyOfTheSameValuesAgrees(t *testing.T) {
	cols := map[string]string{"id": "bigint", "n": "integer", "u": "uuid", "d": "numeric(12,2)"}
	tbl, err := NewKeyed(t.TempDir(), "public", "ka", []string{"id", "n", "u", "d"}, cols, []string{"id", "n", "u", "d"})
	if err != nil {
		t.Fatal(err)
	}
	const uu = "a0eebc99-9c0b-4ef8-bb6d-6bb9bd380a11"
	text := map[string]any{"id": "9007199254740993", "n": "-7", "u": uu, "d": "1.50"}
	typed := map[string]any{"id": int64(9007199254740993), "n": int64(-7), "u": mustUUIDValue(t, uu), "d": "1.5"}
	if tbl.rowKey(text) != tbl.rowKey(typed) {
		t.Fatalf("the text key and the typed key of one row differ:\n text  %q\n typed %q",
			tbl.rowKey(text).str, tbl.rowKey(typed).str)
	}
	// and a different row, however it is spelled, is a different key
	other := map[string]any{"id": "9007199254740993", "n": "-7", "u": uu, "d": "1.51"}
	if tbl.rowKey(other) == tbl.rowKey(text) {
		t.Fatal("two different numeric members share a key")
	}
}

// TestCompositeKeyOfTemporalMembers: a date and a timestamptz member key the
// row by the text the stream sends, whether the value came from the stream's
// text or from the typed Parquet value a read returns.
func TestCompositeKeyOfTemporalMembers(t *testing.T) {
	cols := map[string]string{"d": "date", "ts": "timestamp with time zone", "n": "integer"}
	tbl, err := NewKeyed(t.TempDir(), "public", "kt", []string{"d", "ts", "n"}, cols, []string{"d", "ts", "n"})
	if err != nil {
		t.Fatal(err)
	}
	day := time.Date(2026, 1, 2, 0, 0, 0, 0, time.UTC).Unix() / 86400
	micros := time.Date(2026, 1, 2, 3, 4, 5, 0, time.UTC).UnixMicro()
	typed := map[string]any{
		"d":  temporalValue{k: kindDate, v: day},
		"ts": temporalValue{k: kindTimestampTZ, v: micros},
		"n":  int64(7),
	}
	text := map[string]any{"d": renderTemporal(kindDate, day), "ts": renderTemporal(kindTimestampTZ, micros), "n": "7"}
	if tbl.rowKey(typed) != tbl.rowKey(text) {
		t.Fatalf("typed key %q != text key %q", tbl.rowKey(typed).str, tbl.rowKey(text).str)
	}
	later := map[string]any{"d": "2026-01-03", "ts": text["ts"], "n": "7"}
	if tbl.rowKey(later) == tbl.rowKey(text) {
		t.Fatal("two different dates share a key")
	}
}

// TestCompositeKeyRefusesBooleanMembers: a boolean member's Go value does not
// print as pgoutput's t and f, so its key would never match the stream's. It is
// refused by name rather than mirrored wrong.
func TestCompositeKeyRefusesBooleanMembers(t *testing.T) {
	_, err := NewKeyed(t.TempDir(), "public", "b", []string{"ok", "id"},
		map[string]string{"ok": "boolean", "id": "bigint"}, []string{"ok", "id"})
	if err == nil || !strings.Contains(err.Error(), "boolean") {
		t.Fatalf("NewKeyed with a boolean member: err = %v, want a refusal naming boolean", err)
	}
}

// TestSingleKeyTableIsKeyedAsBefore: a one-column key goes through exactly the
// code it always did, so its keys and its index kind are those of the release
// before composite keys.
func TestSingleKeyTableIsKeyedAsBefore(t *testing.T) {
	cols := map[string]string{"id": "bigint", "v": "text"}
	tbl, err := New(t.TempDir(), "public", "s", "id", cols, []string{"id", "v"})
	if err != nil {
		t.Fatal(err)
	}
	if tbl.composite() || tbl.keyMode() != keyInt || tbl.kidxKind() != kidxInt {
		t.Fatalf("single bigint key: composite=%v mode=%d kind=%d", tbl.composite(), tbl.keyMode(), tbl.kidxKind())
	}
	for _, id := range []string{"1", "-5", "9223372036854775807"} {
		row := map[string]any{"id": id, "v": "x"}
		if got, want := tbl.rowKey(row), tbl.keyOf(row["id"]); got != want {
			t.Fatalf("rowKey(%s) = %+v, keyOf = %+v", id, got, want)
		}
	}
	u, err := New(t.TempDir(), "public", "s", "id", map[string]string{"id": "uuid"}, []string{"id"})
	if err != nil {
		t.Fatal(err)
	}
	if u.kidxKind() != kidxUUID {
		t.Fatalf("uuid key: kind %d, want %d", u.kidxKind(), kidxUUID)
	}
}

// TestCompositeKeyApplies: inserts, updates of the value, a key-changing update
// of one member, and delete then re-insert of the same key, within a batch and
// across batches.
func TestCompositeKeyApplies(t *testing.T) {
	type want struct {
		a string
		b int
		v string
	}
	check := func(t *testing.T, tbl *Table, stage string, wants []want) {
		t.Helper()
		checkInvariants(t, tbl, stage)
		got := map[string]string{}
		if err := tbl.ForEachLive(func(r map[string]any) error {
			k := fmt.Sprintf("%s/%s", Render(r["a"]), Render(r["b"]))
			if _, dup := got[k]; dup {
				t.Errorf("%s: key %s is live twice", stage, k)
			}
			got[k] = Render(r["v"])
			return nil
		}); err != nil {
			t.Fatal(err)
		}
		if len(got) != len(wants) {
			t.Fatalf("%s: %d live rows %v, want %d", stage, len(got), got, len(wants))
		}
		for _, w := range wants {
			k := fmt.Sprintf("%s/%d", w.a, w.b)
			if v, ok := got[k]; !ok || v != w.v {
				t.Fatalf("%s: row %s = %q (present %v), want %q", stage, k, v, ok, w.v)
			}
		}
	}
	ins := func(a string, b int, v string) changestream.Change {
		return typedChange(changestream.OpInsert, "ck", compRow(a, b, v))
	}
	// The same key, one member different: a different row.
	t.Run("keys differ in one member", func(t *testing.T) {
		tbl := compositeTable(t, t.TempDir())
		tapply(t, tbl, 1, ins("x", 1, "p"), ins("x", 2, "q"), ins("y", 1, "r"))
		check(t, tbl, "inserted", []want{{"x", 1, "p"}, {"x", 2, "q"}, {"y", 1, "r"}})
	})
	t.Run("update of a value", func(t *testing.T) {
		tbl := compositeTable(t, t.TempDir())
		tapply(t, tbl, 1, ins("x", 1, "p"), ins("x", 2, "q"))
		tapply(t, tbl, 2, typedChange(changestream.OpUpdate, "ck", compRow("x", 1, "p2")))
		check(t, tbl, "updated", []want{{"x", 1, "p2"}, {"x", 2, "q"}})
	})
	t.Run("update that changes one member of the key", func(t *testing.T) {
		tbl := compositeTable(t, t.TempDir())
		tapply(t, tbl, 1, ins("x", 1, "p"), ins("x", 2, "q"))
		// (x,1) becomes (x,3): a new row with the old one's value, and no row left at (x,1)
		tapply(t, tbl, 2, changestream.Change{Op: changestream.OpUpdate, Schema: "public", Table: "ck",
			Row: compRow("x", 3, "p"), Key: compKey("x", 1)})
		check(t, tbl, "moved", []want{{"x", 2, "q"}, {"x", 3, "p"}})
	})
	t.Run("key-changing update of a row in an earlier batch, columns carried", func(t *testing.T) {
		tbl := compositeTable(t, t.TempDir())
		tapply(t, tbl, 1, ins("x", 1, "kept"))
		// the value column was not resent: it is carried from the row under the old key
		tapply(t, tbl, 2, changestream.Change{Op: changestream.OpUpdate, Schema: "public", Table: "ck",
			Row: map[string]any{"a": "y", "b": "1"}, Key: compKey("x", 1)})
		check(t, tbl, "moved with a carried value", []want{{"y", 1, "kept"}})
	})
	t.Run("delete then re-insert of the same key within a batch", func(t *testing.T) {
		tbl := compositeTable(t, t.TempDir())
		tapply(t, tbl, 1, ins("x", 1, "p"))
		tapply(t, tbl,
			2,
			typedChange(changestream.OpDelete, "ck", compKey("x", 1)),
			ins("x", 1, "again"),
			typedChange(changestream.OpDelete, "ck", compKey("x", 1)),
			ins("x", 1, "third"),
		)
		check(t, tbl, "reinserted in one batch", []want{{"x", 1, "third"}})
	})
	t.Run("delete then re-insert of the same key across batches", func(t *testing.T) {
		tbl := compositeTable(t, t.TempDir())
		tapply(t, tbl, 1, ins("x", 1, "p"), ins("x", 2, "keep"))
		tapply(t, tbl, 2, typedChange(changestream.OpDelete, "ck", compKey("x", 1)))
		check(t, tbl, "deleted", []want{{"x", 2, "keep"}})
		tapply(t, tbl, 3, ins("x", 1, "back"))
		check(t, tbl, "re-inserted", []want{{"x", 1, "back"}, {"x", 2, "keep"}})
	})
	t.Run("a member moves onto a key another row held and gave up", func(t *testing.T) {
		tbl := compositeTable(t, t.TempDir())
		tapply(t, tbl, 1, ins("x", 1, "p"), ins("x", 2, "q"))
		tapply(t, tbl,
			2,
			typedChange(changestream.OpDelete, "ck", compKey("x", 2)),
			changestream.Change{Op: changestream.OpUpdate, Schema: "public", Table: "ck",
				Row: compRow("x", 2, "p"), Key: compKey("x", 1)},
		)
		check(t, tbl, "moved onto a deleted key", []want{{"x", 2, "p"}})
	})
}

// TestRandomCompositeKeysAgreeWithTheTupleModel is the composite twin of the
// numeric model test: random inserts, value updates, key-changing updates,
// deletes and re-inserts over a small set of (a, b) keys, with compactions and
// reopens between. The live rows must match a map keyed by the tuple.
func TestRandomCompositeKeysAgreeWithTheTupleModel(t *testing.T) {
	if testing.Short() {
		t.Skip("heavy; run without -short")
	}
	type entry struct {
		a string
		b int
		v string
	}
	for seed := uint64(1); seed <= 3; seed++ {
		r := rand.New(rand.NewPCG(seed, 0x636b))
		dir := t.TempDir()
		tbl := compositeTable(t, dir)
		model := map[string]entry{} // "a/b" -> row
		lsn := 1
		key := func(a string, b int) string { return fmt.Sprintf("%s/%d", a, b) }
		check := func(stage string) {
			t.Helper()
			checkInvariants(t, tbl, stage)
			got := map[string]string{}
			if err := tbl.ForEachLive(func(row map[string]any) error {
				k := key(Render(row["a"]), int(mustInt(t, Render(row["b"]))))
				if _, dup := got[k]; dup {
					t.Fatalf("seed %d %s: key %s live twice", seed, stage, k)
				}
				got[k] = Render(row["v"])
				return nil
			}); err != nil {
				t.Fatal(err)
			}
			if len(got) != len(model) {
				t.Fatalf("seed %d %s: %d live rows, the model has %d", seed, stage, len(got), len(model))
			}
			for k, e := range model {
				if got[k] != e.v {
					t.Fatalf("seed %d %s: key %s holds %q, the model %q", seed, stage, k, got[k], e.v)
				}
			}
		}
		names := []string{"x", "y", "z"}
		for op := 0; op < 300; op++ {
			a, b := names[r.IntN(len(names))], r.IntN(4)
			v := fmt.Sprintf("v%d", op)
			var ch changestream.Change
			_, present := model[key(a, b)]
			switch {
			case !present:
				ch = typedChange(changestream.OpInsert, "ck", compRow(a, b, v))
				model[key(a, b)] = entry{a, b, v}
			case r.IntN(3) == 0:
				ch = typedChange(changestream.OpDelete, "ck", compKey(a, b))
				delete(model, key(a, b))
			case r.IntN(2) == 0:
				ch = typedChange(changestream.OpUpdate, "ck", compRow(a, b, v))
				model[key(a, b)] = entry{a, b, v}
			default:
				// a key change of one member, onto a key that may or may not be taken
				nb := r.IntN(4)
				na := names[r.IntN(len(names))]
				if na == a && nb == b {
					continue
				}
				// The source refuses a primary-key violation, so a move goes only
				// onto a key nothing holds.
				if _, taken := model[key(na, nb)]; taken {
					continue
				}
				ch = changestream.Change{Op: changestream.OpUpdate, Schema: "public", Table: "ck",
					Row: compRow(na, nb, v), Key: compKey(a, b)}
				delete(model, key(a, b))
				model[key(na, nb)] = entry{na, nb, v}
			}
			tapply(t, tbl, lsn, ch)
			lsn++
			if op%71 == 70 {
				if _, err := tbl.Compact(); err != nil {
					t.Fatal(err)
				}
				check("after compaction")
			}
		}
		check("before the final compaction")
		if _, err := tbl.Compact(); err != nil {
			t.Fatal(err)
		}
		tbl.Close()
		tbl = compositeTable(t, dir)
		if _, err := tbl.BuildIndex(); err != nil {
			t.Fatal(err)
		}
		check("after reopen")
		tbl.Close()
	}
}

// mustUUIDValue is a uuid as a Parquet read returns it.
func mustUUIDValue(t *testing.T, s string) any {
	t.Helper()
	var u uuidValue
	hex := strings.ReplaceAll(s, "-", "")
	if len(hex) != 32 {
		t.Fatalf("%q is not a uuid", s)
	}
	for i := 0; i < 16; i++ {
		if _, err := fmt.Sscanf(hex[2*i:2*i+2], "%02x", &u[i]); err != nil {
			t.Fatalf("%q is not a uuid: %v", s, err)
		}
	}
	return u
}

func mustInt(t *testing.T, s string) int64 {
	t.Helper()
	var n int64
	if _, err := fmt.Sscan(s, &n); err != nil {
		t.Fatalf("%q is not an integer", s)
	}
	return n
}
