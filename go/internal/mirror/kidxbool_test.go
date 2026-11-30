package mirror

// A mirror whose boolean-key base index was written under the old spelling
// (the key as "true"/"false", kind kidxBytes) must not keep it: the index is
// rebuilt from the key column, and an UPDATE or DELETE then finds the row.

import (
	"encoding/binary"
	"os"
	"path/filepath"
	"testing"
)

func TestBooleanKeyIndexWrittenUnderOldSpellingIsRebuilt(t *testing.T) {
	if !DiskIndex {
		t.Skip("QS_DISK_INDEX=0")
	}
	dirA, dirB := t.TempDir(), t.TempDir()
	bool1 := boolKeyTable(t, dirA)
	applyOne(t, bool1, 1, boolIns("t", "1"), boolIns("f", "2"))
	if _, err := bool1.Compact(); err != nil {
		t.Fatal(err)
	}
	base := bool1.State.BaseFiles[0]
	bool1.Close()

	// The old code's index: a text key column holding "true" and "false" is
	// a kidxBytes file with exactly those keys, in the same base-file order.
	text := mustTextTable(t, dirB)
	applyOne(t, text, 1, boolIns("true", "1"), boolIns("false", "2"))
	if _, err := text.Compact(); err != nil {
		t.Fatal(err)
	}
	oldIdx, err := os.ReadFile(text.kidxPath(text.State.BaseFiles[0]))
	if err != nil {
		t.Fatal(err)
	}
	if k := binary.LittleEndian.Uint32(oldIdx[8:]); k != kidxBytes {
		t.Fatalf("the text table's index has kind %d, want kidxBytes (%d)", k, kidxBytes)
	}
	dst := bool1Path(dirA, base)
	if err := os.MkdirAll(filepath.Dir(dst), 0o755); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(dst, oldIdx, 0o644); err != nil {
		t.Fatal(err)
	}

	// Reopen the boolean table on the old index and drive it.
	tbl := boolKeyTable(t, dirA)
	t.Cleanup(tbl.Close)
	if _, err := tbl.BuildIndex(); err != nil {
		t.Fatal(err)
	}
	if k := binary.LittleEndian.Uint32(readFileOrFatal(t, tbl.kidxPath(base))[8:]); k != kidxBool {
		t.Fatalf("after loading, the index is kind %d, want kidxBool (%d): the old file was kept", k, kidxBool)
	}
	checkInvariants(t, tbl, "after the rebuild")
	if got := boolLive(t, tbl); got["t"] != "1" || got["f"] != "2" || len(got) != 2 {
		t.Fatalf("after the rebuild live rows %v, want t=1 f=2", got)
	}

	applyOne(t, tbl, 2, boolUpd("t", "t", "10"))
	applyOne(t, tbl, 3, boolDel("f"))
	checkInvariants(t, tbl, "after an update and a delete")
	got := boolLive(t, tbl)
	if len(got) != 1 || got["t"] != "10" {
		t.Fatalf("after update of t and delete of f: live rows %v, want t=10 only", got)
	}
}

// mustTextTable is a table keyed by a text column, the old spelling's key.
func mustTextTable(t *testing.T, dir string) *Table {
	t.Helper()
	tbl, err := NewKeyed(dir, "public", "cfg", []string{"flag"},
		map[string]string{"flag": "text", "v": "bigint"}, []string{"flag", "v"})
	if err != nil {
		t.Fatal(err)
	}
	return tbl
}

// bool1Path is where a table in dir keeps the index of base.
func bool1Path(dir, base string) string {
	tbl := &Table{Dir: filepath.Join(dir, "public.cfg")}
	return tbl.kidxPath(base)
}

func readFileOrFatal(t *testing.T, path string) []byte {
	t.Helper()
	b, err := os.ReadFile(path)
	if err != nil {
		t.Fatal(err)
	}
	return b
}
