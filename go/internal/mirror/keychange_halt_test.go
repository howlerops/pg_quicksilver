package mirror

// A primary key changed by ALTER TABLE halts the table, at a DDL barrier and at
// a start. See keychange.go.

import (
	"encoding/json"
	"os"

	"github.com/howlerops/pg_quicksilver/go/internal/changestream"
	"slices"
	"strings"
	"testing"
)

// kcIns is an insert into keyChangeTable.
func kcIns(id, other, region, v string) changestream.Change {
	row := map[string]any{"id": id, "other": other, "region": region, "v": v}
	return changestream.Change{Op: changestream.OpInsert, Schema: "public", Table: "kc", Row: row, Key: row}
}

func keyChangeTable(t *testing.T, dir string, keys []string) *Table {
	t.Helper()
	tbl, err := NewKeyed(dir, "public", "kc", keys,
		map[string]string{"id": "bigint", "other": "bigint", "region": "text", "v": "text"},
		[]string{"id", "other", "region", "v"})
	if err != nil {
		t.Fatal(err)
	}
	return tbl
}

// TestKeyFaultRefusesAChangedKeyAndIdentity: the barrier check. A changed key
// is a fault, naming both keys and the remedy; so is an identity that does not
// carry the key. The key as it was, under DEFAULT or FULL, is not.
func TestKeyFaultRefusesAChangedKeyAndIdentity(t *testing.T) {
	tbl := keyChangeTable(t, t.TempDir(), []string{"id"})
	for _, tc := range []struct {
		name   string
		live   []string
		kind   byte
		cols   []string
		want   bool
		mustIn []string
	}{
		{"key the same, identity default", []string{"id"}, 'd', nil, false, nil},
		{"key the same, identity full", []string{"id"}, 'f', nil, false, nil},
		{"key the same, identity index over it", []string{"id"}, 'i', []string{"id"}, false, nil},
		{"primary key moved to another column", []string{"other"}, 'd', nil, true, []string{"(id)", "(other)", "REBUILD"}},
		{"a column joins the key", []string{"id", "region"}, 'd', nil, true, []string{"(id)", "(id, region)"}},
		{"a column leaves the key", []string{"id", "region"}, 'd', nil, true, nil},
		{"primary key dropped", nil, 'd', nil, true, []string{"dropped", "REBUILD"}},
		{"identity nothing", []string{"id"}, 'n', nil, true, []string{"NOTHING", "REBUILD"}},
		{"identity index not over the key", []string{"id"}, 'i', []string{"other"}, true, []string{"(other)", "(id)"}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			got := tbl.KeyFault(tc.live, tc.kind, tc.cols)
			if (got != "") != tc.want {
				t.Fatalf("KeyFault = %q, want a fault: %v", got, tc.want)
			}
			for _, s := range tc.mustIn {
				if !strings.Contains(got, s) {
					t.Fatalf("KeyFault = %q, want it to contain %q", got, s)
				}
			}
		})
	}
}

// TestChangedKeyIsHaltedOnRestart: the manifest recorded the key the files were
// keyed by. A restart whose catalog has another key halts the table, durably,
// before anything replays under the new key; the same key does not.
func TestChangedKeyIsHaltedOnRestart(t *testing.T) {
	dir := t.TempDir()
	tbl := keyChangeTable(t, dir, []string{"id"})
	applyOne(t, tbl, 1, kcIns("1", "1", "r", "a"))
	tbl.Close()

	same := keyChangeTable(t, dir, []string{"id"})
	if adopted, fault := same.CheckKeyOnStart(); adopted || fault != "" {
		t.Fatalf("the same key: adopted=%v fault=%q", adopted, fault)
	}
	same.Close()

	moved := keyChangeTable(t, dir, []string{"other"})
	adopted, fault := moved.CheckKeyOnStart()
	if adopted {
		t.Fatal("a manifest with a recorded key reported as adopted")
	}
	if !strings.Contains(fault, "(id)") || !strings.Contains(fault, "(other)") || !strings.Contains(fault, "REBUILD") {
		t.Fatalf("fault %q does not name the old and new key and the remedy", fault)
	}
	if err := moved.Halt(fault); err != nil {
		t.Fatal(err)
	}
	moved.Close()

	again := keyChangeTable(t, dir, []string{"other"})
	defer again.Close()
	if got := again.Halted(); got != fault {
		t.Fatalf("after a restart the halt is %q, want it durable as %q", got, fault)
	}
}

// TestLegacyManifestAdoptsTheLiveKey: a manifest written before keys were
// recorded has no key. It takes the live one and says so, and the next save
// records it.
func TestLegacyManifestAdoptsTheLiveKey(t *testing.T) {
	dir := t.TempDir()
	tbl := keyChangeTable(t, dir, []string{"id"})
	applyOne(t, tbl, 1, kcIns("1", "1", "r", "a"))
	tbl.State.KeyCols = nil
	b, err := json.Marshal(tbl.State)
	if err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(tbl.statePath(), b, 0o644); err != nil {
		t.Fatal(err)
	}
	tbl.Close()

	legacy := keyChangeTable(t, dir, []string{"id"})
	adopted, fault := legacy.CheckKeyOnStart()
	if !adopted || fault != "" {
		t.Fatalf("a legacy manifest: adopted=%v fault=%q, want adopted with no fault", adopted, fault)
	}
	applyOne(t, legacy, 2, kcIns("2", "2", "r", "b"))
	legacy.Close()

	after := keyChangeTable(t, dir, []string{"id"})
	defer after.Close()
	if !slices.Equal(after.State.KeyCols, []string{"id"}) {
		t.Fatalf("after a save the recorded key is %v, want [id]", after.State.KeyCols)
	}
}
