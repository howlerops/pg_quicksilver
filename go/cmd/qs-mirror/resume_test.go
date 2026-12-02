package main

import (
	"reflect"
	"strings"
	"testing"

	"github.com/howlerops/pg_quicksilver/go/internal/changestream"
)

func tablesOf(plan []resnapshot) []string {
	var out []string
	for _, r := range plan {
		out = append(out, r.Table)
	}
	return out
}

func TestPlanResume(t *testing.T) {
	confirmed := changestream.ParseLSN("0/5000")
	for _, c := range []struct {
		name    string
		applied map[string]string
		want    []string
	}{
		// What every healthy restart looks like: the pump confirms commit+1.
		{"caught up", map[string]string{"public.a": "0/4FFF"}, nil},
		// Fresh bootstrap that never applied a transaction: both are the
		// slot's consistent point.
		{"equal", map[string]string{"public.a": "0/5000"}, nil},
		// The slot is behind; the floor in Table.Apply discards the replay.
		{"ahead", map[string]string{"public.a": "0/9000"}, nil},
		// The lost tick: the slot confirmed what the mirror does not hold.
		{"behind", map[string]string{"public.a": "0/4000"}, []string{"public.a"}},
		// One byte short of healthy is still a place a commit could be.
		{"behind by two", map[string]string{"public.a": "0/4FFE"}, []string{"public.a"}},
		{"never snapshotted", map[string]string{"public.a": ""}, []string{"public.a"}},
		{"unreadable", map[string]string{"public.a": "garbage"}, []string{"public.a"}},
		// Per TABLE, not per slot: only the ones that need it, in a stable order.
		{"mixed", map[string]string{
			"public.z": "0/1", "public.ok": "0/4FFF", "public.new": "", "public.far": "0/9000",
		}, []string{"public.new", "public.z"}},
	} {
		got := planResume(c.applied, confirmed)
		if !reflect.DeepEqual(tablesOf(got), c.want) {
			t.Errorf("%s: re-snapshot %v, want %v", c.name, tablesOf(got), c.want)
		}
		for _, r := range got {
			if r.Reason == "" {
				t.Errorf("%s: %s is re-snapshotted without saying why", c.name, r.Table)
			}
		}
	}
}

// The reason is the only thing an operator sees, so it has to carry both LSNs.
func TestPlanResumeSaysHowFar(t *testing.T) {
	got := planResume(map[string]string{"public.a": "0/4000"}, changestream.ParseLSN("1/5000"))
	if len(got) != 1 || !strings.Contains(got[0].Reason, "1/5000") ||
		!strings.Contains(got[0].Reason, "0/4000") {
		t.Fatalf("reason does not name both positions: %+v", got)
	}
}

// A table dropped and created again under the same name is a new relation with
// the same name and the same columns. The name is all the stream carries, so a
// resume must compare the OIDs: only a mirror read from the relation now under
// the name may resume (planIdentity).
func TestPlanIdentity(t *testing.T) {
	for _, c := range []struct {
		name     string
		recorded map[string]uint32
		current  map[string]uint32
		want     []string
	}{
		{"same relation", map[string]uint32{"public.a": 16384}, map[string]uint32{"public.a": 16384}, nil},
		// The bug: the table was dropped and created again while the sidecar was down.
		{"dropped and created again", map[string]uint32{"public.a": 16384}, map[string]uint32{"public.a": 24601}, []string{"public.a"}},
		// A state written before the relation was recorded cannot be shown to be this one.
		{"no relation recorded", map[string]uint32{}, map[string]uint32{"public.a": 16384}, []string{"public.a"}},
		{"recorded as zero", map[string]uint32{"public.a": 0}, map[string]uint32{"public.a": 16384}, []string{"public.a"}},
		// No relation under the name: nothing to compare here.
		{"no such table", map[string]uint32{"public.a": 16384}, map[string]uint32{"public.a": 0}, nil},
		{"only the replaced one is named", map[string]uint32{"public.a": 1, "public.b": 2},
			map[string]uint32{"public.a": 1, "public.b": 3}, []string{"public.b"}},
	} {
		t.Run(c.name, func(t *testing.T) {
			got := tablesOf(planIdentity(c.recorded, c.current))
			if !reflect.DeepEqual(got, c.want) {
				t.Fatalf("planIdentity(%v, %v) names %v, want %v", c.recorded, c.current, got, c.want)
			}
		})
	}
}
