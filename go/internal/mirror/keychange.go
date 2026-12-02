package mirror

// A primary key changed by ALTER TABLE on a mirrored table.
//
// The mirror keys each row by the primary key its files were built with
// (KeyCols), and an UPDATE or DELETE from the stream is matched on it. After
// ALTER TABLE ... ADD PRIMARY KEY (other), the source's UPDATEs and DELETEs
// carry the NEW key, so under the old one no row is found: a stale row stays
// live, or a row is written twice. Nothing in the row counts shows it. Adding
// or dropping a column of the key is the same change.
//
// So a changed key HALTS the table, durably, with the old and new key named and
// the remedy. There are two places that see it:
//
//   - a DDL barrier (evolve): the catalog's key and replica identity are read
//     at the ALTER, and compared with the table's KeyCols (KeyFault);
//   - a start: the key recorded in the manifest is compared with the live
//     catalog, because the barrier may be replayed only after changes that were
//     written under the old key (CheckKeyOnStart).
//
// REPLICA IDENTITY decides what an UPDATE or DELETE carries. DEFAULT and FULL
// carry the key, and so does USING INDEX over an index that holds the key; a
// NOTHING identity carries no old tuple at all, so the key of a changed row is
// unknown. The publication refuses UPDATE and DELETE under NOTHING, but the
// mirror does not rely on that.
//
// The remedy is the halted-table procedure (docs/16, "A halted table"): create
// REBUILD in the table's mirror directory and restart. The rebuild re-snapshots
// the table under the key the catalog has now, and records it.

import (
	"fmt"
	"slices"
	"strings"
)

// keyRemedy is the instruction every key halt gives.
const keyRemedy = "Remedy: create a file named REBUILD in the table's mirror directory and restart " +
	"the sidecar; the table is re-snapshotted under the key it has now, and then serves again"

// KeyFault says why the table can no longer be mirrored under the primary key
// live (the catalog's key, in order; empty when the table has none) and the
// replica identity (relreplident's kind byte, and the identity index's columns
// for 'i'). It returns "" when the table is still keyed as its files are.
func (t *Table) KeyFault(live []string, replKind byte, replCols []string) string {
	if len(live) == 0 {
		return fmt.Sprintf("halting %s: its primary key was dropped (it was (%s)). "+
			"The mirror keys every row by its primary key, so it cannot follow the table. %s",
			t.Qualified, strings.Join(t.KeyCols, ", "), keyRemedy)
	}
	if !slices.Equal(live, t.KeyCols) {
		return keyChangeReason(t.Qualified, t.KeyCols, live, "the ALTER TABLE")
	}
	switch replKind {
	case 'n':
		return fmt.Sprintf("halting %s: REPLICA IDENTITY is NOTHING, so an UPDATE or DELETE "+
			"carries no key and the mirror cannot find the row it changes. The key is (%s). %s",
			t.Qualified, strings.Join(t.KeyCols, ", "), "Set REPLICA IDENTITY to DEFAULT, FULL or USING INDEX over the key, then "+keyRemedy)
	case 'i':
		for _, c := range t.KeyCols {
			if !slices.Contains(replCols, c) {
				return fmt.Sprintf("halting %s: REPLICA IDENTITY USING INDEX (%s) does not hold the "+
					"primary key (%s), so an UPDATE or DELETE does not carry it. %s",
					t.Qualified, strings.Join(replCols, ", "), strings.Join(t.KeyCols, ", "), keyRemedy)
			}
		}
	}
	return ""
}

// CheckKeyOnStart compares the key the manifest recorded with the key the
// catalog has now (live, as the table was built with it). A manifest with no
// recorded key takes the live key, and adopted is true: the caller logs it,
// because a change made while the sidecar was down before this version cannot
// be seen. fault is a halt reason when the recorded and live keys differ, and
// the caller halts the table with it.
func (t *Table) CheckKeyOnStart() (adopted bool, fault string) {
	if len(t.State.KeyCols) == 0 {
		return true, ""
	}
	if slices.Equal(t.State.KeyCols, t.KeyCols) {
		return false, ""
	}
	return false, keyChangeReason(t.Qualified, t.State.KeyCols, t.KeyCols,
		"ALTER TABLE while the sidecar was not running")
}

// keyChangeReason is the halt for a changed primary key: both keys, the way it
// happened, and the consequence and remedy.
func keyChangeReason(qualified string, was, now []string, how string) string {
	return fmt.Sprintf("halting %s: its primary key changed from (%s) to (%s) by %s. "+
		"The mirror's rows are keyed by the old key, so an UPDATE or DELETE under the new key "+
		"would not find its row. %s",
		qualified, strings.Join(was, ", "), strings.Join(now, ", "), how, keyRemedy)
}
