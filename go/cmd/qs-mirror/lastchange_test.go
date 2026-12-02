package main

import (
	"log/slog"
	"os"
	"testing"

	"github.com/howlerops/pg_quicksilver/go/internal/changestream"
)

// The last-change bound a report carries (lastChanges): the mirror holds a table as of its
// reported position, and the bound is the last change to the table at or before it, so a
// statement past that position may read the mirror when the bound is not past the statement.
// It is never below a change the mirror holds, and with nothing known it is the report itself.

func boundTx(next string, tables ...string) changestream.Transaction {
	tx := changestream.Transaction{NextLSN: next, CommitLSN: next}
	for _, q := range tables {
		tx.Changes = append(tx.Changes, changestream.Change{Schema: "public", Table: q})
	}
	return tx
}

func boundTestLink() *extLink {
	return newExtLink(slog.New(slog.NewTextHandler(os.Stderr, nil)), options{tables: []string{"public.a", "public.b"}})
}

func TestLastChangeBoundWithNothingKnownIsTheReport(t *testing.T) {
	e := boundTestLink()
	got := e.lastChanges(map[string]string{"public.a": "0/100", "public.b": "0/0", "public.c": ""})
	if got["public.a"] != "0/100" {
		t.Errorf("nothing known: the bound must be the report itself; got %q", got["public.a"])
	}
	if got["public.b"] != "0/0" {
		t.Errorf("a 0/0 report stays 0/0; got %q", got["public.b"])
	}
	if _, ok := got["public.c"]; ok {
		t.Errorf("a table with no position (starting, pending) has no bound")
	}
}

func TestAppliedChangesRaiseTheBoundOnlyForTheirTable(t *testing.T) {
	e := boundTestLink()
	head := []changestream.Transaction{boundTx("0/70", "a"), boundTx("0/90", "b")}
	e.appliedTo("public.a", head)
	e.appliedTo("public.b", head)
	e.mu.Lock()
	e.floorSet["public.a"] = true
	e.floor["public.a"] = 0x50
	e.floorSet["public.b"] = true
	e.floor["public.b"] = 0x20
	e.mu.Unlock()
	got := e.lastChanges(map[string]string{"public.a": "0/200", "public.b": "0/200"})
	if got["public.a"] != "0/70" {
		t.Errorf("a's last change is 0/70 (the floor is 0/50): bound %q", got["public.a"])
	}
	if got["public.b"] != "0/90" {
		t.Errorf("b's last change is 0/90: bound %q", got["public.b"])
	}
}

func TestTheFloorBoundsTheChangesBeforeThisProcess(t *testing.T) {
	e := boundTestLink()
	e.appliedTo("public.a", []changestream.Transaction{boundTx("0/10", "a")})
	e.mu.Lock()
	e.floorSet["public.a"] = true
	e.floor["public.a"] = 0x60 // published past the change: the lake holds it
	e.mu.Unlock()
	if got := e.lastChanges(map[string]string{"public.a": "0/200"}); got["public.a"] != "0/60" {
		t.Errorf("the lake was published at 0/60 and holds every change before it: bound %q", got["public.a"])
	}
}

func TestAttemptStartForgetsTheFloorAndKeepsTheChanges(t *testing.T) {
	e := boundTestLink()
	e.appliedTo("public.a", []changestream.Transaction{boundTx("0/70", "a")})
	e.mu.Lock()
	e.floorSet["public.a"] = true
	e.floor["public.a"] = 0x10
	e.mu.Unlock()
	e.unvouch()
	e.mu.Lock()
	if e.floorSet["public.a"] {
		t.Error("a new attempt must take its floor again")
	}
	e.mu.Unlock()
	if got := e.lastChanges(map[string]string{"public.a": "0/200"}); got["public.a"] != "0/70" {
		t.Errorf("a change this process applied stays in the bound: %q", got["public.a"])
	}
}

// A change to another table does not make this one's bound later (appliedTo reads Touches).
func TestAppliedToIgnoresOtherTables(t *testing.T) {
	e := boundTestLink()
	e.appliedTo("public.b", []changestream.Transaction{boundTx("0/40", "a")})
	e.mu.Lock()
	defer e.mu.Unlock()
	if e.changed["public.b"] != 0 || e.changed["public.a"] != 0 {
		t.Errorf("a transaction that touches only a moved changed=%v", e.changed)
	}
}
