package main

import (
	"errors"
	"testing"
)

// The starting mark is sent only where report_starting exists (extension.go, run). The gate asks
// the server once per connection while the answer is yes, and asks again each time it was no, so
// an ALTER EXTENSION UPDATE is seen by the next pending table without a reconnect.
func TestStartingGateAsksOnceWhilePresent(t *testing.T) {
	var g startingGate
	asks := 0
	check := func() (bool, error) { asks++; return true, nil }
	for i := 0; i < 3; i++ {
		ok, err := g.allow(check)
		if !ok || err != nil {
			t.Fatalf("allow #%d = %v, %v; want true, nil", i, ok, err)
		}
	}
	if asks != 1 {
		t.Errorf("present function asked %d times; want 1 (once per connection)", asks)
	}
}

func TestStartingGateAsksAgainWhileAbsent(t *testing.T) {
	var g startingGate
	present := false
	asks := 0
	check := func() (bool, error) { asks++; return present, nil }
	for i := 0; i < 3; i++ {
		if ok, err := g.allow(check); ok || err != nil {
			t.Fatalf("absent: allow #%d = %v, %v; want false, nil", i, ok, err)
		}
	}
	if asks != 3 {
		t.Errorf("absent function asked %d times in 3 pending ticks; want 3", asks)
	}
	// ALTER EXTENSION UPDATE: the next pending table sees it, on the same connection.
	present = true
	if ok, err := g.allow(check); !ok || err != nil {
		t.Fatalf("after the update: allow = %v, %v; want true, nil", ok, err)
	}
	if ok, _ := g.allow(check); !ok || asks != 4 {
		t.Errorf("after the update it must stay present without asking again: asks=%d", asks)
	}
}

func TestStartingGateErrorIsNotKept(t *testing.T) {
	var g startingGate
	boom := errors.New("connection lost")
	if _, err := g.allow(func() (bool, error) { return false, boom }); !errors.Is(err, boom) {
		t.Fatalf("error not returned: %v", err)
	}
	asks := 0
	if ok, err := g.allow(func() (bool, error) { asks++; return true, nil }); !ok || err != nil || asks != 1 {
		t.Errorf("after an error the function must be asked again: ok=%v err=%v asks=%d", ok, err, asks)
	}
}

func TestStartingGateResetOnNewConnection(t *testing.T) {
	var g startingGate
	asks := 0
	check := func() (bool, error) { asks++; return true, nil }
	_, _ = g.allow(check)
	g.reset()
	_, _ = g.allow(check)
	if asks != 2 {
		t.Errorf("a new connection must ask again: asks=%d, want 2", asks)
	}
}
