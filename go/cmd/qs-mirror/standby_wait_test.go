package main

import "testing"

// The sidecar's slot is a failover slot (st.Failover is set before CreateSlot),
// so the primary's synchronized_standby_slots is what stops logical decoding
// running ahead of the standby that will be promoted (docs/15). An empty value
// means nothing is held back, and the sidecar says so once per attempt.
func TestEmptyStandbyWaitIsWarned(t *testing.T) {
	cases := []struct {
		raw  string
		want bool
	}{
		{"", true},
		{"   ", true},
		{"qs_standby_slot", false},
		{"a_phys, b_phys", false},
	}
	for _, c := range cases {
		if got := emptyStandbyWait(c.raw); got != c.want {
			t.Errorf("emptyStandbyWait(%q) = %v, want %v", c.raw, got, c.want)
		}
	}
}
