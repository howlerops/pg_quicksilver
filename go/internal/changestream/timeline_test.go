package changestream

import (
	"reflect"
	"testing"
)

// The contents of a server's 00000003.history after one promotion from timeline
// 1 and a second from timeline 2: each line is an ancestor and where it ended.
func TestParseTimelineHistory(t *testing.T) {
	got, err := ParseTimelineHistory("1\t0/1000\tno recovery target specified\n" +
		"2\t0/3000060\tno recovery target specified\n")
	if err != nil {
		t.Fatal(err)
	}
	want := []TimelineFork{{TLI: 1, End: ParseLSN("0/1000")}, {TLI: 2, End: ParseLSN("0/3000060")}}
	if !reflect.DeepEqual(got, want) {
		t.Fatalf("got %+v, want %+v", got, want)
	}
}

func TestParseTimelineHistoryEmptyAndMalformed(t *testing.T) {
	// Timeline 1 has no history file; an empty reply is no ancestors.
	if got, err := ParseTimelineHistory(""); err != nil || len(got) != 0 {
		t.Fatalf("empty history: %+v, %v", got, err)
	}
	for _, bad := range []string{
		"1\n",                 // no LSN
		"x\t0/1000\treason\n", // no timeline number
		"0\t0/1000\treason\n", // timeline 0 does not exist
		"1\tnot-an-lsn\n",     // an LSN that cannot be read
	} {
		if _, err := ParseTimelineHistory(bad); err == nil {
			t.Errorf("%q: no error", bad)
		}
	}
}
