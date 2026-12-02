package changestream

// Timelines: which history a position belongs to.
//
// An LSN names a byte of WAL, and after a promotion two different servers can
// hold different bytes at the same LSN. The standby that is promoted starts a
// new timeline at the point where it stopped receiving WAL from the old primary
// (the fork). Everything below the fork is common to both histories; everything
// above it belongs to one of them. A mirror that decoded transactions from the
// old primary above the fork holds changes that the new primary never made, and
// the LSN alone cannot tell it so.
//
// The server says where each fork is. TIMELINE_HISTORY <tli> returns the
// .history file of the timeline the server is on: one line per ancestor,
// saying where that ancestor ended.

import (
	"context"
	"fmt"
	"strconv"
	"strings"

	"github.com/jackc/pglogrepl"
)

// TimelineFork is one ancestor of the server's current timeline: timeline TLI
// ended at LSN End, when the server switched to its successor.
type TimelineFork struct {
	TLI uint32
	End uint64
}

// ParseTimelineHistory parses the contents of a timeline history file. Each
// line is "<timeline>\t<end LSN>\t<reason>"; the reason is not used. Blank lines
// and lines starting with # are skipped.
func ParseTimelineHistory(content string) ([]TimelineFork, error) {
	var out []TimelineFork
	for _, line := range strings.Split(content, "\n") {
		line = strings.TrimSpace(line)
		if line == "" || strings.HasPrefix(line, "#") {
			continue
		}
		f := strings.Fields(line)
		if len(f) < 2 {
			return nil, fmt.Errorf("timeline history line %q: want a timeline and an LSN", line)
		}
		tli, err := strconv.ParseUint(f[0], 10, 32)
		if err != nil || tli == 0 {
			return nil, fmt.Errorf("timeline history line %q: %q is not a timeline", line, f[0])
		}
		end := ParseLSN(f[1])
		if end == 0 {
			return nil, fmt.Errorf("timeline history line %q: %q is not an LSN", line, f[1])
		}
		out = append(out, TimelineFork{TLI: uint32(tli), End: end})
	}
	return out, nil
}

// Timeline reports the timeline the server this stream is connected to is on,
// and the forks in its history. Timeline 1 has no history, so none is asked for.
//
// The answer belongs to the connection, not to the server: a walsender does not
// change timeline under an open stream, so the timeline a stream decodes on is
// the one it reports here, from the same connection.
func (s *Streaming) Timeline(ctx context.Context) (uint32, []TimelineFork, error) {
	sys, err := pglogrepl.IdentifySystem(ctx, s.conn)
	if err != nil {
		return 0, nil, fmt.Errorf("IDENTIFY_SYSTEM: %w", err)
	}
	if sys.Timeline < 1 {
		return 0, nil, fmt.Errorf("IDENTIFY_SYSTEM reported timeline %d", sys.Timeline)
	}
	cur := uint32(sys.Timeline)
	if cur == 1 {
		return cur, nil, nil
	}
	h, err := pglogrepl.TimelineHistory(ctx, s.conn, sys.Timeline)
	if err != nil {
		return 0, nil, fmt.Errorf("TIMELINE_HISTORY %d: %w", sys.Timeline, err)
	}
	forks, err := ParseTimelineHistory(string(h.Content))
	if err != nil {
		return 0, nil, err
	}
	return cur, forks, nil
}
