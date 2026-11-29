// qs-verify compares a mirror on disk against the source table it claims to
// mirror, and reports MATCH or DIVERGED.
//
// This is an operational tool, not only a test one. Silent divergence is the
// failure mode a columnar mirror is most exposed to: the row counts stay
// plausible, queries keep answering, and nothing errors. Being able to ask
// "is this node telling the truth?" on demand is what makes the mirror safe to
// put in front of anyone.
//
//	qs-verify -dsn postgres://... -mirror /var/lib/postgresql/data/quicksilver \
//	          -table public.events
package main

import (
	"context"
	"flag"
	"fmt"
	"os"
	"strings"

	"github.com/jackc/pgx/v5"

	"github.com/howlerops/pg_quicksilver/go/internal/ddl"
	"github.com/howlerops/pg_quicksilver/go/internal/mirror"
	"github.com/howlerops/pg_quicksilver/go/internal/pgtext"
)

func main() {
	dsn := flag.String("dsn", "", "connection string for the source database")
	root := flag.String("mirror", "", "mirror root directory")
	table := flag.String("table", "", "qualified table name, e.g. public.events")
	limit := flag.Int("explain-limit", 2_000_000, "max rows to diagnose on divergence")
	flag.Parse()
	explainLimit = *limit
	if *dsn == "" || *root == "" || *table == "" {
		flag.Usage()
		os.Exit(2)
	}

	ctx := context.Background()
	schema, name, ok := strings.Cut(*table, ".")
	if !ok {
		fail("table must be schema.table")
	}

	// Pinned like every other connection: this one COMPARES the mirror's text
	// against freshly rendered text, so an unpinned verifier reports a
	// divergence whenever its own session disagrees about spelling.
	conn, err := pgx.Connect(ctx, pgtext.PinDSN(*dsn))
	if err != nil {
		fail("connect: %v", err)
	}
	defer conn.Close(ctx)

	cols, order, err := ddl.LiveColumns(ctx, conn, schema, name)
	if err != nil {
		fail("read columns: %v", err)
	}
	for c, typ := range cols {
		switch strings.ToLower(strings.TrimSpace(typ)) {
		case "boolean", "bool":
			boolCols[c] = true
		}
	}
	// The mirror is keyed by the table's primary key, in key order, the same
	// way the sidecar keys it. A table with no key is not one the mirror holds.
	keys, err := ddl.PrimaryKeyColumns(ctx, conn, schema, name)
	if err != nil {
		fail("primary key: %v", err)
	}
	t, err := mirror.NewKeyed(*root, schema, name, keys, cols, order)
	if err != nil {
		fail("open mirror: %v", err)
	}

	// Both sides stream. Materialising them was what got this tool OOM-killed
	// on a 5.7M-row mirror, and a verifier that dies at scale reports every
	// large mirror as broken.
	// ReadLiveWithRetry, not ForEachLive: compaction can swap the manifest
	// mid-read, and a reader that does not notice reports a fraction of the
	// table as the whole of it.
	var acc *mirror.Accumulator
	err = t.ReadLiveWithRetry(
		func() { acc = mirror.NewAccumulator(order) },
		func(r map[string]any) error {
			acc.Add(r)
			return nil
		})
	if err != nil {
		fail("read mirror: %v", err)
	}
	mc, mh := acc.Result()

	sacc := mirror.NewAccumulator(order)
	if err := eachSourceRow(ctx, conn, *table, order, func(r map[string]any) error {
		sacc.Add(r)
		return nil
	}); err != nil {
		fail("read source: %v", err)
	}
	sc, sh := sacc.Result()

	fmt.Printf("applied_lsn=%s\n", t.State.AppliedLSN)
	fmt.Printf("mirror %d rows (checksum %x)\n", mc, mh)
	fmt.Printf("source %d rows (checksum %x)\n", sc, sh)
	if mc == sc && mh == sh {
		fmt.Println("MATCH")
		return
	}
	fmt.Println("DIVERGED")
	if mc <= explainLimit && sc <= explainLimit {
		explain(ctx, conn, t, order)
	} else {
		fmt.Printf("  (%d rows is above the %d-row diagnostic limit; "+
			"re-run with -explain-limit to see which columns differ)\n",
			maxInt(mc, sc), explainLimit)
	}
	os.Exit(1)
}

// explain says WHICH rows and WHICH columns differ. "DIVERGED" on its own sends
// whoever reads it back to guessing, and the two failure modes it has to
// separate — a lagging mirror and a wrong one — look identical without this.
func explain(ctx context.Context, conn *pgx.Conn, t *mirror.Table, order []string) {
	// Rows are matched by their key, the primary key's members rendered as the
	// comparison renders them, so a mirror row and a source row with one key
	// meet whatever their Go types.
	keys := t.KeyCols
	key := strings.Join(keys, ",")
	keyOf := func(r map[string]any) string {
		parts := make([]string, len(keys))
		for i, c := range keys {
			parts[i] = mirror.Render(r[c])
		}
		return strings.Join(parts, "\x00")
	}
	m := map[string]map[string]any{}
	_ = t.ReadLiveWithRetry(
		func() { m = map[string]map[string]any{} },
		func(r map[string]any) error {
			m[keyOf(r)] = r
			return nil
		})
	s := map[string]map[string]any{}
	_ = eachSourceRow(ctx, conn, t.Qualified, order, func(r map[string]any) error {
		s[keyOf(r)] = r
		return nil
	})

	var onlyMirror, onlySource, differing []string
	for k := range s {
		if _, ok := m[k]; !ok {
			onlySource = append(onlySource, k)
		}
	}
	for k := range m {
		if _, ok := s[k]; !ok {
			onlyMirror = append(onlyMirror, k)
		}
	}
	colDiff := map[string]int{}
	for k, sr := range s {
		mr, ok := m[k]
		if !ok {
			continue
		}
		var cols []string
		for _, c := range order {
			if mirror.Render(sr[c]) != mirror.Render(mr[c]) {
				cols = append(cols, c)
				colDiff[c]++
			}
		}
		if len(cols) > 0 && len(differing) < 5 {
			differing = append(differing, fmt.Sprintf("%s=%s differs in %s",
				key, strings.ReplaceAll(k, "\x00", ","), strings.Join(cols, ",")))
		}
	}

	fmt.Printf("  rows only in source: %d, only in mirror: %d\n",
		len(onlySource), len(onlyMirror))
	if len(colDiff) > 0 {
		fmt.Println("  differing columns (count of rows):")
		for _, c := range order {
			if colDiff[c] > 0 {
				fmt.Printf("    %-20s %d\n", c, colDiff[c])
			}
		}
	}
	for _, d := range differing {
		fmt.Println("  " + d)
	}
	for i, k := range onlySource {
		if i >= 3 {
			break
		}
		fmt.Printf("  missing from mirror: %s=%s\n", key, strings.ReplaceAll(k, "\x00", ","))
	}
}

// explainLimit bounds the diagnostic, which unlike the checksum has to hold
// both sides in memory to compare them row by row.
var explainLimit = 2_000_000

func maxInt(a, b int) int {
	if a > b {
		return a
	}
	return b
}

// boolCols is the table's boolean columns, for eachSourceRow.
var boolCols = map[string]bool{}

func eachSourceRow(ctx context.Context, conn *pgx.Conn, qualified string,
	order []string, fn func(map[string]any) error,
) error {
	// As the type's output function prints it — the text pgoutput sends and
	// the mirror was built from — not as `col::text`, which pads, strips and
	// suffixes differently for char(n), inet and others (mirror.SourceRows).
	return mirror.SourceRows(ctx, conn, qualified, order, func(vals []any) error {
		m := make(map[string]any, len(order))
		for i, c := range order {
			m[c] = vals[i]
			// The one type whose output text the mirror does not hold as text
			// or as something that prints the same: a boolean prints t, and
			// the mirror's bool renders as true.
			if s, ok := vals[i].(string); ok && boolCols[c] {
				m[c] = s == "t"
			}
		}
		return fn(m)
	})
}

func fail(format string, args ...any) {
	fmt.Fprintf(os.Stderr, "error: "+format+"\n", args...)
	os.Exit(2)
}
