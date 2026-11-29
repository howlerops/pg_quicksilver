package ddl

import (
	"context"
	"fmt"

	"github.com/jackc/pgx/v5"
)

// primaryKeyColumns returns the primary key the mirror needs as its upsert key,
// in primary-key order: one column, or several for a composite key. A table
// without one is refused rather than guessed at: the mirror is a key-addressed
// store, and a wrong key produces a mirror that merges unrelated rows.
//
// The order is the key's own (indkey), not the table's column order, which is
// why it is read from pg_index.indkey and not from pg_attribute alone.
func PrimaryKeyColumns(ctx context.Context, conn *pgx.Conn, schema, table string) ([]string, error) {
	rows, err := conn.Query(ctx, `
		SELECT a.attname
		  FROM pg_index i
		  CROSS JOIN LATERAL unnest(i.indkey::int2[]) WITH ORDINALITY AS k(attnum, pos)
		  JOIN pg_attribute a ON a.attrelid = i.indrelid AND a.attnum = k.attnum
		 WHERE i.indrelid = format('%I.%I', $1::text, $2::text)::regclass
		   AND i.indisprimary
		 ORDER BY k.pos`, schema, table)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	var cols []string
	for rows.Next() {
		var c string
		if err := rows.Scan(&c); err != nil {
			return nil, err
		}
		cols = append(cols, c)
	}
	if err := rows.Err(); err != nil {
		return nil, err
	}
	if len(cols) == 0 {
		return nil, fmt.Errorf("no primary key; Quicksilver mirrors key-addressed tables only")
	}
	return cols, nil
}
