package ddl

import (
	"context"
	"errors"
	"fmt"

	"github.com/jackc/pgx/v5"
)

// ErrNoPrimaryKey is PrimaryKeyColumns' error for a table with no primary key.
var ErrNoPrimaryKey = errors.New("no primary key")

// ReplicaIdentity reads a table's replica identity: its relreplident kind ('d'
// default, 'f' full, 'i' using index, 'n' nothing) and, for 'i', the columns of
// the identity index in key order. It is what an UPDATE or DELETE carries as
// the old tuple, so it decides whether the mirror can find the row it changes.
func ReplicaIdentity(ctx context.Context, conn *pgx.Conn, schema, table string) (kind byte, cols []string, err error) {
	var k string
	if err := conn.QueryRow(ctx,
		`SELECT relreplident::text FROM pg_class
		  WHERE oid = format('%I.%I', $1::text, $2::text)::regclass`, schema, table).Scan(&k); err != nil {
		return 0, nil, err
	}
	if len(k) != 1 {
		return 0, nil, fmt.Errorf("relreplident of %s.%s is %q", schema, table, k)
	}
	if k != "i" {
		return k[0], nil, nil
	}
	rows, err := conn.Query(ctx, `
		SELECT a.attname
		  FROM pg_index i
		  CROSS JOIN LATERAL unnest(i.indkey::int2[]) WITH ORDINALITY AS k(attnum, pos)
		  JOIN pg_attribute a ON a.attrelid = i.indrelid AND a.attnum = k.attnum
		 WHERE i.indrelid = format('%I.%I', $1::text, $2::text)::regclass
		   AND i.indisreplident
		 ORDER BY k.pos`, schema, table)
	if err != nil {
		return 0, nil, err
	}
	defer rows.Close()
	for rows.Next() {
		var c string
		if err := rows.Scan(&c); err != nil {
			return 0, nil, err
		}
		cols = append(cols, c)
	}
	return 'i', cols, rows.Err()
}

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
		return nil, fmt.Errorf("%w; Quicksilver mirrors key-addressed tables only", ErrNoPrimaryKey)
	}
	return cols, nil
}
