package mirror

// Composite primary keys: a table whose key is more than one column.
//
// The index keys every row by a rowKey, and for a composite key the rowKey is
// one string, built here: for each key column in primary-key order, the uvarint
// length of that column's canonical text, then the text itself.
//
//	(ab, c)  ->  02 'a' 'b' 01 'c'        (a, bc)  ->  01 'a' 02 'b' 'c'
//
// THE MEMBER TEXT is what keyFor gives a single-column key of that column's
// type: decimal digits for an integer column, the lowercase 36-byte form for a
// uuid, the bytes PostgreSQL prints for text, canonNumeric's spelling for a
// numeric. Each is a function of the VALUE, so one value gives one text whether
// it arrived from pgoutput, from a snapshot, or from a Parquet file.
//
// WHY NO TWO DISTINCT TUPLES SHARE A KEY. A tuple of one table always has the
// same number of members, n, fixed by KeyCols. The encoding reads back
// unambiguously: a uvarint, then exactly that many bytes, n times. So two
// encodings are equal only if the member texts are equal member by member; and
// member text is injective on values of its column (the identity for text, the
// canonical spelling for the others, as for a single-column key). The examples
// above differ although their concatenations are both "abc". A length prefix is
// what makes that so, and a separator would not: a member may contain any byte.
//
// SUPPORTED MEMBER TYPES are the ones a single-column key supports, and no
// more: every type the mirror stores, keyed by keyModeOf. An integer, a numeric
// and a uuid get their canonical forms; anything else is keyed by the text
// PostgreSQL prints, exactly as a single text key is. A member that is NULL
// cannot occur (a primary key column is NOT NULL), and if one does arrive it
// encodes as the empty text, which no other value of that column has.

import (
	"encoding/binary"
	"slices"
)

// composite reports whether the table's primary key has more than one column.
func (t *Table) composite() bool { return len(t.KeyCols) > 1 }

// isKeyCol reports whether column c is one of the primary-key columns.
func (t *Table) isKeyCol(c string) bool {
	if !t.composite() {
		return c == t.Key
	}
	return slices.Contains(t.KeyCols, c)
}

// rowKey is the key of a row given as its column values, as pgoutput, a
// snapshot or a Parquet read produces them. For a single-column key it is the
// same as keyOf on the one value.
func (t *Table) rowKey(r map[string]any) rowKey {
	if !t.composite() {
		return t.keyOf(r[t.Key])
	}
	var buf [96]byte
	b := buf[:0]
	for _, c := range t.KeyCols {
		b = appendKeyMember(b, t.Columns[c], r[c])
	}
	return rowKey{str: string(b)}
}

// keyOfParts is rowKey for the key's values given in KeyCols order, for a
// caller that has them by position rather than by name.
func (t *Table) keyOfParts(parts []any) rowKey {
	if !t.composite() {
		return t.keyOf(parts[0])
	}
	var buf [96]byte
	b := buf[:0]
	for i, c := range t.KeyCols {
		b = appendKeyMember(b, t.Columns[c], parts[i])
	}
	return rowKey{str: string(b)}
}

// appendKeyMember appends one member of a composite key: its length, then its
// canonical text.
func appendKeyMember(b []byte, pgType string, v any) []byte {
	s := keyFor(keyModeOf(pgType), v).String()
	b = binary.AppendUvarint(b, uint64(len(s)))
	return append(b, s...)
}

// keyDisplay renders a row's key for a diagnostic: the members, comma separated.
func (t *Table) keyDisplay(r map[string]any) string {
	if !t.composite() {
		return Render(r[t.Key])
	}
	var out []byte
	for i, c := range t.KeyCols {
		if i > 0 {
			out = append(out, ',')
		}
		out = append(out, Render(r[c])...)
	}
	return string(out)
}

// keyOfVals is the key of a row given as its text values, as a snapshot reads
// them: vals[ki] for a single-column key, and for a composite key the values at
// kis, which are the key columns' positions in KeyCols order.
func (t *Table) keyOfVals(vals []any, kis []int, ki int) rowKey {
	if !t.composite() {
		return t.keyOf(vals[ki])
	}
	var buf [96]byte
	b := buf[:0]
	for i, c := range t.KeyCols {
		b = appendKeyMember(b, t.Columns[c], vals[kis[i]])
	}
	return rowKey{str: string(b)}
}

// keyText is the key of a row as a message shows it: the one column's text, or
// the members' texts separated by commas.
func (t *Table) keyText(r map[string]any) string {
	if !t.composite() {
		return textOf(plainValue(r[t.Key]))
	}
	return t.keyDisplay(r)
}
