// This program is copyright 2026 Percona LLC and/or its affiliates.
//
// THIS PROGRAM IS PROVIDED "AS IS" AND WITHOUT ANY EXPRESS OR IMPLIED
// WARRANTIES, INCLUDING, WITHOUT LIMITATION, THE IMPLIED WARRANTIES OF
// MERCHANTABILITY AND FITNESS FOR A PARTICULAR PURPOSE.
//
// This program is free software; you can redistribute it and/or modify it under
// the terms of the GNU General Public License as published by the Free Software
// Foundation, version 2.
//
// You should have received a copy of the GNU General Public License, version 2
// along with this program; if not, see <https://www.gnu.org/licenses/>.

package backfill

import (
	"context"
	"database/sql"
	"encoding/hex"
	"errors"
	"fmt"
	"os"
	"regexp"
	"sort"
	"strconv"
	"strings"
	"time"
	"unicode/utf8"
)

// Value is a column value as mysqlbinlog -vv prints it: Null, a quoted string (Kind 's', Bytes), b'...' (Kind 'b',
// Text: the bits), or a number (Kind 'n', Text, and Unsigned: the value in parentheses for negative numbers).
type Value struct {
	Null     bool
	Kind     byte
	Bytes    []byte
	Text     string
	Unsigned string
}

func (v Value) key() string {
	if v.Null {
		return "\x00N"
	}
	return string(v.Kind) + "\x00" + string(v.Bytes) + "\x00" + v.Text + "\x00" + v.Unsigned
}

func (v Value) equal(w Value) bool { return v.key() == w.key() }

var (
	reValueLine = regexp.MustCompile(`^###\s+@(\d+)=(.*)$`)
	reUnsigned  = regexp.MustCompile(`^(-?[0-9.eE+-]+) \((\d+)\)`)
	reNumber    = regexp.MustCompile(`^-?\d+(\.\d+)?([eE][+-]?\d+)?$`)
	reHex2      = regexp.MustCompile(`^[0-9a-fA-F]{2}`)
	escapes     = map[byte]byte{'n': '\n', 't': '\t', 'r': '\r', '0': 0, 'b': '\b', 'Z': 0x1a}
)

// ParseValue reads a value as mysqlbinlog -vv prints it.
func ParseValue(text string) (Value, error) {
	switch {
	case strings.HasPrefix(text, "NULL"):
		return Value{Null: true}, nil
	case strings.HasPrefix(text, "'"):
		var out []byte
		for i := 1; i < len(text); {
			c := text[i]
			if c == '\\' && i+1 < len(text) {
				next := text[i+1]
				if next == 'x' && reHex2.MatchString(text[min(i+2, len(text)):]) {
					b, _ := strconv.ParseUint(text[i+2:i+4], 16, 8)
					out = append(out, byte(b))
					i += 4
					continue
				}
				if e, ok := escapes[next]; ok {
					out = append(out, e)
				} else {
					out = append(out, next)
				}
				i += 2
				continue
			}
			if c == '\'' {
				return Value{Kind: 's', Bytes: out}, nil
			}
			out = append(out, c)
			i++
		}
		return Value{}, errors.New("unterminated string")
	case strings.HasPrefix(text, "b'"):
		end := strings.IndexByte(text[2:], '\'')
		if end < 0 {
			return Value{}, errors.New("unterminated bits")
		}
		return Value{Kind: 'b', Text: text[2 : 2+end]}, nil
	}
	if m := reUnsigned.FindStringSubmatch(text); m != nil {
		return Value{Kind: 'n', Text: m[1], Unsigned: m[2]}, nil
	}
	f := strings.Fields(text)
	if len(f) == 0 {
		return Value{}, errors.New("empty value")
	}
	return Value{Kind: 'n', Text: f[0]}, nil
}

// Image is a row image: ordinal -> value.
type Image map[int]Value

// RowEvent is one row change, or with Kind 'B' / 'C' the beginning or the commit of a transaction.
type RowEvent struct {
	Kind          byte
	Table         string
	Before, After Image
}

// RowEvents reads row changes from mysqlbinlog -vv output; call Line for every line, then Flush.
type RowEvents struct {
	transactions bool
	event        *RowEvent
	section      Image
	emit         func(RowEvent) error
}

// NewRowEvents calls emit for every row change (and, with transactions, every BEGIN and COMMIT).
func NewRowEvents(transactions bool, emit func(RowEvent) error) *RowEvents {
	return &RowEvents{transactions: transactions, emit: emit}
}

// Line reads one line.
func (r *RowEvents) Line(line string) error {
	var m []string
	if strings.HasPrefix(line, "### ") {
		m = RowLine.FindStringSubmatch(line)
	}
	if m != nil || !strings.HasPrefix(line, "###") {
		if err := r.Flush(); err != nil {
			return err
		}
		if m != nil {
			kind := m[1][0]
			r.event = &RowEvent{Kind: kind, Table: strings.ReplaceAll(m[2], "`", ""), Before: Image{}, After: Image{}}
			r.section = r.event.Before
			if kind == Insert {
				r.section = r.event.After
			}
			return nil
		}
		if r.transactions {
			text := strings.TrimSpace(line)
			if text == "BEGIN" {
				return r.emit(RowEvent{Kind: 'B'})
			}
			if strings.HasPrefix(text, "COMMIT/*!*/;") || text == "COMMIT" {
				return r.emit(RowEvent{Kind: 'C'})
			}
		}
		return nil
	}
	if r.event == nil {
		return nil
	}
	switch strings.TrimSpace(line[3:]) {
	case "WHERE":
		r.section = r.event.Before
	case "SET":
		r.section = r.event.After
	default:
		if vm := reValueLine.FindStringSubmatch(line); vm != nil {
			n, _ := strconv.Atoi(vm[1])
			v, err := ParseValue(vm[2])
			if err != nil {
				return fmt.Errorf("%w in %q", err, line)
			}
			r.section[n] = v
		}
	}
	return nil
}

// Flush emits the row change being read.
func (r *RowEvents) Flush() error {
	if r.event == nil {
		return nil
	}
	ev := *r.event
	r.event = nil
	return r.emit(ev)
}

// Column is a target column: name, DATA_TYPE, unsigned, character set ("binary" for binary types), octet length,
// and the members of an ENUM or SET.
type Column struct {
	Name     string
	Type     string
	Unsigned bool
	Charset  string
	Octets   int
	Members  []string
}

// TableSchema is the columns and key of a target table.
type TableSchema struct {
	Table   string
	Columns map[int]Column
	Key     []int // ordinals of the primary key (or a unique NOT NULL key); nil when there is none
	SQL     string
}

// QuoteName quotes an identifier.
func QuoteName(n string) string { return "`" + strings.ReplaceAll(n, "`", "``") + "`" }

// EnumMembers reads enum('a','b') or set(...) from COLUMN_TYPE.
func EnumMembers(columnType string) []string {
	var out []string
	for _, m := range regexp.MustCompile(`'((?:[^']|'')*)'`).FindAllStringSubmatch(columnType, -1) {
		out = append(out, strings.ReplaceAll(m[1], "''", "'"))
	}
	return out
}

// LoadSchema reads the columns and key of a table; nil when it is not there.
func LoadSchema(ctx context.Context, db *sql.DB, table string) (*TableSchema, error) {
	d, n, _ := strings.Cut(table, ".")
	rows, err := queryRows(ctx, db, "SELECT ORDINAL_POSITION, COLUMN_NAME, DATA_TYPE, COLUMN_TYPE LIKE '%unsigned%', "+
		"IFNULL(CHARACTER_SET_NAME, 'binary'), IFNULL(CHARACTER_OCTET_LENGTH, 0), IS_NULLABLE, COLUMN_TYPE "+
		"FROM information_schema.COLUMNS WHERE TABLE_SCHEMA = "+hexLiteral(d)+" AND TABLE_NAME = "+hexLiteral(n)+
		" ORDER BY ORDINAL_POSITION")
	if err != nil {
		return nil, err
	}
	if len(rows) == 0 {
		return nil, nil
	}
	s := &TableSchema{Table: table, Columns: map[int]Column{}, SQL: QuoteName(d) + "." + QuoteName(n)}
	nullable, byName := map[string]bool{}, map[string]int{}
	for _, r := range rows {
		ord, _ := strconv.Atoi(r[0])
		octets, _ := strconv.Atoi(r[5])
		c := Column{Name: r[1], Type: strings.ToLower(r[2]), Unsigned: r[3] == "1", Charset: r[4], Octets: octets}
		if c.Type == "enum" || c.Type == "set" {
			c.Members = EnumMembers(r[7])
		}
		s.Columns[ord] = c
		nullable[r[1]] = r[6] == "YES"
		byName[r[1]] = ord
	}
	keys, err := queryRows(ctx, db, "SELECT INDEX_NAME, COLUMN_NAME FROM information_schema.STATISTICS "+
		"WHERE TABLE_SCHEMA = "+hexLiteral(d)+" AND TABLE_NAME = "+hexLiteral(n)+" AND NON_UNIQUE = 0 "+
		"ORDER BY INDEX_NAME = 'PRIMARY' DESC, INDEX_NAME, SEQ_IN_INDEX")
	if err != nil {
		return nil, err
	}
	var order []string
	indexes := map[string][]string{}
	for _, k := range keys {
		if _, ok := indexes[k[0]]; !ok {
			order = append(order, k[0])
		}
		indexes[k[0]] = append(indexes[k[0]], k[1])
	}
	for _, idx := range order {
		cols := indexes[idx]
		usable := true
		for _, c := range cols {
			if _, ok := byName[c]; !ok || (idx != "PRIMARY" && nullable[c]) {
				usable = false
			}
		}
		if usable {
			for _, c := range cols {
				s.Key = append(s.Key, byName[c])
			}
			break
		}
	}
	return s, nil
}

var (
	intTypes    = set("tinyint", "smallint", "mediumint", "int", "integer", "bigint")
	textTypes   = set("char", "varchar", "tinytext", "text", "mediumtext", "longtext")
	binaryTypes = set("binary", "varbinary", "tinyblob", "blob", "mediumblob", "longblob")
)

func number(v Value, unsigned bool) (string, error) {
	token := v.Text
	if unsigned && v.Unsigned != "" {
		token = v.Unsigned
	}
	if !reNumber.MatchString(token) {
		return "", fmt.Errorf("not a number: %s", token)
	}
	return token, nil
}

func sqlText(b []byte) string {
	return "'" + strings.ReplaceAll(strings.ReplaceAll(string(b), `\`, `\\`), "'", "''") + "'"
}

// MatchCondition is a SQL condition that is true when the column holds the value as the binlog printed it; "" when
// the value cannot be compared.
func MatchCondition(c Column, v Value) (string, error) {
	col := QuoteName(c.Name)
	if v.Null {
		return col + " IS NULL", nil
	}
	switch {
	case intTypes[c.Type] || c.Type == "decimal" || c.Type == "year":
		if v.Kind != 'n' {
			return "", nil
		}
		n, err := number(v, c.Unsigned && intTypes[c.Type])
		return col + " <=> " + n, err
	case c.Type == "float" || c.Type == "double":
		if v.Kind != 'n' {
			return "", nil
		}
		n, err := number(v, false)
		tol := "1e-12"
		if c.Type == "float" {
			tol = "1e-5"
		}
		return fmt.Sprintf("(%s IS NOT NULL AND ABS(%s - %s) <= %s * GREATEST(1, ABS(%s)))", col, col, n, tol, n), err
	case c.Type == "timestamp":
		if v.Kind != 'n' {
			return "", nil
		}
		n, err := number(v, false)
		return col + " <=> FROM_UNIXTIME(" + n + ")", err
	case c.Type == "date" && v.Kind == 's':
		return col + " <=> " + sqlText([]byte(strings.ReplaceAll(string(v.Bytes), ":", "-"))), nil
	case (c.Type == "datetime" || c.Type == "time") && v.Kind == 's':
		return col + " <=> " + sqlText(v.Bytes), nil
	case c.Type == "enum" && v.Kind == 'n':
		n, err := number(v, false)
		return col + " + 0 <=> " + n, err
	case c.Type == "set" && v.Kind == 'b':
		return col + " + 0 <=> b'" + v.Text + "' + 0", nil
	case c.Type == "bit" && v.Kind == 'b':
		return col + " <=> b'" + v.Text + "'", nil
	case c.Type == "json" && v.Kind == 's':
		return fmt.Sprintf("%s <=> CAST(CONVERT(X'%x' USING utf8mb4) AS JSON)", col, v.Bytes), nil
	case v.Kind == 's':
		if c.Type == "binary" { // stored padded with 0x00, logged without the padding
			return fmt.Sprintf("TRIM(TRAILING 0x00 FROM CAST(%s AS BINARY)) <=> TRIM(TRAILING 0x00 FROM X'%x')", col, v.Bytes), nil
		}
		return fmt.Sprintf("CAST(%s AS BINARY) <=> X'%x'", col, v.Bytes), nil
	}
	return "", nil
}

// KeyCondition is MatchCondition written so that an index on the column can be used.
func KeyCondition(c Column, v Value) (string, error) {
	if !v.Null && v.Kind == 's' && (textTypes[c.Type] || binaryTypes[c.Type]) {
		raw := v.Bytes
		if c.Type == "binary" && c.Octets > len(raw) {
			raw = append(append([]byte{}, raw...), make([]byte, c.Octets-len(raw))...)
		}
		intro := "_binary"
		if c.Charset != "binary" {
			intro = "_" + c.Charset
		}
		return fmt.Sprintf("%s = %s X'%x'", QuoteName(c.Name), intro, raw), nil
	}
	cond, err := MatchCondition(c, v)
	if err == nil && cond != "" && !v.Null {
		cond = strings.Replace(cond, " <=> ", " = ", 1) // key columns are NOT NULL
	}
	return cond, err
}

// ShowValue gives a value in readable form.
func ShowValue(v Value) string {
	switch {
	case v.Null:
		return "NULL"
	case v.Kind == 's':
		return "'" + strings.ToValidUTF8(string(v.Bytes), "?") + "'"
	case v.Kind == 'b':
		return "b'" + v.Text + "'"
	case v.Unsigned != "":
		return v.Unsigned
	}
	return v.Text
}

// RowState is what a row must be: Absent, or present with Values.
type RowState struct {
	What   string // final: present, absent; initial: present, absent, insert
	Values Image
}

// tableRows are the rows of one table, in first-seen key order.
type tableRows struct {
	order []string
	keys  map[string][]Value
	rows  map[string]*RowState
}

func newTableRows() *tableRows {
	return &tableRows{keys: map[string][]Value{}, rows: map[string]*RowState{}}
}

func keyString(k []Value) string {
	var b strings.Builder
	for _, v := range k {
		b.WriteString(v.key())
		b.WriteByte(0x1f)
	}
	return b.String()
}

func (t *tableRows) get(k []Value) (*RowState, bool) {
	r, ok := t.rows[keyString(k)]
	return r, ok
}

func (t *tableRows) set(k []Value, r *RowState, moveToEnd bool) {
	ks := keyString(k)
	if _, ok := t.rows[ks]; !ok {
		t.order = append(t.order, ks)
	} else if moveToEnd {
		for i, x := range t.order {
			if x == ks {
				t.order = append(t.order[:i], t.order[i+1:]...)
				break
			}
		}
		t.order = append(t.order, ks)
	}
	t.keys[ks] = k
	t.rows[ks] = r
}

func merge(images ...Image) Image {
	out := Image{}
	for _, im := range images {
		for k, v := range im {
			out[k] = v
		}
	}
	return out
}

func keyOf(s *TableSchema, im Image) ([]Value, bool) {
	k := make([]Value, len(s.Key))
	for i, o := range s.Key {
		v, ok := im[o]
		if !ok {
			return nil, false
		}
		k[i] = v
	}
	return k, true
}

// RowsOptions are what verify, conflicts and to-sql read.
type RowsOptions struct {
	Range            *Range
	Include, Exclude []string
	Show, BatchRows  int
	Output           string
}

// expectedRows works out, for every row the changes touched, its final state (or with initial, the state the
// first change expects on the target: the before image of an update or delete, "absent" for the new key of an
// update that changes the key, or "insert": the row must not exist yet).
func expectedRows(ctx context.Context, env Env, t Target, o RowsOptions, initial bool) (map[string]*tableRows,
	map[string]*TableSchema, *Counter, int, error) {
	include, err := ReadTableList(o.Include)
	if err != nil {
		return nil, nil, nil, 0, err
	}
	exclude, err := ReadTableList(o.Exclude)
	if err != nil {
		return nil, nil, nil, 0, err
	}
	m := NewTableMatcher(include, exclude)
	schemas := map[string]*TableSchema{}
	expected := map[string]*tableRows{}
	notes := NewCounter()
	noteText := map[string]string{}
	events := 0
	setNote := func(table, text string) {
		if notes.Get(table) == 0 {
			notes.Add(table, 1)
			noteText[table] = text
		}
		delete(expected, table)
	}
	reader := NewRowEvents(false, func(ev RowEvent) error {
		if !m.Match(ev.Table) || notes.Get(ev.Table) > 0 {
			return nil
		}
		s, loaded := schemas[ev.Table]
		if !loaded {
			var err error
			if s, err = LoadSchema(ctx, t.DB, ev.Table); err != nil {
				return fmt.Errorf("cannot read the target's schema: %w", err)
			}
			schemas[ev.Table] = s
			if s == nil {
				setNote(ev.Table, "not on the target")
				return nil
			}
			if s.Key == nil {
				setNote(ev.Table, "no primary key or unique NOT NULL key: not verified")
				return nil
			}
		}
		width := 0
		for _, im := range []Image{ev.Before, ev.After} {
			for o := range im {
				width = max(width, o)
			}
		}
		if width > len(s.Columns) {
			setNote(ev.Table, fmt.Sprintf("the binlog has %d columns, the target %d: not verified", width, len(s.Columns)))
			return nil
		}
		image := ev.Before
		if ev.Kind == Insert {
			image = ev.After
		}
		key, ok := keyOf(s, image)
		if !ok {
			setNote(ev.Table, "the row images lack key columns: not verified")
			return nil
		}
		events++
		rows := expected[ev.Table]
		if rows == nil {
			rows = newTableRows()
			expected[ev.Table] = rows
		}
		if initial {
			if _, seen := rows.get(key); !seen {
				if ev.Kind == Insert {
					rows.set(key, &RowState{What: "insert", Values: merge(ev.After)}, false)
				} else {
					rows.set(key, &RowState{What: "present", Values: merge(ev.Before)}, false)
				}
			}
			if ev.Kind == Update {
				newKey, _ := keyOf(s, merge(ev.Before, ev.After))
				if keyString(newKey) != keyString(key) {
					if _, seen := rows.get(newKey); !seen {
						rows.set(newKey, &RowState{What: "absent"}, false)
					}
				}
			}
			return nil
		}
		switch ev.Kind {
		case Insert:
			rows.set(key, &RowState{What: "present", Values: merge(ev.After)}, false)
		case Delete:
			rows.set(key, &RowState{What: "absent"}, false)
		default:
			var prev Image
			if r, ok := rows.get(key); ok && r.What == "present" {
				prev = r.Values
			}
			nv := merge(prev, ev.Before, ev.After)
			newKey, _ := keyOf(s, nv)
			if keyString(newKey) != keyString(key) {
				rows.set(key, &RowState{What: "absent"}, false)
				rows.set(newKey, &RowState{What: "present", Values: nv}, true)
			} else {
				rows.set(key, &RowState{What: "present", Values: nv}, false)
			}
		}
		return nil
	})
	err = o.Range.DecodedLines(ctx, env, reader.Line)
	if err == nil {
		err = reader.Flush()
	}
	finalNotes := NewCounter() // "table\tnote", sorted by table
	for _, tbl := range sortedKeys(noteText) {
		finalNotes.Add(tbl+"\t"+noteText[tbl], 1)
	}
	return expected, schemas, finalNotes, events, err
}

// checkBatches builds SELECTs of up to batchRows rows. Each result row is (n, outcome): "=" (the row matches),
// "=1,3" (the ordinals that differ), "MISSING" (no row with the key) for rows that must be present; "=" or
// "EXTRA" for rows that must be absent.
func checkBatches(s *TableSchema, rows *tableRows, batchRows int, fn func(keys []string, query string) error) error {
	var parts, keys []string
	size := 0
	for _, ks := range rows.order {
		r := rows.rows[ks]
		var where []string
		for i, o := range s.Key {
			cond, err := KeyCondition(s.Columns[o], rows.keys[ks][i])
			if err != nil {
				return err
			}
			where = append(where, cond)
		}
		w := strings.Join(where, " AND ")
		n := len(parts)
		var part string
		if r.What == "absent" {
			part = fmt.Sprintf("SELECT %d, IF(EXISTS(SELECT 1 FROM %s WHERE %s), 'EXTRA', '=')", n, s.SQL, w)
		} else {
			var checks []string
			ords := make([]int, 0, len(r.Values))
			for o := range r.Values {
				ords = append(ords, o)
			}
			sort.Ints(ords)
			for _, o := range ords {
				cond, err := MatchCondition(s.Columns[o], r.Values[o])
				if err != nil {
					return err
				}
				if cond != "" {
					checks = append(checks, fmt.Sprintf("IF(%s, NULL, '%d')", cond, o))
				}
			}
			diff := "''"
			if len(checks) > 0 {
				diff = "CONCAT_WS(',', " + strings.Join(checks, ", ") + ")"
			}
			part = fmt.Sprintf("SELECT %d, IFNULL((SELECT CONCAT('=', %s) FROM %s WHERE %s LIMIT 1), 'MISSING')", n, diff, s.SQL, w)
		}
		parts = append(parts, part)
		keys = append(keys, ks)
		size += len(part)
		if len(parts) >= batchRows || size >= 4<<20 {
			if err := fn(keys, strings.Join(parts, " UNION ALL\n")); err != nil {
				return err
			}
			parts, keys, size = nil, nil, 0
		}
	}
	if len(parts) > 0 {
		return fn(keys, strings.Join(parts, " UNION ALL\n"))
	}
	return nil
}

// readOnlySession opens a session that can only read, in UTC.
func readOnlySession(ctx context.Context, db *sql.DB) (*sql.Conn, error) {
	conn, err := db.Conn(ctx)
	if err != nil {
		return nil, err
	}
	for _, q := range []string{"SET SESSION TRANSACTION READ ONLY", "SET SESSION time_zone = '+00:00'"} {
		if _, err := conn.ExecContext(ctx, q); err != nil {
			conn.Close()
			return nil, err
		}
	}
	return conn, nil
}

func describeTarget(ctx context.Context, db *sql.DB) (string, error) {
	row, err := queryRow(ctx, db, "SELECT @@hostname, @@port, @@server_id, @@version")
	if err != nil {
		return "", fmt.Errorf("cannot connect to the target: %w", err)
	}
	return fmt.Sprintf("target: %s:%s  server_id %s  version %s", row[0], row[1], row[2], row[3]), nil
}

func showKey(s *TableSchema, key []Value) string {
	var parts []string
	for i, o := range s.Key {
		parts = append(parts, s.Columns[o].Name+"="+ShowValue(key[i]))
	}
	return strings.Join(parts, ", ")
}

func columnNames(s *TableSchema, outcome string) string {
	var names []string
	for _, o := range strings.Split(strings.TrimPrefix(outcome, "="), ",") {
		if n, err := strconv.Atoi(o); err == nil {
			names = append(names, s.Columns[n].Name)
		}
	}
	return strings.Join(names, ", ")
}

func writeReport(o RowsOptions, text string, details []string, show int, title string) error {
	if o.Output == "" {
		return nil
	}
	if len(details) > show {
		text += "\n" + title + "\n  " + strings.Join(details, "\n  ") + "\n"
	}
	return os.WriteFile(o.Output, []byte(text), 0o644)
}

func noteLines(notes *Counter) []string {
	var out []string
	for _, k := range notes.Keys() {
		table, note, _ := strings.Cut(k, "\t")
		out = append(out, fmt.Sprintf("%-55s %s", table, note))
	}
	return out
}

// Verify checks that the target holds the final state of every row the changes touched. Exit code: 0 all match,
// 1 differences, 3 some tables could not be verified.
func Verify(ctx context.Context, env Env, t Target, o RowsOptions) (int, error) {
	head, err := describeTarget(ctx, t.DB)
	if err != nil {
		return 0, err
	}
	env.note("reading the row changes (mysqlbinlog -vv)")
	expected, schemas, notes, events, err := expectedRows(ctx, env, t, o, false)
	if err != nil {
		return 0, err
	}
	started := time.Now()
	conn, err := readOnlySession(ctx, t.DB)
	if err != nil {
		return 0, err
	}
	defer conn.Close()
	type count struct{ rows, ok, missing, extra, different int }
	per := map[string]*count{}
	var total count
	var details []string
	for _, table := range sortedKeys(expected) {
		s, rows := schemas[table], expected[table]
		c := &count{rows: len(rows.order)}
		err := checkBatches(s, rows, o.BatchRows, func(keys []string, query string) error {
			result, err := queryRows(ctx, conn, query)
			if err != nil {
				return fmt.Errorf("%s: the check query failed: %w", table, err)
			}
			for _, r := range result {
				n, _ := strconv.Atoi(r[0])
				key, outcome := rows.keys[keys[n]], r[1]
				shown := showKey(s, key)
				switch {
				case outcome == "=":
					c.ok++
				case outcome == "MISSING":
					c.missing++
					details = append(details, fmt.Sprintf("MISSING    %s  %s  (the binlogs leave it in place; the target lacks it)", table, shown))
				case outcome == "EXTRA":
					c.extra++
					details = append(details, fmt.Sprintf("EXTRA      %s  %s  (the binlogs delete it; the target still has it)", table, shown))
				default:
					c.different++
					details = append(details, fmt.Sprintf("DIFFERENT  %s  %s  columns: %s", table, shown, columnNames(s, outcome)))
				}
			}
			return nil
		})
		if err != nil {
			return 0, err
		}
		per[table] = c
		total.rows, total.ok, total.missing = total.rows+c.rows, total.ok+c.ok, total.missing+c.missing
		total.extra, total.different = total.extra+c.extra, total.different+c.different
	}
	lines := []string{
		fmt.Sprintf("pt-binlog-backfill verify  %s UTC  (read-only)", time.Now().UTC().Format("2006-01-02 15:04:05")),
		head,
		fmt.Sprintf("row changes read: %d; rows checked: %d; time %.0fs", events, total.rows, time.Since(started).Seconds()),
		"",
		fmt.Sprintf("%-55s %9s %9s %9s %9s %9s", "TABLE", "ROWS", "OK", "MISSING", "EXTRA", "DIFFERENT"),
	}
	for _, table := range sortedKeys(per) {
		c := per[table]
		lines = append(lines, fmt.Sprintf("%-55s %9d %9d %9d %9d %9d", table, c.rows, c.ok, c.missing, c.extra, c.different))
	}
	lines = append(lines, fmt.Sprintf("%-55s %9d %9d %9d %9d %9d", "TOTAL", total.rows, total.ok, total.missing, total.extra, total.different))
	lines = append(lines, noteLines(notes)...)
	bad := total.missing + total.extra + total.different
	lines = append(lines, "")
	switch {
	case bad > 0:
		lines = append(lines, fmt.Sprintf("%d rows differ from the final state in the binlogs:", bad))
		for i, d := range details {
			if i == o.Show {
				lines = append(lines, fmt.Sprintf("  ... %d more", len(details)-o.Show))
				break
			}
			lines = append(lines, "  "+d)
		}
		lines = append(lines, "Rows changed on the target after the replay (by the application) differ too: check those "+
			"before fixing anything.")
	case total.rows > 0:
		lines = append(lines, "every row the binlogs touched matches its final state in the binlogs")
	default:
		lines = append(lines, "no row to check: no row change of the chosen tables in the range")
	}
	if len(notes.Keys()) > 0 {
		lines = append(lines, fmt.Sprintf("WARNING: %d tables were not verified (see above)", len(notes.Keys())))
	}
	text := strings.Join(lines, "\n") + "\n"
	env.printf("%s", text)
	if err := writeReport(o, text, details, o.Show, "all differences:"); err != nil {
		return 0, err
	}
	switch {
	case bad > 0:
		return 1, nil
	case len(notes.Keys()) > 0:
		return 3, nil
	}
	return 0, nil
}

// Conflicts checks, before applying, that the target is in the state the first change of every row expects.
// Exit code: 0 no conflict, 1 conflicts, 3 some tables could not be checked.
func Conflicts(ctx context.Context, env Env, t Target, o RowsOptions) (int, error) {
	head, err := describeTarget(ctx, t.DB)
	if err != nil {
		return 0, err
	}
	env.note("reading the row changes (mysqlbinlog -vv)")
	initial, schemas, notes, events, err := expectedRows(ctx, env, t, o, true)
	if err != nil {
		return 0, err
	}
	started := time.Now()
	conn, err := readOnlySession(ctx, t.DB)
	if err != nil {
		return 0, err
	}
	defer conn.Close()
	type count struct{ rows, ok, changed, missing, exists, same int }
	per := map[string]*count{}
	var total count
	var details []string
	for _, table := range sortedKeys(initial) {
		s, rows := schemas[table], initial[table]
		c := &count{rows: len(rows.order)}
		err := checkBatches(s, rows, o.BatchRows, func(keys []string, query string) error {
			result, err := queryRows(ctx, conn, query)
			if err != nil {
				return fmt.Errorf("%s: the check query failed: %w", table, err)
			}
			for _, r := range result {
				n, _ := strconv.Atoi(r[0])
				ks, outcome := keys[n], r[1]
				what, shown := rows.rows[ks].What, showKey(s, rows.keys[ks])
				switch {
				case what == "insert" && outcome == "MISSING":
					c.ok++
				case what == "insert" && outcome == "=":
					c.same++
					details = append(details, fmt.Sprintf("SAME       %s  %s  (to insert; already there with the same values)", table, shown))
				case what == "insert":
					c.exists++
					details = append(details, fmt.Sprintf("EXISTS     %s  %s  (to insert; already there, different: %s)", table, shown, columnNames(s, outcome)))
				case what == "absent" && outcome == "=":
					c.ok++
				case what == "absent":
					c.exists++
					details = append(details, fmt.Sprintf("EXISTS     %s  %s  (an update moves a row to this key; it is taken)", table, shown))
				case outcome == "=":
					c.ok++
				case outcome == "MISSING":
					c.missing++
					details = append(details, fmt.Sprintf("MISSING    %s  %s  (to update or delete; not on the target: 1032)", table, shown))
				default:
					c.changed++
					details = append(details, fmt.Sprintf("CHANGED    %s  %s  (changed on the target; replaying overwrites: %s)", table, shown, columnNames(s, outcome)))
				}
			}
			return nil
		})
		if err != nil {
			return 0, err
		}
		per[table] = c
		total.rows, total.ok, total.changed = total.rows+c.rows, total.ok+c.ok, total.changed+c.changed
		total.missing, total.exists, total.same = total.missing+c.missing, total.exists+c.exists, total.same+c.same
	}
	f := "%-55s %9d %9d %9d %9d %9d %9d"
	lines := []string{
		fmt.Sprintf("pt-binlog-backfill conflicts  %s UTC  (read-only)", time.Now().UTC().Format("2006-01-02 15:04:05")),
		head,
		fmt.Sprintf("row changes read: %d; rows checked: %d; time %.0fs", events, total.rows, time.Since(started).Seconds()),
		"",
		fmt.Sprintf("%-55s %9s %9s %9s %9s %9s %9s", "TABLE", "ROWS", "OK", "CHANGED", "MISSING", "EXISTS", "SAME"),
	}
	for _, table := range sortedKeys(per) {
		c := per[table]
		lines = append(lines, fmt.Sprintf(f, table, c.rows, c.ok, c.changed, c.missing, c.exists, c.same))
	}
	lines = append(lines, fmt.Sprintf(f, "TOTAL", total.rows, total.ok, total.changed, total.missing, total.exists, total.same))
	lines = append(lines, noteLines(notes)...)
	lines = append(lines, "",
		"OK       the target row is as the first change expects it",
		"CHANGED  the row to update or delete differs from its state before the change: it was changed on the",
		"         target, and replaying overwrites or deletes that change",
		"MISSING  the row to update or delete is not on the target: the change fails with 1032",
		"EXISTS   the key of a row to insert is taken by a different row: the insert fails with 1062",
		"SAME     the row to insert is already there with the same values: it was applied before")
	if len(details) > 0 {
		lines = append(lines, "")
		for i, d := range details {
			if i == o.Show {
				lines = append(lines, fmt.Sprintf("  ... %d more", len(details)-o.Show))
				break
			}
			lines = append(lines, "  "+d)
		}
	}
	bad := total.changed + total.missing + total.exists
	if bad == 0 {
		if total.rows > 0 {
			lines = append(lines, "no conflict: the target is in the state the changes expect")
		} else {
			lines = append(lines, "no row to check: no row change of the chosen tables")
		}
	}
	text := strings.Join(lines, "\n") + "\n"
	env.printf("%s", text)
	if err := writeReport(o, text, details, o.Show, "all rows:"); err != nil {
		return 0, err
	}
	switch {
	case bad > 0:
		return 1, nil
	case len(notes.Keys()) > 0:
		return 3, nil
	}
	return 0, nil
}

// ReadableText gives a quoted literal when the bytes are plain text that needs no escapes ("" otherwise): no
// backslash and no control characters, so the literal means the same with or without NO_BACKSLASH_ESCAPES and
// stays on one line.
func ReadableText(raw []byte, charset string) string {
	ascii := true
	for _, b := range raw {
		if b < 0x20 || b == 0x7f || b == '\\' {
			return ""
		}
		if b >= 0x80 {
			ascii = false
		}
	}
	if !ascii && (!strings.HasPrefix(charset, "utf8") || !utf8.Valid(raw)) {
		return ""
	}
	return "'" + strings.ReplaceAll(string(raw), "'", "''") + "'"
}

// ValueLiteral gives a SQL literal for a value, for a column of the target.
func ValueLiteral(c Column, v Value) (string, error) {
	if v.Null {
		return "NULL", nil
	}
	switch v.Kind {
	case 'n':
		switch {
		case intTypes[c.Type]:
			return number(v, c.Unsigned)
		case c.Type == "enum":
			n, err := number(v, false)
			if err != nil {
				return "", err
			}
			i, _ := strconv.Atoi(n)
			if i > 0 && i <= len(c.Members) {
				if lit := ReadableText([]byte(c.Members[i-1]), "utf8mb4"); lit != "" {
					return lit, nil
				}
			}
			return n, nil
		case c.Type == "decimal" || c.Type == "year" || c.Type == "float" || c.Type == "double":
			return number(v, false)
		case c.Type == "timestamp":
			n, err := number(v, false)
			if err != nil {
				return "", err
			}
			whole, frac, _ := strings.Cut(n, ".")
			sec, _ := strconv.ParseInt(whole, 10, 64)
			if sec == 0 && strings.Trim(frac, "0") == "" {
				return "'0000-00-00 00:00:00'", nil
			}
			when := time.Unix(sec, 0).UTC().Format("2006-01-02 15:04:05") // the file sets time_zone to UTC
			if frac != "" {
				return "'" + when + "." + frac + "'", nil
			}
			return "'" + when + "'", nil
		}
	case 'b':
		switch c.Type {
		case "set":
			mask, err := strconv.ParseUint(v.Text, 2, 64)
			if err != nil {
				return "", err
			}
			var chosen []string
			for i, m := range c.Members {
				if mask>>uint(i)&1 == 1 {
					chosen = append(chosen, m)
				}
			}
			if len(c.Members) > 0 && mask < 1<<uint(len(c.Members)) {
				if lit := ReadableText([]byte(strings.Join(chosen, ",")), "utf8mb4"); lit != "" {
					return lit, nil
				}
			}
			return strconv.FormatUint(mask, 10), nil
		case "bit":
			return "b'" + v.Text + "'", nil
		}
	case 's':
		switch {
		case c.Type == "date":
			return sqlText([]byte(strings.ReplaceAll(string(v.Bytes), ":", "-"))), nil
		case c.Type == "datetime" || c.Type == "time":
			return sqlText(v.Bytes), nil
		case c.Type == "json":
			if lit := ReadableText(v.Bytes, "utf8mb4"); lit != "" {
				return "CAST(" + lit + " AS JSON)", nil
			}
			return fmt.Sprintf("CAST(CONVERT(X'%x' USING utf8mb4) AS JSON)", v.Bytes), nil
		case textTypes[c.Type]:
			if lit := ReadableText(v.Bytes, c.Charset); lit != "" {
				return lit, nil
			}
			return fmt.Sprintf("_%s X'%x'", c.Charset, v.Bytes), nil
		}
		return "X'" + hex.EncodeToString(v.Bytes) + "'", nil
	}
	return "", fmt.Errorf("cannot write a %s value from %s", c.Type, ShowValue(v))
}

func sortedOrdinals(im Image) []int {
	out := make([]int, 0, len(im))
	for o := range im {
		out = append(out, o)
	}
	sort.Ints(out)
	return out
}

func rowWhere(s *TableSchema, before Image, full bool) (string, error) {
	var parts []string
	inKey := map[int]bool{}
	for _, o := range s.Key {
		inKey[o] = true
		cond, err := KeyCondition(s.Columns[o], before[o])
		if err != nil {
			return "", err
		}
		parts = append(parts, cond)
	}
	if s.Key == nil || full {
		for _, o := range sortedOrdinals(before) {
			if inKey[o] {
				continue
			}
			cond, err := MatchCondition(s.Columns[o], before[o])
			if err != nil {
				return "", err
			}
			if cond != "" {
				parts = append(parts, cond)
			}
		}
	}
	return strings.Join(parts, " AND "), nil
}

// ToSQLOptions are the options of the to-sql command.
type ToSQLOptions struct {
	Range            *Range
	Include, Exclude []string
	Output           string
	WhereFull        bool
	Idempotent       bool
	TargetBinlog     string
}

// RowStatement gives one plain statement for one row change ("" when there is nothing to change).
func RowStatement(s *TableSchema, kind byte, before, after Image, whereFull, idempotent bool) (string, error) {
	cols := s.Columns
	switch kind {
	case Insert:
		ords := sortedOrdinals(after)
		var names, values []string
		for _, o := range ords {
			lit, err := ValueLiteral(cols[o], after[o])
			if err != nil {
				return "", err
			}
			names, values = append(names, QuoteName(cols[o].Name)), append(values, lit)
		}
		q := fmt.Sprintf("INSERT INTO %s (%s) VALUES (%s)", s.SQL, strings.Join(names, ", "), strings.Join(values, ", "))
		if idempotent {
			inKey := map[int]bool{}
			for _, o := range s.Key {
				inKey[o] = true
			}
			var others []string
			for _, o := range ords {
				if !inKey[o] {
					others = append(others, fmt.Sprintf("%s = VALUES(%s)", QuoteName(cols[o].Name), QuoteName(cols[o].Name)))
				}
			}
			if len(others) == 0 && len(ords) > 0 {
				others = []string{fmt.Sprintf("%s = %s", QuoteName(cols[ords[0]].Name), QuoteName(cols[ords[0]].Name))}
			}
			q += " ON DUPLICATE KEY UPDATE " + strings.Join(others, ", ")
		}
		return q, nil
	case Delete:
		w, err := rowWhere(s, before, whereFull)
		if err != nil {
			return "", err
		}
		return fmt.Sprintf("DELETE FROM %s WHERE %s LIMIT 1", s.SQL, w), nil
	}
	var sets []string
	for _, o := range sortedOrdinals(after) {
		if b, ok := before[o]; ok && b.equal(after[o]) {
			continue
		}
		lit, err := ValueLiteral(cols[o], after[o])
		if err != nil {
			return "", err
		}
		sets = append(sets, QuoteName(cols[o].Name)+" = "+lit)
	}
	if len(sets) == 0 {
		return "", nil
	}
	w, err := rowWhere(s, before, whereFull)
	if err != nil {
		return "", err
	}
	return fmt.Sprintf("UPDATE %s SET %s WHERE %s LIMIT 1", s.SQL, strings.Join(sets, ", "), w), nil
}

// ToSQL writes the row changes as plain INSERT, UPDATE and DELETE statements, in their transactions. The column
// names come from the target (read-only).
func ToSQL(ctx context.Context, env Env, t Target, o ToSQLOptions, version string) error {
	include, err := ReadTableList(o.Include)
	if err != nil {
		return err
	}
	exclude, err := ReadTableList(o.Exclude)
	if err != nil {
		return err
	}
	m := NewTableMatcher(include, exclude)
	if _, err := queryRow(ctx, t.DB, "SELECT 1"); err != nil {
		return fmt.Errorf("cannot connect to the server that gives the column names: %w", err)
	}
	w := NewSQLWriter(o.Output, nil, "on")
	var b strings.Builder
	b.WriteString(fmt.Sprintf("-- pt-binlog-backfill %s to-sql  %s UTC\n", version, time.Now().UTC().Format("2006-01-02 15:04:05")))
	b.WriteString("-- from: " + strings.Join(o.Range.Files, " ") + "\n")
	b.WriteString(fmt.Sprintf("-- run with: pt-binlog-backfill apply %s --execute --target DSN   (or: mysql < %s)\n", o.Output, o.Output))
	if o.TargetBinlog == "off" {
		b.WriteString(SQLLogBinOff + "\n")
	}
	b.WriteString("DELIMITER /*!*/;\n# at 1\n/*!\\C utf8mb4 *//*!*/;\n" +
		"SET @@session.character_set_client = utf8mb4, @@session.collation_connection = utf8mb4_bin/*!*/;\n" +
		"SET @@session.time_zone = '+00:00'/*!*/;\n")
	w.Write(b.String())
	schemas := map[string]*TableSchema{}
	counts := map[Pair]int{}
	noKey := map[string]bool{}
	openTxn, inTxn := false, false
	statements := 0
	reader := NewRowEvents(true, func(ev RowEvent) error {
		switch ev.Kind {
		case 'B':
			inTxn = true
			return nil
		case 'C':
			if openTxn {
				w.Write("COMMIT/*!*/;\n")
			}
			openTxn, inTxn = false, false
			return nil
		}
		if !m.Match(ev.Table) {
			return nil
		}
		s, loaded := schemas[ev.Table]
		if !loaded {
			var err error
			if s, err = LoadSchema(ctx, t.DB, ev.Table); err != nil {
				return fmt.Errorf("cannot read the schema of %s: %w", ev.Table, err)
			}
			if s == nil {
				return fmt.Errorf("%s is not on the server given: it is needed for the column names", ev.Table)
			}
			schemas[ev.Table] = s
		}
		width := 0
		for _, im := range []Image{ev.Before, ev.After} {
			for o := range im {
				width = max(width, o)
			}
		}
		if width > len(s.Columns) {
			return fmt.Errorf("%s: the binlog has %d columns, the server %d", ev.Table, width, len(s.Columns))
		}
		image := ev.Before
		if ev.Kind == Insert {
			image = ev.After
		}
		if s.Key == nil {
			noKey[ev.Table] = true
		} else if _, ok := keyOf(s, image); !ok {
			return fmt.Errorf("%s: the row images lack key columns (binlog_row_image?)", ev.Table)
		}
		q, err := RowStatement(s, ev.Kind, ev.Before, ev.After, o.WhereFull, o.Idempotent)
		if err != nil || q == "" {
			return err
		}
		if !openTxn {
			w.Write("BEGIN\n/*!*/;\n")
			openTxn = true
		}
		w.Write(q + "\n/*!*/;\n")
		statements++
		counts[Pair{ev.Table, ev.Kind}]++
		if !inTxn { // a row change outside a transaction: commit it on its own
			w.Write("COMMIT/*!*/;\n")
			openTxn = false
		}
		return nil
	})
	err = o.Range.DecodedLines(ctx, env, reader.Line)
	if err == nil {
		err = reader.Flush()
	}
	if err != nil {
		w.Close(nil)
		return err
	}
	if openTxn {
		w.Write("COMMIT/*!*/;\n")
	}
	if err := w.Close([]string{"DELIMITER ;"}); err != nil {
		return err
	}
	if o.TargetBinlog == "off" {
		fh, err := os.OpenFile(o.Output, os.O_APPEND|os.O_WRONLY, 0o644)
		if err != nil {
			return err
		}
		fmt.Fprintln(fh, SQLLogBinRestore)
		fh.Close()
	}
	lines := []string{fmt.Sprintf("pt-binlog-backfill to-sql: %d statements in %s", statements, o.Output),
		fmt.Sprintf("  %-55s %8s %8s %8s", "TABLE", "INSERT", "UPDATE", "DELETE")}
	tables := map[string]bool{}
	for p := range counts {
		tables[p.Table] = true
	}
	for _, tbl := range sortedKeys(tables) {
		lines = append(lines, fmt.Sprintf("  %-55s %8d %8d %8d", tbl, counts[Pair{tbl, Insert}], counts[Pair{tbl, Update}],
			counts[Pair{tbl, Delete}]))
	}
	for _, tbl := range sortedKeys(noKey) {
		lines = append(lines, "  WARNING: "+tbl+" has no primary key: its UPDATEs and DELETEs match on every column, LIMIT 1")
	}
	lines = append(lines, "  note: an UPDATE or DELETE of a row that is not there changes nothing and gives no error; run "+
		"'pt-binlog-backfill conflicts' first to see those rows")
	env.printf("%s\n", strings.Join(lines, "\n"))
	return nil
}
