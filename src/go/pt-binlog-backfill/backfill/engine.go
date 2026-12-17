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
	"bufio"
	"fmt"
	"io"
	"os"
	"path/filepath"
	"regexp"
	"sort"
	"strings"
)

// SQL_LOG_BIN lines of mysqlbinlog --disable-log-bin.
const (
	SQLLogBinOff     = "/*!32316 SET @OLD_SQL_LOG_BIN=@@SQL_LOG_BIN, SQL_LOG_BIN=0*/;"
	SQLLogBinRestore = "/*!32316 SET SQL_LOG_BIN=@OLD_SQL_LOG_BIN*/;"
)

func adjustHeader(lines []string, targetBinlog string) []string {
	var out []string
	if targetBinlog == "off" {
		out = append(out, SQLLogBinOff)
	}
	for _, l := range lines {
		if !strings.Contains(l, "SQL_LOG_BIN=0") {
			out = append(out, l)
		}
	}
	return out
}

func adjustTrailer(lines []string, targetBinlog string) []string {
	var out []string
	for _, l := range lines {
		if !strings.Contains(l, "SQL_LOG_BIN") {
			out = append(out, l)
		}
	}
	if len(out) == 0 {
		out = []string{"DELIMITER ;"}
	}
	if targetBinlog == "off" {
		out = append(out, SQLLogBinRestore)
	}
	return out
}

// SQLWriter writes a replayable SQL file: header, format description, session state, transactions.
type SQLWriter struct {
	Path         string
	header       []string
	targetBinlog string
	file         *os.File
	w            *bufio.Writer
	writtenFDE   *Statement
	state        map[string]*Statement
	Blocks       int
	err          error
}

// NewSQLWriter makes a writer; the file is created at the first write.
func NewSQLWriter(path string, header []string, targetBinlog string) *SQLWriter {
	return &SQLWriter{Path: path, header: header, targetBinlog: targetBinlog, state: map[string]*Statement{}}
}

func (s *SQLWriter) open() {
	if s.w != nil || s.err != nil {
		return
	}
	if err := os.MkdirAll(filepath.Dir(s.Path), 0o755); err != nil {
		s.err = err
		return
	}
	f, err := os.Create(s.Path)
	if err != nil {
		s.err = err
		return
	}
	s.file, s.w = f, bufio.NewWriterSize(f, 1<<20)
	s.w.WriteString(strings.Join(adjustHeader(s.header, s.targetBinlog), "\n") + "\n")
}

// Write writes text.
func (s *SQLWriter) Write(text string) {
	s.open()
	if s.err == nil {
		_, s.err = s.w.WriteString(text)
	}
}

// Sync writes the format description and the session state the next block needs.
func (s *SQLWriter) Sync(fde *Statement, state *State) {
	s.open()
	if fde != nil && fde != s.writtenFDE {
		s.Write(fde.Text(true))
		s.writtenFDE = fde
	}
	for _, key := range state.keys {
		st := state.m[key]
		if s.state[key] != st {
			s.Write(st.Text(false))
			s.state[key] = st
		}
	}
}

// Close writes the trailer and closes the file.
func (s *SQLWriter) Close(trailer []string) error {
	if s.w == nil {
		return s.err
	}
	s.Write(strings.Join(adjustTrailer(trailer, s.targetBinlog), "\n") + "\n")
	if err := s.w.Flush(); err != nil && s.err == nil {
		s.err = err
	}
	if err := s.file.Close(); err != nil && s.err == nil {
		s.err = err
	}
	s.w = nil
	return s.err
}

// State is the session state (persistent statements) in the order first seen.
type State struct {
	keys []string
	m    map[string]*Statement
}

// NewState makes an empty state.
func NewState() *State { return &State{m: map[string]*Statement{}} }

// Set records a persistent statement.
func (s *State) Set(st *Statement) {
	if _, ok := s.m[st.Key]; !ok {
		s.keys = append(s.keys, st.Key)
	}
	s.m[st.Key] = st
}

// Each calls fn for every statement, in order.
func (s *State) Each(fn func(*Statement)) {
	for _, k := range s.keys {
		fn(s.m[k])
	}
}

// Job is one output: change types and tables, in one file (original order) or one file per table.
type Job struct {
	Name         string
	Types        string
	Matcher      *TableMatcher
	Output       string
	Split        bool
	targetBinlog string
	writers      map[string]*SQLWriter
	order        []string
	mixed        *SQLWriter
	stats        map[string]int
	kept         map[Pair]int
}

// NewJob makes a job.
func NewJob(name, types string, m *TableMatcher, output string, split bool, targetBinlog string) *Job {
	return &Job{Name: name, Types: types, Matcher: m, Output: output, Split: split, targetBinlog: targetBinlog,
		writers: map[string]*SQLWriter{}, stats: map[string]int{}, kept: map[Pair]int{}}
}

// SidePath is where the job's side files go: in the directory (split), or next to the file.
func (j *Job) SidePath(name string) string {
	if j.Split {
		return filepath.Join(j.Output, "_"+name)
	}
	return filepath.Join(filepath.Dir(j.Output), filepath.Base(j.Output)+"."+name)
}

// Written says whether the job wrote any file.
func (j *Job) Written() bool { return len(j.writers) > 0 }

func (j *Job) writerFor(key string, header []string) *SQLWriter {
	w, ok := j.writers[key]
	if !ok {
		path := j.Output
		if j.Split {
			path = filepath.Join(j.Output, SafeName(key)+".sql")
		}
		w = NewSQLWriter(path, header, j.targetBinlog)
		j.writers[key] = w
		j.order = append(j.order, key)
	}
	return w
}

func (j *Job) emit(unit []*Statement, header []string, fde *Statement, state *State) {
	groups := map[string][]*Statement{}
	var order []string
	for _, st := range unit {
		if st.Kind != KindBlock {
			continue
		}
		verdict := Decide(st.Info, j.Types, j.Matcher)
		j.stats[verdict]++
		switch verdict {
		case Keep:
			key := "all"
			if j.Split {
				key = strings.Join(st.Info.Tables, "+")
			}
			if _, ok := groups[key]; !ok {
				order = append(order, key)
			}
			groups[key] = append(groups[key], st)
			for p, n := range st.Info.Events {
				j.kept[p] += n
			}
		case Mixed:
			if j.mixed == nil {
				j.mixed = NewSQLWriter(j.SidePath("mixed_blocks.sql"), header, j.targetBinlog)
			}
			j.mixed.Sync(fde, state)
			j.mixed.Write("# MIXED: " + Describe(st.Info) + "\nBEGIN\n/*!*/;\n" + st.Text(true) + "COMMIT/*!*/;\n")
			j.mixed.Blocks++
		}
	}
	for _, key := range order {
		chosen := map[*Statement]bool{}
		for _, st := range groups[key] {
			chosen[st] = true
		}
		w := j.writerFor(key, header)
		w.Sync(fde, state)
		for _, st := range unit {
			if st.Kind != KindBlock {
				w.Write(st.Text(true))
			} else if chosen[st] {
				w.Write(st.Text(true))
				w.Blocks++
			}
		}
	}
}

func (j *Job) close(trailer []string) error {
	var first error
	for _, key := range j.order {
		if err := j.writers[key].Close(trailer); err != nil && first == nil {
			first = err
		}
	}
	if j.mixed != nil {
		if err := j.mixed.Close(trailer); err != nil && first == nil {
			first = err
		}
	}
	return first
}

// Report describes what the job kept.
func (j *Job) Report(title string) []string {
	s := j.stats
	lines := []string{
		title,
		fmt.Sprintf("  row blocks kept: %d", s[Keep]),
		fmt.Sprintf("  row blocks of other types or tables dropped: %d", s[Drop]),
		fmt.Sprintf("  row blocks of system tables dropped (mysql, sys, ...): %d", s[Sys]),
		fmt.Sprintf("  mixed row blocks skipped: %d", s[Mixed]),
	}
	if s[Mixed] > 0 {
		lines = append(lines, fmt.Sprintf("  WARNING: %d blocks change a wanted table and an unwanted table or type "+
			"in one statement (triggers, multi-table statements). They are in %s: review them before deciding.",
			s[Mixed], j.SidePath("mixed_blocks.sql")))
	}
	lines = append(lines, fmt.Sprintf("  %-55s %8s %8s %8s   (rows events kept)", "TABLE", "INSERT", "UPDATE", "DELETE"))
	tables := map[string]bool{}
	for p := range j.kept {
		tables[p.Table] = true
	}
	for _, t := range sortedKeys(tables) {
		lines = append(lines, fmt.Sprintf("  %-55s %8d %8d %8d", t, j.kept[Pair{t, Insert}], j.kept[Pair{t, Update}],
			j.kept[Pair{t, Delete}]))
	}
	switch {
	case len(j.writers) == 0:
		lines = append(lines, "  nothing kept: no file written")
	case j.Split:
		lines = append(lines, fmt.Sprintf("  files written: %d in %s", len(j.writers), j.Output))
	default:
		lines = append(lines, "  file written: "+j.Output)
	}
	return lines
}

// Statement-format data changes.
var (
	reDML  = regexp.MustCompile(`(?is)^(INSERT|REPLACE|UPDATE|DELETE|LOAD\s+DATA|LOAD\s+XML)\b`)
	name   = "(?:`(?:[^`]|``)+`|[A-Za-z0-9_$]+)"
	reName = regexp.MustCompile(name)
	reUse  = regexp.MustCompile(`(?i)^use\s+(` + name + `)`)
	// the table each kind of statement changes
	reDMLTable = map[string]*regexp.Regexp{
		"INSERT":  regexp.MustCompile(`(?i)^\s*INSERT\s+(?:(?:LOW_PRIORITY|DELAYED|HIGH_PRIORITY|IGNORE)\s+)*(?:INTO\s+)?(` + name + `(?:\.` + name + `)?)`),
		"REPLACE": regexp.MustCompile(`(?i)^\s*REPLACE\s+(?:(?:LOW_PRIORITY|DELAYED)\s+)*(?:INTO\s+)?(` + name + `(?:\.` + name + `)?)`),
		"UPDATE":  regexp.MustCompile(`(?i)^\s*UPDATE\s+(?:(?:LOW_PRIORITY|IGNORE)\s+)*(` + name + `(?:\.` + name + `)?)`),
		"DELETE":  regexp.MustCompile(`(?i)^\s*DELETE\s+(?:(?:LOW_PRIORITY|QUICK|IGNORE)\s+)*FROM\s+(` + name + `(?:\.` + name + `)?)`),
		"LOAD":    regexp.MustCompile(`(?i)INTO\s+TABLE\s+(` + name + `(?:\.` + name + `)?)`),
	}
)

func unquoteName(n string) string {
	if strings.HasPrefix(n, "`") && len(n) >= 2 {
		return strings.ReplaceAll(n[1:len(n)-1], "``", "`")
	}
	return n
}

// stripComments removes the comments before a statement (not the /*! version comments).
func stripComments(text string) string {
	for {
		text = strings.TrimLeft(text, " \t\r\n")
		if !strings.HasPrefix(text, "/*") || strings.HasPrefix(text, "/*!") {
			return text
		}
		end := strings.Index(text, "*/")
		if end < 0 {
			return text
		}
		text = text[end+2:]
	}
}

// StatementDML gives (verb, db.table) for an INSERT/UPDATE/DELETE/REPLACE/LOAD DATA logged as a statement.
func StatementDML(text, currentDB string) (verb, table string, ok bool) {
	body := stripComments(text)
	m := reDML.FindStringSubmatch(body)
	if m == nil {
		return "", "", false
	}
	verb = strings.ToUpper(strings.Fields(m[1])[0])
	table = "?"
	if found := reDMLTable[verb].FindStringSubmatch(body); found != nil {
		parts := reName.FindAllString(found[1], -1)
		for i := range parts {
			parts[i] = unquoteName(parts[i])
		}
		if len(parts) == 1 {
			db := currentDB
			if db == "" {
				db = "?"
			}
			parts = append([]string{db}, parts...)
		}
		table = parts[0] + "." + parts[1]
	}
	if verb == "LOAD" {
		verb = "LOAD DATA"
	}
	return verb, table, true
}

// EngineStats are the overall statistics of one pass.
type EngineStats struct {
	RowBlocks, Skipped, SkippedInTxn, DML int
	DMLPer                                map[[2]string]int // (verb, table) -> statements
	Incomplete                            bool
}

// RunEngine reads mysqlbinlog output once and feeds every job; DDL and statement-based statements go to
// skippedPath.
func RunEngine(r io.Reader, jobs []*Job, skippedPath string) (*EngineStats, error) {
	stats := &EngineStats{DMLPer: map[[2]string]int{}}
	var header, trailer []string
	var fde *Statement
	state := NewState()
	var unit []*Statement
	var skipped *SQLWriter
	inside := false
	currentDB := ""
	emit := func(unit []*Statement) {
		for _, st := range unit {
			if st.Kind == KindBlock {
				for _, j := range jobs {
					j.emit(unit, header, fde, state)
				}
				return
			}
		}
	}
	err := ReadStatements(r, func(st *Statement) error {
		switch st.Kind {
		case KindHeader:
			header = st.Lines
		case KindTrailer:
			trailer = st.Lines
		case KindBlock:
			info, err := ParseBlock(st.Lines, false)
			if err != nil {
				return fmt.Errorf("line %d: %w", st.Start, err)
			}
			st.Info = info
			if info.FDE {
				fde = st
			} else {
				unit = append(unit, st)
				stats.RowBlocks++
			}
		case KindPersistent:
			state.Set(st)
			if st.Key == "use" {
				if m := reUse.FindStringSubmatch(strings.TrimSpace(st.Lines[0])); m != nil {
					currentDB = unquoteName(m[1])
				}
			}
		case KindBegin:
			inside = true
			unit = append(unit, st)
		case KindCommit:
			unit = append(unit, st)
			emit(unit)
			unit, inside = nil, false
		case KindTxn:
			unit = append(unit, st)
		default: // DDL or statement-based DML: never replayed
			stats.Skipped++
			if verb, table, ok := StatementDML(strings.Join(st.Lines, "\n"), currentDB); ok {
				stats.DML++
				stats.DMLPer[[2]string{verb, table}]++
			}
			if inside {
				stats.SkippedInTxn++
			}
			if skipped == nil {
				skipped = NewSQLWriter(skippedPath, header, "on")
			}
			skipped.Write(st.Text(true))
			if !inside {
				unit = nil
			}
		}
		return nil
	})
	if err != nil {
		return stats, err
	}
	hasBlock := false
	for _, st := range unit {
		hasBlock = hasBlock || st.Kind == KindBlock
	}
	if hasBlock {
		stats.Incomplete = true
		emit(append(unit, &Statement{Kind: KindCommit, Lines: []string{"COMMIT/*!*/;"}}))
	}
	for _, j := range jobs {
		if err := j.close(trailer); err != nil {
			return stats, err
		}
	}
	if skipped != nil {
		if err := skipped.Close(trailer); err != nil {
			return stats, err
		}
	}
	return stats, nil
}

// Warnings describes the statements that were not replayed.
func (s *EngineStats) Warnings(skippedPath string) []string {
	first := fmt.Sprintf("  DDL or statement-based statements skipped: %d", s.Skipped)
	if s.Skipped > 0 {
		first += fmt.Sprintf(" (in %s, never replayed)", skippedPath)
	}
	lines := []string{first}
	if s.DML > 0 {
		lines = append(lines, s.dmlError(skippedPath)...)
	} else if s.SkippedInTxn > 0 {
		lines = append(lines, fmt.Sprintf("  WARNING: %d non-row statements were inside transactions (binlog_format "+
			"is not ROW for them). They are not replayed.", s.SkippedInTxn))
	}
	if s.Incomplete {
		lines = append(lines, "  WARNING: the input ends inside a transaction; its row blocks were written with a COMMIT.")
	}
	return lines
}

// dmlError is the loud part: data changes that the replay files do not have.
func (s *EngineStats) dmlError(skippedPath string) []string {
	type row struct {
		verb, table string
		n           int
	}
	var rows []row
	for k, n := range s.DMLPer {
		rows = append(rows, row{k[0], k[1], n})
	}
	sort.Slice(rows, func(i, j int) bool {
		if rows[i].n != rows[j].n {
			return rows[i].n > rows[j].n
		}
		if rows[i].table != rows[j].table {
			return rows[i].table < rows[j].table
		}
		return rows[i].verb < rows[j].verb
	})
	lines := []string{
		fmt.Sprintf("  ERROR: %d INSERT/UPDATE/DELETE statements were logged in STATEMENT format "+
			"(binlog_format STATEMENT or MIXED).", s.DML),
		"         Their row changes are NOT in the replay files: the target will miss them unless you replay",
		fmt.Sprintf("         or fix them by hand. They are in %s. Per table:", skippedPath),
		fmt.Sprintf("           %-10s %-55s %8s", "STATEMENT", "TABLE", "COUNT"),
	}
	for i, r := range rows {
		if i == 50 {
			lines = append(lines, fmt.Sprintf("           ... and %d more (verb, table) pairs", len(rows)-50))
			break
		}
		lines = append(lines, fmt.Sprintf("           %-10s %-55s %8d", r.verb, r.table, r.n))
	}
	return lines
}
