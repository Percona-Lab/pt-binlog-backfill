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
	"fmt"
	"path/filepath"
	"regexp"
	"sort"
	"strconv"
	"strings"
	"time"
)

// Every binlog event carries the server_id of the server where the change was first written. A replica that logs
// what it replicates (log_replica_updates) keeps the primary's server_id on those events; a change written on the
// replica itself gets the replica's own server_id, the one in the format description event that starts each of its
// binlog files. Origins groups consecutive transactions by origin server_id: a run of the instance's own server_id
// is a period of direct writes, for example from a promotion to a demotion.

// OriginTxn is one transaction of a binlog.
type OriginTxn struct {
	File          string
	Pos, End      int64 // start of its first event, end of its last event
	First, Last   time.Time
	ServerID      uint32
	GTID          string // uuid:n, or "" when anonymous
	Rows          map[string]*[3]int
	Statements    map[string]*[3]int // statement-format INSERT/UPDATE/DELETE
	DDL           []string
	begun, closed bool
}

func (t *OriginTxn) tables() []string {
	seen := map[string]bool{}
	for k := range t.Rows {
		seen[k] = true
	}
	for k := range t.Statements {
		seen[k] = true
	}
	return sortedKeys(seen)
}

// Empty says whether the transaction changed nothing: no row, no statement, no DDL.
func (t *OriginTxn) Empty() bool {
	return len(t.Rows) == 0 && len(t.Statements) == 0 && len(t.DDL) == 0
}

// OriginRun is a run of consecutive transactions from one origin server_id.
type OriginRun struct {
	ServerID         uint32
	Local            bool
	UUIDs            []string
	FirstFile        string
	FirstPos         int64
	LastFile         string
	LastEnd          int64
	First, Last      time.Time
	Trx, Empty       int
	Rows, Statements map[string]*[3]int
	DDL              []string
	DDLCount         int
	GTIDs            map[string][]int64 // uuid -> transaction numbers
	Anonymous        int                // transactions without a GTID
	IgnoredInside    int                // transactions left out by --ignore-tables, but inside the run's range
}

// GTIDSet gives the run's GTIDs as a GTID set (uuid:1-4:7,uuid2:9).
func (r *OriginRun) GTIDSet() string {
	var parts []string
	for _, uuid := range r.UUIDs {
		nums := append([]int64{}, r.GTIDs[uuid]...)
		sort.Slice(nums, func(i, j int) bool { return nums[i] < nums[j] })
		text := uuid
		for i := 0; i < len(nums); {
			j := i
			for j+1 < len(nums) && nums[j+1] <= nums[j]+1 {
				j++
			}
			if nums[j] == nums[i] {
				text += fmt.Sprintf(":%d", nums[i])
			} else {
				text += fmt.Sprintf(":%d-%d", nums[i], nums[j])
			}
			i = j + 1
		}
		parts = append(parts, text)
	}
	return strings.Join(parts, ",")
}

// StatementCount gives the number of statement-format INSERT, UPDATE and DELETE statements of the run.
func (r *OriginRun) StatementCount() int {
	n := 0
	for _, c := range r.Statements {
		n += c[0] + c[1] + c[2]
	}
	return n
}

func addCounts(to map[string]*[3]int, from map[string]*[3]int) {
	for k, v := range from {
		if to[k] == nil {
			to[k] = &[3]int{}
		}
		for i := range v {
			to[k][i] += v[i]
		}
	}
}

// OriginsOptions are the options of Origins.
type OriginsOptions struct {
	Range         *Range
	LocalServerID uint32 // 0: from the binlog files
	Ignore        []string
	Details       bool
	MaxDDL        int // DDL statements shown per run
}

// patternMatcher matches db.table against patterns, system schemas included.
type patternMatcher []*regexp.Regexp

func newPatternMatcher(patterns []string) patternMatcher {
	var m patternMatcher
	for _, p := range patterns {
		m = append(m, globRegexp(p))
	}
	return m
}

func (m patternMatcher) match(table string) bool { return anyMatch(m, strings.ToLower(table)) }

// originScanner reads mysqlbinlog -v output of one file at a time and gives its transactions.
type originScanner struct {
	file      string
	localIDs  map[uint32]bool
	pos       int64
	inHeader  bool
	done      bool
	stmt      []string
	currentDB string
	trx       *OriginTxn
	emit      func(*OriginTxn)
}

func (s *originScanner) startFile(file string) {
	s.file, s.pos, s.inHeader, s.done, s.stmt = file, 0, true, false, nil
}

func (s *originScanner) open(pos int64, when time.Time, serverID uint32) {
	s.close()
	s.trx = &OriginTxn{File: s.file, Pos: pos, End: pos, First: when, Last: when, ServerID: serverID,
		Rows: map[string]*[3]int{}, Statements: map[string]*[3]int{}}
}

func (s *originScanner) close() {
	if s.trx != nil && !s.trx.closed {
		s.trx.closed = true
		s.emit(s.trx)
	}
	s.trx = nil
}

func (s *originScanner) line(line string) {
	if s.done {
		return
	}
	if len(s.stmt) == 0 {
		if strings.HasPrefix(line, "# at ") {
			s.inHeader = false
			s.pos, _ = strconv.ParseInt(strings.TrimSpace(line[5:]), 10, 64)
			return
		}
		if s.inHeader {
			return
		}
		if strings.HasPrefix(line, "#") {
			s.comment(line)
			return
		}
		if strings.TrimSpace(line) == "" {
			return
		}
		if strings.HasPrefix(line, "DELIMITER ;") {
			s.done = true
			s.close()
			return
		}
	}
	s.stmt = append(s.stmt, line)
	if strings.HasSuffix(strings.TrimRight(line, " \t"), EndMark) {
		s.statement(s.stmt)
		s.stmt = nil
	}
}

func (s *originScanner) comment(line string) {
	if strings.HasPrefix(line, "###") {
		if m := RowLine.FindStringSubmatch(line); m != nil && s.trx != nil {
			table := strings.ReplaceAll(m[2], "`", "")
			if s.trx.Rows[table] == nil {
				s.trx.Rows[table] = &[3]int{}
			}
			s.trx.Rows[table][strings.Index("IUD", m[1][:1])]++
		}
		return
	}
	m := reHeaderLine.FindStringSubmatch(line)
	if m == nil {
		return
	}
	when, _ := time.Parse("060102 15:04:05", m[1]+" "+fmt.Sprintf("%08s", m[2]))
	id64, _ := strconv.ParseUint(m[3], 10, 32)
	id := uint32(id64)
	end, _ := strconv.ParseInt(m[4], 10, 64)
	typ := m[5]
	switch {
	case typ == "Start:": // format description event: the server that wrote this file
		s.localIDs[id] = true
		return
	case typ == "GTID" || typ == "Anonymous_GTID" || typ == "GTID_TAGGED_LOG_EVENT":
		s.open(s.pos, when, id)
	case typ == "Rotate" || typ == "Stop" || typ == "Previous-GTIDs" || strings.HasPrefix(typ, "Previous"):
		return
	case s.trx == nil && (typ == "Query" || typ == "Table_map:" || typ == "Rows_query"):
		s.open(s.pos, when, id) // a binlog without GTID events (before 5.7)
	}
	if s.trx == nil {
		return
	}
	s.trx.End = end
	if when.After(s.trx.Last) {
		s.trx.Last = when
	}
	if typ == "Xid" {
		s.close()
	}
}

func (s *originScanner) statement(lines []string) {
	text := strings.Join(lines, "\n")
	text = strings.TrimSpace(strings.TrimSuffix(strings.TrimRight(text, " \t"), EndMark))
	if m := reGTIDNext.FindStringSubmatch(text); m != nil {
		v := m[1]
		if s.trx != nil && !strings.EqualFold(v, "AUTOMATIC") && !strings.EqualFold(v, "ANONYMOUS") {
			s.trx.GTID = v
		}
		return
	}
	kind, key := Classify(lines[0])
	switch {
	case kind == KindPersistent && key == "use":
		s.currentDB = unquoteName(strings.TrimSpace(strings.TrimSpace(text)[4:]))
	case kind == KindBegin:
		if s.trx != nil {
			s.trx.begun = true
		}
	case kind == KindCommit:
		if s.trx != nil && s.trx.begun {
			s.close()
		}
	case kind == KindOther && s.trx != nil:
		if verb, table, ok := StatementDML(text, s.currentDB); ok {
			if s.trx.Statements[table] == nil {
				s.trx.Statements[table] = &[3]int{}
			}
			i := strings.Index("IUD", verb[:1])
			if verb == "REPLACE" || verb == "LOAD DATA" {
				i = 0
			}
			if i >= 0 {
				s.trx.Statements[table][i]++
			}
			return
		}
		ddl := strings.Join(strings.Fields(stripComments(text)), " ")
		if s.currentDB != "" {
			ddl = "(" + s.currentDB + ") " + ddl
		}
		s.trx.DDL = append(s.trx.DDL, ddl)
		if !s.trx.begun { // DDL is a transaction of its own
			s.close()
		}
	}
}

// OriginsResult is what Origins found.
type OriginsResult struct {
	Runs     []*OriginRun
	LocalIDs []uint32
	Files    []string // base names
	Paths    []string
	Ignored  map[uint32]int
	Total    map[uint32]int
}

// ScanOrigins reads the binlogs and groups their transactions into runs by origin server_id.
func ScanOrigins(ctx context.Context, env Env, o OriginsOptions) (*OriginsResult, error) {
	path, err := mysqlbinlogPath()
	if err != nil {
		return nil, err
	}
	if _, isSQL := SQLInputs(o.Range.Files); isSQL {
		return nil, fmt.Errorf("origins reads binary log files, not SQL files")
	}
	files, options, err := o.Range.Select(env)
	if err != nil {
		return nil, err
	}
	ignore := newPatternMatcher(o.Ignore)
	res := &OriginsResult{Ignored: map[uint32]int{}, Total: map[uint32]int{}}
	var txns, ignored []*OriginTxn
	sc := &originScanner{localIDs: map[uint32]bool{}}
	sc.emit = func(t *OriginTxn) {
		res.Total[t.ServerID]++
		tables := t.tables()
		if len(ignore) > 0 && len(tables) > 0 && len(t.DDL) == 0 {
			all := true
			for _, tb := range tables {
				if !ignore.match(tb) {
					all = false
					break
				}
			}
			if all {
				res.Ignored[t.ServerID]++
				ignored = append(ignored, t)
				return
			}
		}
		txns = append(txns, t)
	}
	for i, f := range files {
		var opts []string
		for _, op := range options {
			switch {
			case strings.HasPrefix(op, "--start-position="):
				if i == 0 {
					opts = append(opts, op)
				}
			case strings.HasPrefix(op, "--stop-position="):
				if i == len(files)-1 {
					opts = append(opts, op)
				}
			default:
				opts = append(opts, op)
			}
		}
		name := filepath.Base(f)
		res.Files = append(res.Files, name)
		res.Paths = append(res.Paths, f)
		sc.startFile(name)
		args := append(append([]string{"--base64-output=DECODE-ROWS", "-v"}, opts...), f)
		if err := streamCommand(ctx, path, args, utcEnv(), func(line string) error {
			sc.line(line)
			return nil
		}); err != nil {
			return nil, err
		}
		sc.close() // a transaction cut by the end of the file or the range
	}
	local := sc.localIDs
	if o.LocalServerID != 0 {
		local = map[uint32]bool{o.LocalServerID: true}
	}
	for id := range local {
		res.LocalIDs = append(res.LocalIDs, id)
	}
	sort.Slice(res.LocalIDs, func(i, j int) bool { return res.LocalIDs[i] < res.LocalIDs[j] })

	var run *OriginRun
	for _, t := range txns {
		if run == nil || run.ServerID != t.ServerID {
			run = &OriginRun{ServerID: t.ServerID, Local: local[t.ServerID], FirstFile: t.File, FirstPos: t.Pos,
				First: t.First, Rows: map[string]*[3]int{}, Statements: map[string]*[3]int{}, GTIDs: map[string][]int64{}}
			res.Runs = append(res.Runs, run)
		}
		run.LastFile, run.LastEnd, run.Last = t.File, t.End, t.Last
		run.Trx++
		if t.Empty() {
			run.Empty++
		}
		if t.GTID != "" {
			i := strings.LastIndex(t.GTID, ":")
			uuid := strings.ToLower(t.GTID[:i])
			if !contains(run.UUIDs, uuid) {
				run.UUIDs = append(run.UUIDs, uuid)
			}
			if n, err := strconv.ParseInt(t.GTID[i+1:], 10, 64); err == nil {
				run.GTIDs[uuid] = append(run.GTIDs[uuid], n)
			}
		} else {
			run.Anonymous++
		}
		addCounts(run.Rows, t.Rows)
		addCounts(run.Statements, t.Statements)
		run.DDLCount += len(t.DDL)
		for _, d := range t.DDL {
			if o.MaxDDL <= 0 || len(run.DDL) < o.MaxDDL {
				run.DDL = append(run.DDL, d)
			}
		}
	}
	// transactions left out by --ignore-tables that are inside a run's range are still in what the range replays
	order := map[string]int{}
	for i, f := range res.Files {
		order[f] = i
	}
	before := func(f1 string, p1 int64, f2 string, p2 int64) bool {
		return order[f1] < order[f2] || (order[f1] == order[f2] && p1 < p2)
	}
	for _, t := range ignored {
		for _, r := range res.Runs {
			if !before(t.File, t.Pos, r.FirstFile, r.FirstPos) && before(t.File, t.Pos, r.LastFile, r.LastEnd) {
				r.IgnoredInside++
			}
		}
	}
	return res, nil
}

// filesPattern gives a shell pattern for the binlog files when they share a directory and a base name, else FILES.
func filesPattern(files []string) string {
	if len(files) == 0 {
		return "FILES"
	}
	dir := filepath.Dir(files[0])
	base := reNumberSuffix.ReplaceAllString(filepath.Base(files[0]), "")
	for _, f := range files {
		if filepath.Dir(f) != dir || reNumberSuffix.ReplaceAllString(filepath.Base(f), "") != base {
			return "FILES"
		}
	}
	return filepath.Join(dir, base) + ".*"
}

// replayHint prints how to replay a run of direct writes on the other servers, chosen from its transactions.
func replayHint(env Env, n int, r *OriginRun, pattern string) {
	rng := fmt.Sprintf("--start-file %s --start-position %d --stop-file %s --stop-position %d",
		r.FirstFile, r.FirstPos, r.LastFile, r.LastEnd)
	file := fmt.Sprintf("run%d.sql", n)
	env.printf("  to replay these changes on the other servers (one file, in the original order):\n")
	if r.Anonymous == 0 {
		set := r.GTIDSet()
		env.printf("    pt-binlog-backfill extract %s %s --keep-gtids -o %s\n", pattern, rng, file)
		env.printf("    pt-binlog-backfill apply %s --target <this instance's source>   (dry run, then add --execute)\n",
			file)
		env.printf("    The file keeps the GTIDs %s.\n", set)
		env.printf("    The source logs the changes with them, so its replicas (this one too) skip what they already\n")
		env.printf("    have, and these errant GTIDs are gone. First check what the source lacks:\n")
		env.printf("      SELECT GTID_SUBTRACT('%s', @@gtid_executed);\n", set)
		env.printf("    All of them: apply as above. None or only some: the source would skip those it has without\n")
		env.printf("    an error (for example GTIDs filled with empty transactions). Then extract with\n")
		env.printf("    --target-binlog off instead of --keep-gtids, and apply the file on each server that lacks\n")
		env.printf("    the changes, this one excepted.\n")
	} else {
		env.printf("    pt-binlog-backfill extract %s %s --target-binlog off -o %s\n", pattern, rng, file)
		env.printf("    pt-binlog-backfill apply %s --target <each server that lacks the changes>   (dry run, then add --execute)\n",
			file)
		what := "These transactions have no GTIDs"
		if r.Anonymous < r.Trx {
			what = fmt.Sprintf("%d of these %d transactions have no GTID", r.Anonymous, r.Trx)
		}
		env.printf("    %s, so replicas cannot tell that they already have them. The file turns\n", what)
		env.printf("    the binary log off: apply it on each server that lacks the changes, this one excepted. With\n")
		env.printf("    binary logging on, the changes would replicate back here and fail.\n")
	}
	if r.DDLCount > 0 {
		env.printf("    note: the file runs the %d DDL statement(s) above too: remove them from it if the other\n", r.DDLCount)
		env.printf("    servers must not get them.\n")
	}
	if c := r.StatementCount(); c > 0 {
		env.printf("    note: %d change(s) were logged as statements: they run as statements, and may change other\n", c)
		env.printf("    rows on another server than they did here.\n")
	}
	if r.IgnoredInside > 0 {
		env.printf("    note: the range also holds %d transaction(s) left out by --ignore-tables: the file has them too.\n",
			r.IgnoredInside)
	}
}

func short(uuid string) string {
	if len(uuid) > 8 {
		return uuid[:8]
	}
	return uuid
}

// Origins prints the runs of transactions per origin server_id, and where the instance's own (direct) writes are.
// It gives the number of direct-write runs.
func Origins(ctx context.Context, env Env, o OriginsOptions) (int, error) {
	if o.MaxDDL == 0 {
		o.MaxDDL = 10
	}
	res, err := ScanOrigins(ctx, env, o)
	if err != nil {
		return 0, err
	}
	pattern := filesPattern(res.Paths)
	ids := make([]string, len(res.LocalIDs))
	for i, id := range res.LocalIDs {
		ids[i] = strconv.FormatUint(uint64(id), 10)
	}
	how := "from the binlog files"
	if o.LocalServerID != 0 {
		how = "from --local-server-id"
	}
	env.printf("binlogs:   %s .. %s (%d files)\n", res.Files[0], res.Files[len(res.Files)-1], len(res.Files))
	env.printf("this instance's server_id: %s (%s)\n", strings.Join(ids, ", "), how)
	if len(res.LocalIDs) > 1 {
		env.printf("note: the files were written with more than one server_id (server_id changed, or files of " +
			"several servers); give --local-server-id to choose\n")
	}
	env.printf("\n%-4s %-11s %-9s %-26s %-26s %-19s  %-19s  %9s\n", "RUN", "SERVER_ID", "UUID", "FIRST (file:pos)",
		"END (file:pos)", "FIRST (UTC)", "LAST (UTC)", "TRX")
	direct := 0
	const stamp = "2006-01-02 15:04:05"
	for i, r := range res.Runs {
		id := strconv.FormatUint(uint64(r.ServerID), 10)
		if r.Local {
			id += " *"
			direct++
		}
		uuid := "-"
		if len(r.UUIDs) > 0 {
			uuid = short(r.UUIDs[0])
			if len(r.UUIDs) > 1 {
				uuid += "+"
			}
		}
		env.printf("%-4d %-11s %-9s %-26s %-26s %-19s  %-19s  %9d\n", i+1, id, uuid,
			fmt.Sprintf("%s:%d", r.FirstFile, r.FirstPos), fmt.Sprintf("%s:%d", r.LastFile, r.LastEnd),
			r.First.Format(stamp), r.Last.Format(stamp), r.Trx)
	}
	if len(res.Runs) == 0 {
		env.printf("(no transactions)\n")
	}
	env.printf("\n* = this instance's own server_id: changes written directly on it, not replicated\n")

	for i, r := range res.Runs {
		if !r.Local && !o.Details {
			continue
		}
		what := "replicated from server_id"
		if r.Local {
			what = "DIRECT WRITES, server_id"
		}
		env.printf("\nrun %d: %s %d, %d transactions, %s .. %s UTC\n", i+1, what, r.ServerID, r.Trx,
			r.First.Format(stamp), r.Last.Format(stamp))
		for _, u := range r.UUIDs {
			env.printf("  gtid uuid: %s\n", u)
		}
		if r.Empty > 0 {
			env.printf("  empty transactions: %d (no change: a GTID committed empty, for example to skip a "+
				"replication error)\n", r.Empty)
		}
		tables := map[string]bool{}
		for k := range r.Rows {
			tables[k] = true
		}
		for k := range r.Statements {
			tables[k] = true
		}
		if len(tables) > 0 {
			env.printf("  %-55s %9s %9s %9s\n", "TABLE (rows)", "INSERT", "UPDATE", "DELETE")
			for _, t := range sortedKeys(tables) {
				if c := r.Rows[t]; c != nil {
					env.printf("  %-55s %9d %9d %9d\n", t, c[0], c[1], c[2])
				}
				if c := r.Statements[t]; c != nil {
					env.printf("  %-55s %9d %9d %9d\n", t+" (statements)", c[0], c[1], c[2])
				}
			}
		}
		if r.DDLCount > 0 {
			env.printf("  DDL: %d\n", r.DDLCount)
			for _, d := range r.DDL {
				if len(d) > 120 {
					d = d[:117] + "..."
				}
				env.printf("    %s\n", d)
			}
			if r.DDLCount > len(r.DDL) {
				env.printf("    ... and %d more\n", r.DDLCount-len(r.DDL))
			}
		}
		if r.Local && r.Empty < r.Trx {
			replayHint(env, i+1, r, pattern)
		}
	}

	var notes []string
	if len(res.Ignored) > 0 {
		var parts []string
		for _, id := range sortedIDs(res.Ignored) {
			parts = append(parts, fmt.Sprintf("server_id %d: %d", id, res.Ignored[id]))
		}
		notes = append(notes, "left out (only --ignore-tables changed): "+strings.Join(parts, ", ")+" transactions")
	}
	if o.LocalServerID != 0 && direct == 0 && len(res.Runs) > 0 {
		notes = append(notes, fmt.Sprintf("no transaction of server_id %d in these binlogs", o.LocalServerID))
	}
	if len(res.Runs) > 0 && direct == len(res.Runs) {
		notes = append(notes, "every transaction is this instance's own: either it was a primary for the whole "+
			"range, or it does not log what it replicates (log_replica_updates=OFF), so replicated periods "+
			"cannot be seen")
	}
	notes = append(notes, "changes written with SQL_LOG_BIN=0 are not in the binlogs; event scheduler jobs, "+
		"pt-heartbeat and similar writers on this instance count as direct writes (see --ignore-tables)")
	env.printf("\n")
	for _, n := range notes {
		env.printf("note: %s\n", n)
	}
	return direct, nil
}

func sortedIDs(m map[uint32]int) []uint32 {
	out := make([]uint32, 0, len(m))
	for k := range m {
		out = append(out, k)
	}
	sort.Slice(out, func(i, j int) bool { return out[i] < out[j] })
	return out
}
