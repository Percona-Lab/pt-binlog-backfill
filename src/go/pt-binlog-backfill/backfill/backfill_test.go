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

// testdata/sample.sql is real mysqlbinlog --skip-gtids output of these changes on a test server, and
// testdata/mysql-bin.000002 the binlog behind it:
//
//	DELETE app.a 1; INSERT app.a 7; UPDATE app.a 2; DELETE app.a 7; DELETE app.a 3,4 (one statement);
//	INSERT app.parent 3; INSERT app.child (1,3); UPDATE app.parent 3;
//	UPDATE app.t1 1 (a trigger inserts into app.audit in the same statement);
//	INSERT other.skip 3; CREATE TABLE app.newt; INSERT app.newt 1; DELETE app.a 5;
//	BEGIN; DELETE app.a 6; INSERT app.parent 4; COMMIT
package backfill

import (
	"bytes"
	"context"
	"io"
	"os"
	"os/exec"
	"path/filepath"
	"reflect"
	"regexp"
	"sort"
	"strings"
	"testing"
	"time"
)

const (
	sample = "testdata/sample.sql"
	binlog = "testdata/mysql-bin.000002"
)

func quiet() Env { return Env{Out: io.Discard, Err: io.Discard} }

func readAll(t *testing.T, path string) []*Statement {
	t.Helper()
	f, err := os.Open(path)
	if err != nil {
		t.Fatal(err)
	}
	defer f.Close()
	var out []*Statement
	if err := ReadStatements(f, func(st *Statement) error { out = append(out, st); return nil }); err != nil {
		t.Fatal(err)
	}
	return out
}

func text(t *testing.T, path string) string {
	t.Helper()
	b, err := os.ReadFile(path)
	if err != nil {
		t.Fatal(err)
	}
	return string(b)
}

type blockSummary struct{ tables, kinds string }

// blocksOf gives the tables and change kinds of each row block of a SQL file.
func blocksOf(t *testing.T, path string) []blockSummary {
	t.Helper()
	var out []blockSummary
	for _, st := range readAll(t, path) {
		if st.Kind != KindBlock {
			continue
		}
		info, err := ParseBlock(st.Lines, false)
		if err != nil {
			t.Fatal(err)
		}
		if info.FDE {
			continue
		}
		kinds := map[string]bool{}
		for _, p := range info.Pairs() {
			kinds[string(p.Kind)] = true
		}
		out = append(out, blockSummary{strings.Join(info.Tables, ","), strings.Join(sortedKeys(kinds), "")})
	}
	return out
}

func runFilter(t *testing.T, o FilterOptions) (int, string) {
	t.Helper()
	if o.Input == "" {
		o.Input = sample
	}
	if o.Mode == "" {
		o.Mode = "all"
	}
	if o.TargetBinlog == "" {
		o.TargetBinlog = "on"
	}
	var out bytes.Buffer
	code, err := Filter(Env{Out: &out, Err: io.Discard}, o)
	if err != nil {
		t.Fatal(err)
	}
	return code, out.String()
}

func needMysqlbinlog(t *testing.T) {
	if _, err := exec.LookPath("mysqlbinlog"); err != nil {
		t.Skip("mysqlbinlog is not installed")
	}
}

func TestClassify(t *testing.T) {
	cases := map[string][2]string{
		"BINLOG '":     {KindBlock, ""},
		"BEGIN":        {KindBegin, ""},
		"COMMIT/*!*/;": {KindCommit, ""},
		"ROLLBACK /* added by mysqlbinlog */ /*!*/;":                                {KindCommit, ""},
		"SET TIMESTAMP=1797409638/*!*/;":                                            {KindTxn, ""},
		"SET @@session.sql_mode=1168113696/*!*/;":                                   {KindPersistent, "set @@session.sql_mode"},
		"/*!\\C utf8mb4 *//*!*/;":                                                   {KindPersistent, "charset"},
		"use `app`/*!*/;":                                                           {KindPersistent, "use"},
		"CREATE TABLE app.newt (id INT PRIMARY KEY)":                                {KindOther, ""},
		"INSERT INTO t VALUES (1)":                                                  {KindOther, ""},
		"/*!50616 SET @@SESSION.GTID_NEXT='AUTOMATIC'*//*!*/;":                      {KindPersistent, "gtid_next"},
		"SET @@SESSION.GTID_NEXT= 'abc:12'/*!*/;":                                   {KindTxn, ""},
		"/*!80001 SET @@session.original_commit_timestamp=1797409638732526*//*!*/;": {KindTxn, ""},
		"/*!80011 SET @@session.default_collation_for_utf8mb4=255*//*!*/;":          {KindPersistent, "set @@session.default_collation_for_utf8mb4"},
	}
	for in, want := range cases {
		kind, key := Classify(in)
		if kind != want[0] || key != want[1] {
			t.Errorf("Classify(%q) = %q, %q; want %q, %q", in, kind, key, want[0], want[1])
		}
	}
}

func TestStatements(t *testing.T) {
	found := readAll(t, sample)
	if found[0].Kind != KindHeader || found[len(found)-1].Kind != KindTrailer {
		t.Fatalf("first %s, last %s", found[0].Kind, found[len(found)-1].Kind)
	}
	if !strings.HasPrefix(found[len(found)-1].Lines[0], "DELIMITER ;") {
		t.Errorf("trailer starts with %q", found[len(found)-1].Lines[0])
	}
	other := 0
	for _, st := range found[1 : len(found)-1] {
		if st.Kind == KindOther {
			other++
		}
		if last := strings.TrimRight(st.Lines[len(st.Lines)-1], " \r\n"); !strings.HasSuffix(last, EndMark) {
			t.Errorf("statement at line %d ends with %q", st.Start, last)
		}
	}
	if other != 1 { // CREATE TABLE app.newt
		t.Errorf("%d other statements, want 1", other)
	}
}

func TestBlocks(t *testing.T) {
	data := blocksOf(t, sample)
	count := map[blockSummary]int{}
	for _, b := range data {
		count[b]++
	}
	if count[blockSummary{"app.a", "D"}] != 5 {
		t.Errorf("app.a delete blocks: %d, want 5", count[blockSummary{"app.a", "D"}])
	}
	if count[blockSummary{"app.t1,app.audit", "IU"}] != 1 { // the trigger statement
		t.Errorf("trigger block not found in %v", data)
	}
	if count[blockSummary{"other.skip", "I"}] != 1 {
		t.Errorf("other.skip block not found")
	}
	ids := map[uint32]bool{}
	for _, st := range readAll(t, sample) {
		if st.Kind == KindBlock {
			info, _ := ParseBlock(st.Lines, false)
			if info.FDE {
				ids[info.ServerID] = true
			}
		}
	}
	if !reflect.DeepEqual(ids, map[uint32]bool{101: true}) {
		t.Errorf("server ids %v", ids)
	}
}

func TestMatcher(t *testing.T) {
	m := NewTableMatcher([]string{"app.*", "other.skip"}, []string{"app.audit"})
	for table, want := range map[string]bool{"app.a": true, "other.skip": true, "app.audit": false,
		"mysql.user": false, "x.y": false} {
		if m.Match(table) != want {
			t.Errorf("Match(%s) = %v", table, !want)
		}
	}
	all := NewTableMatcher(nil, nil)
	if !all.Match("x.y") || all.Match("mysql.rds_heartbeat2") {
		t.Error("the empty matcher must match every table but system tables")
	}
}

func TestTableListFile(t *testing.T) {
	path := filepath.Join(t.TempDir(), "tables.txt")
	os.WriteFile(path, []byte("`App`.`A`\n\n# comment\napp.child  # trailing\n"), 0o644)
	got, err := ReadTableList([]string{path, "x.y,z.*"})
	if err != nil {
		t.Fatal(err)
	}
	if want := []string{"app.a", "app.child", "x.y", "z.*"}; !reflect.DeepEqual(got, want) {
		t.Errorf("got %v, want %v", got, want)
	}
}

func TestTableChoice(t *testing.T) {
	for _, c := range []struct {
		in     []string
		wanted bool
		tables []string
	}{{nil, false, nil}, {[]string{"all"}, true, nil}, {[]string{"App.A,b.*"}, true, []string{"app.a", "b.*"}}} {
		wanted, tables, err := TableChoice(c.in)
		if err != nil || wanted != c.wanted || len(tables) != len(c.tables) || (len(tables) > 0 && !reflect.DeepEqual(tables, c.tables)) {
			t.Errorf("TableChoice(%v) = %v, %v, %v", c.in, wanted, tables, err)
		}
	}
}

func TestFilterDeletes(t *testing.T) {
	out := filepath.Join(t.TempDir(), "deletes.sql")
	_, report := runFilter(t, FilterOptions{Output: out, Mode: "delete", Include: []string{"app.*"}})
	if !strings.Contains(report, "row blocks kept: 5") {
		t.Errorf("report:\n%s", report)
	}
	blocks := blocksOf(t, out)
	if len(blocks) != 5 {
		t.Fatalf("blocks %v", blocks)
	}
	for _, b := range blocks {
		if b != (blockSummary{"app.a", "D"}) {
			t.Errorf("block %v", b)
		}
	}
	s := text(t, out)
	for _, bad := range []string{"SQL_LOG_BIN", "CREATE TABLE"} {
		if strings.Contains(s, bad) {
			t.Errorf("output has %s", bad)
		}
	}
	if !strings.Contains(s, "GTID_NEXT='AUTOMATIC'") { // session state kept
		t.Error("session state lost")
	}
	if !strings.HasSuffix(strings.TrimSpace(s), "PSEUDO_SLAVE_MODE=0*/;") {
		t.Error("trailer lost")
	}
	if !strings.Contains(text(t, out+".skipped_statements.sql"), "CREATE TABLE app.newt") {
		t.Error("CREATE TABLE not in the skipped statements")
	}
}

func TestFilterInsupdKeepsOrderAndReportsMixed(t *testing.T) {
	out := filepath.Join(t.TempDir(), "insupd.sql")
	_, report := runFilter(t, FilterOptions{Output: out, Mode: "insupd", Include: []string{"app.a,app.parent,app.child,app.t1"}})
	if !strings.Contains(report, "mixed row blocks skipped: 1") {
		t.Errorf("report:\n%s", report)
	}
	var tables []string
	for _, b := range blocksOf(t, out) {
		tables = append(tables, b.tables)
	}
	if want := []string{"app.a", "app.a", "app.parent", "app.child", "app.parent", "app.parent"}; !reflect.DeepEqual(tables, want) {
		t.Errorf("tables %v, want %v", tables, want)
	}
	if !strings.Contains(text(t, out+".mixed_blocks.sql"), "# MIXED: insert app.audit, update app.t1") {
		t.Error("mixed block not explained")
	}
}

func TestFilterTransactionWithDroppedBlock(t *testing.T) {
	// BEGIN; DELETE app.a 6; INSERT app.parent 4; COMMIT: insert-only keeps the insert in a transaction
	out := filepath.Join(t.TempDir(), "parent.sql")
	runFilter(t, FilterOptions{Output: out, Mode: "insert", Include: []string{"app.parent"}})
	if b := blocksOf(t, out); len(b) != 2 {
		t.Errorf("blocks %v", b)
	}
	s := text(t, out)
	if strings.Count(s, "BEGIN\n/*!*/;") != 2 || strings.Count(s, "COMMIT/*!*/;") != 2 {
		t.Error("transactions not kept")
	}
}

func TestFilterSplit(t *testing.T) {
	out := filepath.Join(t.TempDir(), "split")
	runFilter(t, FilterOptions{Output: out, Exclude: []string{"app.t1", "app.audit"}, Split: true})
	entries, _ := os.ReadDir(out)
	var names []string
	for _, e := range entries {
		names = append(names, e.Name())
	}
	want := []string{"_filter_summary.txt", "_skipped_statements.sql", "app.a.sql", "app.child.sql", "app.newt.sql",
		"app.parent.sql", "other.skip.sql"}
	if !reflect.DeepEqual(names, want) {
		t.Fatalf("files %v, want %v", names, want)
	}
	if b := blocksOf(t, filepath.Join(out, "app.a.sql")); len(b) != 7 { // 5 deletes, 1 insert, 1 update
		t.Errorf("app.a blocks: %d", len(b))
	}
	for _, n := range names {
		if strings.HasPrefix(n, "_") {
			continue
		}
		s := text(t, filepath.Join(out, n))
		before, _, _ := strings.Cut(s, "BEGIN")
		if !strings.Contains(before, "BINLOG '") || !strings.Contains(s, "GTID_NEXT='AUTOMATIC'") {
			t.Errorf("%s lacks the format description or the session state", n)
		}
	}
}

func TestFilterTargetBinlog(t *testing.T) {
	dir := t.TempDir()
	out := filepath.Join(dir, "off.sql")
	runFilter(t, FilterOptions{Output: out, Mode: "delete", TargetBinlog: "off"})
	lines := strings.Split(strings.TrimRight(text(t, out), "\n"), "\n")
	if lines[0] != SQLLogBinOff || lines[len(lines)-1] != SQLLogBinRestore {
		t.Errorf("first %q, last %q", lines[0], lines[len(lines)-1])
	}
	// a file written with SQL_LOG_BIN=0 is turned on again
	on := filepath.Join(dir, "on.sql")
	runFilter(t, FilterOptions{Input: out, Output: on, Mode: "delete"})
	if strings.Contains(text(t, on), "SQL_LOG_BIN") {
		t.Error("SQL_LOG_BIN=0 kept")
	}
}

func TestStatementDML(t *testing.T) {
	cases := []struct{ text, db, verb, table string }{
		{"INSERT INTO t1 VALUES (1)", "app", "INSERT", "app.t1"},
		{"insert ignore into `db``x`.`t` set a=1", "", "INSERT", "db`x.t"},
		{"/* app=web */ UPDATE LOW_PRIORITY other.t2 SET a=1", "app", "UPDATE", "other.t2"},
		{"DELETE QUICK FROM `t3` WHERE 1", "app", "DELETE", "app.t3"},
		{"REPLACE t4 VALUES (1)", "x", "REPLACE", "x.t4"},
		{"LOAD DATA INFILE '/tmp/f' INTO TABLE t5", "x", "LOAD DATA", "x.t5"},
		{"CREATE TABLE t (a int)", "x", "", ""},
		{"ALTER TABLE t ADD COLUMN insert_at int", "x", "", ""},
	}
	for _, c := range cases {
		verb, table, ok := StatementDML(c.text, c.db)
		if ok != (c.verb != "") || verb != c.verb || table != c.table {
			t.Errorf("StatementDML(%q) = %q, %q, %v", c.text, verb, table, ok)
		}
	}
}

func TestStatementDMLIsAnErrorInTheReport(t *testing.T) {
	s := text(t, sample)
	cut := strings.Index(s[strings.Index(s, "BINLOG '"):], "# at ") + strings.Index(s, "BINLOG '")
	extra := "# at 1\nuse `app`/*!*/;\nBEGIN\n/*!*/;\n# at 2\nDELETE FROM t1 WHERE id > 5\n/*!*/;\n# at 3\nCOMMIT/*!*/;\n"
	dir := t.TempDir()
	in := filepath.Join(dir, "in.sql")
	os.WriteFile(in, []byte(s[:cut]+extra+s[cut:]), 0o644)
	code, report := runFilter(t, FilterOptions{Input: in, Output: filepath.Join(dir, "o.sql"), Mode: "delete"})
	if code != 1 {
		t.Errorf("exit code %d, want 1", code)
	}
	if !strings.Contains(report, "ERROR: 1 INSERT/UPDATE/DELETE statements were logged in STATEMENT format") ||
		!regexp.MustCompile(`DELETE\s+app\.t1\s+1`).MatchString(report) {
		t.Errorf("report:\n%s", report)
	}
}

func deletesFile(t *testing.T) (string, string) {
	dir := t.TempDir()
	path := filepath.Join(dir, "deletes.sql")
	runFilter(t, FilterOptions{Output: path, Mode: "delete", Include: []string{"app.*"}})
	return dir, path
}

func TestFileIndexAndFailedFile(t *testing.T) {
	dir, path := deletesFile(t)
	ix, err := NewFileIndex(path)
	if err != nil {
		t.Fatal(err)
	}
	if ix.Len() != 5 || !reflect.DeepEqual(ix.ServerIDs, map[uint32]bool{101: true}) || ix.PerKey.Get("app.a") != 5 {
		t.Fatalf("index: %d units, server ids %v", ix.Len(), ix.ServerIDs)
	}
	if ix.BinlogBlocks != 5 || len(ix.Columns["app.a"]) != 2 {
		t.Errorf("binlog blocks %d, columns %v", ix.BinlogBlocks, ix.Columns)
	}
	failed := map[int]Failure{1: {1032, 58, "Can't find record in 'a'"}, 3: {1032, 75, "Can't find record in 'a'"}}
	files, counts, err := WriteFailed(path, ix, failed, dir)
	if err != nil {
		t.Fatal(err)
	}
	if counts["app.a"] != 2 {
		t.Errorf("counts %v", counts)
	}
	s := text(t, files["app.a"])
	if !strings.Contains(s, "# ERROR 1032 at line 58 of deletes.sql") || !strings.Contains(s, "GTID_NEXT='AUTOMATIC'") {
		t.Errorf("failed file:\n%s", s)
	}
	again, err := NewFileIndex(files["app.a"])
	if err != nil || again.Len() != 2 {
		t.Errorf("the failed file has %d units (%v)", again.Len(), err)
	}
}

func TestFileIndexOfPlainStatements(t *testing.T) {
	dir := t.TempDir()
	path := filepath.Join(dir, "plain.sql")
	os.WriteFile(path, []byte("DELIMITER /*!*/;\n# at 1\nSET @@session.time_zone = '+00:00'/*!*/;\n"+
		"BEGIN\n/*!*/;\nINSERT INTO `db`.`t` (`id`) VALUES (1)\n/*!*/;\n"+
		"DELETE FROM `db`.`u` WHERE `id` = 2 LIMIT 1\n/*!*/;\nCOMMIT/*!*/;\nDELIMITER ;\n"), 0o644)
	ix, err := NewFileIndex(path)
	if err != nil {
		t.Fatal(err)
	}
	if ix.Len() != 2 || ix.BinlogBlocks != 0 || ix.PerKey.Get("db.t") != 1 || ix.PerKey.Get("db.u") != 1 {
		t.Fatalf("index: %d units, %d blocks, %v", ix.Len(), ix.BinlogBlocks, ix.Keys)
	}
	files, _, err := WriteFailed(path, ix, map[int]Failure{1: {1451, 7, "fk"}}, dir)
	if err != nil {
		t.Fatal(err)
	}
	s := text(t, files["db.u"])
	if !strings.Contains(s, "time_zone = '+00:00'") || !strings.Contains(s, "DELETE FROM `db`.`u`") || strings.Contains(s, "INSERT") {
		t.Errorf("failed file:\n%s", s)
	}
}

func TestStatementText(t *testing.T) {
	for _, st := range readAll(t, sample) {
		switch {
		case st.Kind == KindPersistent && strings.HasPrefix(st.Lines[0], "/*!\\C"):
			if got := sqlOf(st); got != "SET NAMES utf8mb4" {
				t.Errorf("charset command sent as %q", got)
			}
		case st.Kind == KindCommit:
			if got := sqlOf(st); got != "COMMIT" && !strings.HasPrefix(got, "ROLLBACK") {
				t.Errorf("commit sent as %q", got)
			}
		}
	}
	header := []string{"/*!50530 SET @@SESSION.PSEUDO_SLAVE_MODE=1*/;", "# a comment", "DELIMITER /*!*/;",
		"/*!40019 SET @@session.max_delayed_threads=0*/;"}
	if got := headerStatements(header); len(got) != 2 || strings.HasSuffix(got[0], ";") {
		t.Errorf("header statements %q", got)
	}
}

func TestStateFile(t *testing.T) {
	dir := t.TempDir()
	state := map[string]*FileState{"/x.sql": {Path: "/x.sql", Status: "partial", DoneLine: 7, Runs: 1}}
	if err := SaveState(dir, state); err != nil {
		t.Fatal(err)
	}
	got, err := LoadState(dir)
	if err != nil || !reflect.DeepEqual(got, state) {
		t.Errorf("got %v, %v", got, err)
	}
	if got, err := LoadState(filepath.Join(dir, "none")); err != nil || len(got) != 0 {
		t.Errorf("a missing state file gives %v, %v", got, err)
	}
}

func TestGTIDIn(t *testing.T) {
	for _, c := range []struct {
		gtid, set string
		want      bool
	}{{"ABC:5", "abc:1-10", true}, {"abc:5", "abc:5", true}, {"abc:11", "abc:1-10", false}, {"def:5", "abc:1-10", false}} {
		if GTIDIn(c.gtid, c.set) != c.want {
			t.Errorf("GTIDIn(%s, %s) != %v", c.gtid, c.set, c.want)
		}
	}
}

func TestVersions(t *testing.T) {
	if v, ok := VersionTuple("8.0.mysql_aurora.3.05.2"); !ok || v != [3]int{8, 0, 0} {
		t.Errorf("aurora version %v", v)
	}
	if v, ok := VersionTuple("8.0.36-28"); !ok || v != [3]int{8, 0, 36} {
		t.Errorf("version %v", v)
	}
	if v := BinlogServerVersion(binlog); v != "9.7.1" {
		t.Errorf("binlog server version %q", v)
	}
}

func TestTableMapColumns(t *testing.T) {
	columns := map[string][]byte{}
	for _, st := range readAll(t, sample) {
		if st.Kind == KindBlock {
			info, _ := ParseBlock(st.Lines, false)
			for k, v := range info.Columns {
				columns[k] = v
			}
		}
	}
	if !bytes.Equal(columns["app.a"], []byte{3, 15}) || !bytes.Equal(columns["app.child"], []byte{3, 3}) { // INT, VARCHAR
		t.Errorf("columns %v", columns)
	}
	// 3 columns: CHAR(10) (254, real type 0xfe), ENUM (254, real 0xf7), SET (254, real 0xf8)
	body := append(make([]byte, 8), []byte("\x02db\x00\x01t\x00\x03\xfe\xfe\xfe\x06\xfe\x28\xf7\x01\xf8\x01")...)
	got, err := TableMapColumns(body, 8+4+3)
	if err != nil || !bytes.Equal(got, []byte{254, 247, 248}) {
		t.Errorf("enum and set: %v, %v", got, err)
	}
}

func TestThrottleSleepEvery(t *testing.T) {
	th := &Throttle{o: ThrottleOptions{Sleep: time.Millisecond, SleepEvery: 3, MaxLag: -1, CheckInterval: time.Second}}
	if !th.Active() {
		t.Fatal("not active")
	}
	start := time.Now()
	for i := 0; i < 7; i++ {
		th.atCommit(context.Background(), func() bool { return false })
	}
	if th.commits != 7 || time.Since(start) < 2*time.Millisecond {
		t.Errorf("commits %d, slept %s", th.commits, time.Since(start))
	}
}

func TestParseValue(t *testing.T) {
	cases := []struct {
		in   string
		want Value
	}{
		{"NULL /* INT meta=0 nullable=1 is_null=1 */", Value{Null: true}},
		{"-1 (255) /* TINYINT */", Value{Kind: 'n', Text: "-1", Unsigned: "255"}},
		{"1.1                  /* FLOAT */", Value{Kind: 'n', Text: "1.1"}},
		{"b'00000101' /* SET */", Value{Kind: 'b', Text: "00000101"}},
		{"'quote\\' back\\\\ nl\\nTab\\tx: \\\\x41 \\x00\xe9' /* VARSTRING(200) */",
			Value{Kind: 's', Bytes: []byte("quote' back\\ nl\nTab\tx: \\x41 \x00\xe9")}},
		{"'a /* b */ c' /* VARSTRING */", Value{Kind: 's', Bytes: []byte("a /* b */ c")}},
	}
	for _, c := range cases {
		got, err := ParseValue(c.in)
		if err != nil || !got.equal(c.want) {
			t.Errorf("ParseValue(%q) = %+v, %v", c.in, got, err)
		}
	}
}

func TestRowEvents(t *testing.T) {
	lines := []string{"### INSERT INTO `app`.`t`", "### SET", "###   @1=1 /* INT */", "###   @2='a' /* VARSTRING */",
		"### UPDATE `app`.`t`", "### WHERE", "###   @1=1 /* INT */", "### SET", "###   @2='b' /* x */", "# at 500",
		"### DELETE FROM `app`.`t`", "### WHERE", "###   @1=1 /* INT */", "BEGIN", "COMMIT/*!*/;"}
	var events []RowEvent
	r := NewRowEvents(true, func(ev RowEvent) error { events = append(events, ev); return nil })
	for _, l := range lines {
		if err := r.Line(l); err != nil {
			t.Fatal(err)
		}
	}
	r.Flush()
	var kinds string
	for _, e := range events {
		kinds += string(e.Kind)
	}
	if kinds != "IUDBC" {
		t.Fatalf("kinds %q", kinds)
	}
	if len(events[0].After) != 2 || !events[0].After[2].equal(Value{Kind: 's', Bytes: []byte("a")}) {
		t.Errorf("insert %+v", events[0])
	}
	if len(events[1].Before) != 1 || len(events[1].After) != 1 || events[2].Table != "app.t" {
		t.Errorf("update %+v, delete %+v", events[1], events[2])
	}
}

func col(typ string) Column { return Column{Name: "c", Type: typ, Charset: "utf8mb4"} }

func TestConditions(t *testing.T) {
	unsigned := col("int")
	unsigned.Unsigned = true
	binary := Column{Name: "c", Type: "binary", Charset: "binary", Octets: 3}
	cases := []struct {
		got, want string
		key       bool
		c         Column
		v         Value
	}{
		{want: "`c` <=> 4294967295", c: unsigned, v: Value{Kind: 'n', Text: "-1", Unsigned: "4294967295"}},
		{want: "`c` <=> -1", c: col("int"), v: Value{Kind: 'n', Text: "-1", Unsigned: "4294967295"}},
		{want: "`c` <=> '2026-01-02'", c: col("date"), v: Value{Kind: 's', Bytes: []byte("2026:01:02")}},
		{want: "`c` <=> FROM_UNIXTIME(17.5)", c: col("timestamp"), v: Value{Kind: 'n', Text: "17.5"}},
		{want: "CAST(`c` AS BINARY) <=> X'6127'", c: col("varchar"), v: Value{Kind: 's', Bytes: []byte("a'")}},
		{want: "`c` IS NULL", c: col("int"), v: Value{Null: true}},
		{want: "`c` = 5", key: true, c: col("int"), v: Value{Kind: 'n', Text: "5"}},
		{want: "`c` = _utf8mb4 X'6162'", key: true, c: col("varchar"), v: Value{Kind: 's', Bytes: []byte("ab")}},
		{want: "`c` = _binary X'410000'", key: true, c: binary, v: Value{Kind: 's', Bytes: []byte("A")}},
	}
	for _, c := range cases {
		f := MatchCondition
		if c.key {
			f = KeyCondition
		}
		got, err := f(c.c, c.v)
		if err != nil || got != c.want {
			t.Errorf("%s %+v: %q, %v; want %q", c.c.Type, c.v, got, err, c.want)
		}
	}
	if _, err := MatchCondition(col("int"), Value{Kind: 'n', Text: "1);DROP"}); err == nil {
		t.Error("a value that is not a number must be refused")
	}
}

func TestLiterals(t *testing.T) {
	latin := col("varchar")
	latin.Charset = "latin1"
	enum, set := col("enum"), col("set")
	enum.Members, set.Members = []string{"x", "y"}, []string{"a", "b", "c"}
	cases := []struct {
		c    Column
		v    Value
		want string
	}{
		{col("varchar"), Value{Kind: 's', Bytes: []byte("it's é")}, "'it''s é'"},
		{col("varchar"), Value{Kind: 's', Bytes: []byte(`a\b`)}, "_utf8mb4 X'615c62'"},
		{col("varchar"), Value{Kind: 's', Bytes: []byte("a\nb")}, "_utf8mb4 X'610a62'"},
		{latin, Value{Kind: 's', Bytes: []byte{0xe9}}, "_latin1 X'e9'"},
		{enum, Value{Kind: 'n', Text: "2"}, "'y'"},
		{set, Value{Kind: 'b', Text: "00000101"}, "'a,c'"},
		{col("timestamp"), Value{Kind: 'n', Text: "1767323045.12"}, "'2026-01-02 03:04:05.12'"},
		{col("date"), Value{Kind: 's', Bytes: []byte("2026:01:02")}, "'2026-01-02'"},
		{col("json"), Value{Kind: 's', Bytes: []byte(`{"a": 1}`)}, `CAST('{"a": 1}' AS JSON)`},
		{Column{Name: "c", Type: "varbinary", Charset: "binary"}, Value{Kind: 's', Bytes: []byte("A")}, "X'41'"},
	}
	for _, c := range cases {
		if got, err := ValueLiteral(c.c, c.v); err != nil || got != c.want {
			t.Errorf("%s %+v: %q, %v; want %q", c.c.Type, c.v, got, err, c.want)
		}
	}
	if got := EnumMembers("enum('a','b''c')"); !reflect.DeepEqual(got, []string{"a", "b'c"}) {
		t.Errorf("members %q", got)
	}
}

func TestRowStatement(t *testing.T) {
	s := &TableSchema{Table: "db.t", SQL: "`db`.`t`", Key: []int{1}, Columns: map[int]Column{
		1: {Name: "id", Type: "int", Charset: "binary"}, 2: {Name: "v", Type: "varchar", Charset: "utf8mb4"}}}
	one, two := Value{Kind: 'n', Text: "1"}, Value{Kind: 'n', Text: "2"}
	a, b := Value{Kind: 's', Bytes: []byte("a")}, Value{Kind: 's', Bytes: []byte("b")}
	check := func(got string, err error, want string) {
		t.Helper()
		if err != nil || got != want {
			t.Errorf("got %q, %v; want %q", got, err, want)
		}
	}
	got, err := RowStatement(s, Insert, nil, Image{1: one, 2: a}, false, false)
	check(got, err, "INSERT INTO `db`.`t` (`id`, `v`) VALUES (1, 'a')")
	got, err = RowStatement(s, Update, Image{1: one, 2: a}, Image{1: one, 2: b}, false, false)
	check(got, err, "UPDATE `db`.`t` SET `v` = 'b' WHERE `id` = 1 LIMIT 1")
	got, err = RowStatement(s, Update, Image{1: one}, Image{1: one}, false, false)
	check(got, err, "")
	got, err = RowStatement(s, Delete, Image{1: two, 2: {Null: true}}, nil, true, false)
	check(got, err, "DELETE FROM `db`.`t` WHERE `id` = 2 AND `v` IS NULL LIMIT 1")
	got, err = RowStatement(s, Insert, nil, Image{1: one, 2: {Null: true}}, false, true)
	if err != nil || !strings.HasSuffix(got, "ON DUPLICATE KEY UPDATE `v` = VALUES(`v`)") {
		t.Errorf("idempotent insert %q", got)
	}
}

func TestDecodedLinesOfASQLFileKeepTransactions(t *testing.T) {
	needMysqlbinlog(t)
	var kinds string
	r := NewRowEvents(true, func(ev RowEvent) error { kinds += string(ev.Kind); return nil })
	rng := &Range{Files: []string{sample}, TmpDir: t.TempDir()}
	if err := rng.DecodedLines(context.Background(), quiet(), r.Line); err != nil {
		t.Fatal(err)
	}
	r.Flush()
	if !strings.HasPrefix(kinds, "B") || !strings.HasSuffix(kinds, "BDIC") || strings.Count(kinds, "B") != strings.Count(kinds, "C") {
		// the last transaction of sample.sql: DELETE app.a 6 and INSERT app.parent 4 together
		t.Errorf("kinds %q", kinds)
	}
}

func TestCounts(t *testing.T) {
	needMysqlbinlog(t)
	for _, in := range []string{sample, binlog} {
		var out bytes.Buffer
		rng := &Range{Files: []string{in}, TmpDir: t.TempDir()}
		if err := Counts(context.Background(), Env{Out: &out, Err: io.Discard}, rng, NewTableMatcher(nil, nil), false, ""); err != nil {
			t.Fatal(err)
		}
		rows := map[string]string{}
		for _, l := range strings.Split(out.String(), "\n") {
			if f := strings.Fields(l); len(f) >= 4 {
				rows[f[0]] = strings.Join(f[1:4], " ")
			}
		}
		if rows["app.a"] != "1 1 6" || rows["app.parent"] != "2 1 0" || rows["TOTAL"] != "7 3 6" {
			t.Errorf("%s: counts\n%s", in, out.String())
		}
	}
}

func prepare(t *testing.T, out string, o PrepareOptions) (int, string) {
	t.Helper()
	needMysqlbinlog(t)
	o.Range = &Range{Files: []string{binlog}, StartPosition: 198}
	o.Output = out
	if o.DeletesLayout == "" {
		o.DeletesLayout = "per-table"
	}
	if o.InsupdLayout == "" {
		o.InsupdLayout = "single"
	}
	if o.TargetBinlog == "" {
		o.TargetBinlog = "on"
	}
	var report bytes.Buffer
	code, err := Prepare(context.Background(), Env{Out: &report, Err: io.Discard}, o)
	if err != nil {
		t.Fatal(err)
	}
	return code, report.String()
}

func names(t *testing.T, dir string) []string {
	entries, err := os.ReadDir(dir)
	if err != nil {
		t.Fatal(err)
	}
	var out []string
	for _, e := range entries {
		out = append(out, e.Name())
	}
	sort.Strings(out)
	return out
}

func TestPrepareSurveyWithoutTables(t *testing.T) {
	out := filepath.Join(t.TempDir(), "survey")
	code, report := prepare(t, out, PrepareOptions{})
	if code != 0 || !reflect.DeepEqual(names(t, out), []string{"expected_rows.txt", "skipped_statements.sql", "summary.txt"}) {
		t.Fatalf("exit %d, files %v", code, names(t, out))
	}
	if !strings.Contains(report, "deletes: not requested (no --deletes): none written") {
		t.Errorf("report:\n%s", report)
	}
	if !regexp.MustCompile(`app\.a\s+1\s+1\s+6\s+-`).MatchString(text(t, filepath.Join(out, "expected_rows.txt"))) {
		t.Error("expected rows")
	}
}

func TestPrepareMatchesFilter(t *testing.T) {
	dir := t.TempDir()
	out := filepath.Join(dir, "job")
	code, _ := prepare(t, out, PrepareOptions{Deletes: []string{"app.*"}, Insupd: []string{"app.a,app.parent,app.child"}, KeepAll: true})
	want := []string{"all.sql", "deletes", "expected_rows.txt", "insupd.sql", "skipped_statements.sql", "summary.txt"}
	if code != 0 || !reflect.DeepEqual(names(t, out), want) {
		t.Fatalf("exit %d, files %v", code, names(t, out))
	}
	if got := names(t, filepath.Join(out, "deletes")); !reflect.DeepEqual(got, []string{"app.a.sql"}) {
		t.Errorf("deletes %v", got)
	}
	// the same file as extract (all.sql) + filter
	cmp := filepath.Join(dir, "cmp.sql")
	runFilter(t, FilterOptions{Input: filepath.Join(out, "all.sql"), Output: cmp, Mode: "insupd", Include: []string{"app.a,app.parent,app.child"}})
	if text(t, cmp) != text(t, filepath.Join(out, "insupd.sql")) {
		t.Error("prepare and filter differ")
	}
	rows := text(t, filepath.Join(out, "expected_rows.txt"))
	if !regexp.MustCompile(`app\.a\s+1\s+1\s+6\s+deletes, ins/upd`).MatchString(rows) ||
		!regexp.MustCompile(`app\.t1\s+0\s+1\s+0\s+-`).MatchString(rows) {
		t.Errorf("expected rows:\n%s", rows)
	}
}

func TestPrepareLayoutsAndSeparate(t *testing.T) {
	out := filepath.Join(t.TempDir(), "job")
	code, _ := prepare(t, out, PrepareOptions{Deletes: []string{"all"}, DeletesLayout: "single",
		Insupd: []string{"app.a,app.child"}, Separate: []string{"app.parent"}, NoCounts: true})
	want := []string{"deletes.sql", "insupd.sql", "insupd_separate", "skipped_statements.sql", "summary.txt"}
	if code != 0 || !reflect.DeepEqual(names(t, out), want) {
		t.Fatalf("exit %d, files %v", code, names(t, out))
	}
	if got := names(t, filepath.Join(out, "insupd_separate")); !reflect.DeepEqual(got, []string{"app.parent.sql"}) {
		t.Errorf("separate %v", got)
	}
	if strings.Contains(text(t, filepath.Join(out, "insupd.sql")), "app`.`parent") {
		t.Error("app.parent in insupd.sql")
	}
}

func TestPrepareRefusesADirectoryThatIsNotEmpty(t *testing.T) {
	needMysqlbinlog(t)
	dir := t.TempDir()
	os.WriteFile(filepath.Join(dir, "x"), []byte("x"), 0o644)
	_, err := Prepare(context.Background(), quiet(), PrepareOptions{Range: &Range{Files: []string{binlog}},
		Output: dir, Deletes: []string{"all"}, DeletesLayout: "per-table", InsupdLayout: "single", TargetBinlog: "on"})
	if err == nil {
		t.Error("prepare wrote into a directory that is not empty")
	}
}
