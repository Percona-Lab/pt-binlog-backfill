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

// testdata/origins/mysql-bin.000002 and .000003 are binlogs of a test replica (server_id 2, log_replica_updates=ON)
// of a primary (server_id 1):
//
//	000002: 10 replicated transactions; at 3078 replication stopped (a promotion) and 24 direct transactions:
//	        20 single-row INSERTs into app.orders and app.pay, UPDATE app.orders (3 rows), DELETE app.pay (1 row),
//	        ALTER TABLE app.orders, REPLACE into percona.heartbeat (an update)
//	000003: replication started again (a demotion): 20 replicated transactions; at 5948 an empty transaction with
//	        the primary's GTID committed on the replica; then 7 replicated transactions
package backfill

import (
	"bytes"
	"context"
	"io"
	"os"
	"path/filepath"
	"strings"
	"testing"
)

func TestOriginScanner(t *testing.T) {
	text := `DELIMITER /*!*/;
# at 4
#261218  3:09:20 server id 2  end_log_pos 127 CRC32 0x1 	Start: binlog v 4, server v 8.4.0 created 261218  3:09:20
# at 127
#261218  3:09:20 server id 2  end_log_pos 198 CRC32 0x1 	Previous-GTIDs
# at 198
#261218  3:09:21 server id 1  end_log_pos 277 CRC32 0x1 	GTID	last_committed=0	sequence_number=1
SET @@SESSION.GTID_NEXT= 'aaaaaaaa-0000-0000-0000-000000000001:5'/*!*/;
# at 277
#261218  3:09:21 server id 1  end_log_pos 348 CRC32 0x1 	Query	thread_id=1	exec_time=0	error_code=0
SET TIMESTAMP=1/*!*/;
BEGIN
/*!*/;
# at 348
#261218  3:09:21 server id 1  end_log_pos 400 CRC32 0x1 	Table_map: ` + "`app`.`t`" + ` mapped to number 90
# at 400
#261218  3:09:21 server id 1  end_log_pos 450 CRC32 0x1 	Write_rows: table id 90 flags: STMT_END_F
### INSERT INTO ` + "`app`.`t`" + `
### SET
###   @1=1
### INSERT INTO ` + "`app`.`t`" + `
### SET
###   @1=2
# at 450
#261218  3:09:21 server id 1  end_log_pos 481 CRC32 0x1 	Xid = 7
COMMIT/*!*/;
# at 481
#261218  3:09:25 server id 2  end_log_pos 560 CRC32 0x1 	GTID	last_committed=1	sequence_number=2
SET @@SESSION.GTID_NEXT= 'bbbbbbbb-0000-0000-0000-000000000002:1'/*!*/;
# at 560
#261218  3:09:25 server id 2  end_log_pos 700 CRC32 0x1 	Query	thread_id=9	exec_time=0	error_code=0
use ` + "`app`" + `/*!*/;
SET TIMESTAMP=2/*!*/;
ALTER TABLE t
  ADD COLUMN c INT
/*!*/;
# at 700
#261218  3:09:26 server id 2  end_log_pos 780 CRC32 0x1 	GTID	last_committed=2	sequence_number=3
SET @@SESSION.GTID_NEXT= 'bbbbbbbb-0000-0000-0000-000000000002:2'/*!*/;
# at 780
#261218  3:09:26 server id 2  end_log_pos 840 CRC32 0x1 	Query	thread_id=9	exec_time=0	error_code=0
BEGIN
/*!*/;
# at 840
#261218  3:09:26 server id 2  end_log_pos 900 CRC32 0x1 	Query	thread_id=9	exec_time=0	error_code=0
DELETE FROM t WHERE id=1
/*!*/;
# at 900
#261218  3:09:26 server id 2  end_log_pos 931 CRC32 0x1 	Xid = 8
COMMIT/*!*/;
# at 931
#261218  3:09:30 server id 2  end_log_pos 1000 CRC32 0x1 	GTID	last_committed=3	sequence_number=4
SET @@SESSION.GTID_NEXT= 'aaaaaaaa-0000-0000-0000-000000000001:6'/*!*/;
# at 1000
#261218  3:09:30 server id 2  end_log_pos 1060 CRC32 0x1 	Query	thread_id=9	exec_time=0	error_code=0
BEGIN
/*!*/;
# at 1060
#261218  3:09:30 server id 2  end_log_pos 1100 CRC32 0x1 	Query	thread_id=9	exec_time=0	error_code=0
COMMIT
/*!*/;
# at 1100
#261218  3:09:31 server id 2  end_log_pos 1150 CRC32 0x1 	Rotate to mysql-bin.000003  pos: 4
SET @@SESSION.GTID_NEXT= 'AUTOMATIC' /* added by mysqlbinlog */ /*!*/;
DELIMITER ;
# End of log file
`
	var got []*OriginTxn
	sc := &originScanner{localIDs: map[uint32]bool{}, emit: func(tx *OriginTxn) { got = append(got, tx) }}
	sc.startFile("mysql-bin.000002")
	for _, l := range strings.Split(text, "\n") {
		sc.line(l)
	}
	sc.close()
	if !sc.localIDs[2] || len(sc.localIDs) != 1 {
		t.Fatalf("local ids %v", sc.localIDs)
	}
	if len(got) != 4 {
		t.Fatalf("got %d transactions", len(got))
	}
	want := []struct {
		pos, end int64
		id       uint32
		gtid     string
	}{
		{198, 481, 1, "aaaaaaaa-0000-0000-0000-000000000001:5"},
		{481, 700, 2, "bbbbbbbb-0000-0000-0000-000000000002:1"},
		{700, 931, 2, "bbbbbbbb-0000-0000-0000-000000000002:2"},
		{931, 1100, 2, "aaaaaaaa-0000-0000-0000-000000000001:6"},
	}
	for i, w := range want {
		g := got[i]
		if g.Pos != w.pos || g.End != w.end || g.ServerID != w.id || g.GTID != w.gtid {
			t.Errorf("trx %d: %d-%d id %d %s, want %+v", i, g.Pos, g.End, g.ServerID, g.GTID, w)
		}
	}
	if c := got[0].Rows["app.t"]; c == nil || *c != [3]int{2, 0, 0} {
		t.Errorf("rows %v", got[0].Rows)
	}
	if len(got[1].DDL) != 1 || got[1].DDL[0] != "(app) ALTER TABLE t ADD COLUMN c INT" {
		t.Errorf("ddl %q", got[1].DDL)
	}
	if c := got[2].Statements["app.t"]; c == nil || *c != [3]int{0, 0, 1} {
		t.Errorf("statements %v", got[2].Statements)
	}
	if !got[3].Empty() || got[2].Empty() {
		t.Errorf("empty: %v %v", got[3].Empty(), got[2].Empty())
	}
}

func originsOf(t *testing.T, o OriginsOptions) *OriginsResult {
	t.Helper()
	res, err := ScanOrigins(context.Background(), Env{Out: io.Discard, Err: io.Discard}, o)
	if err != nil {
		t.Fatal(err)
	}
	return res
}

func TestOriginsReplicaPromotedAndDemoted(t *testing.T) {
	needMysqlbinlog(t)
	files := []string{"testdata/origins/mysql-bin.*"}
	res := originsOf(t, OriginsOptions{Range: &Range{Files: files}})
	if len(res.LocalIDs) != 1 || res.LocalIDs[0] != 2 {
		t.Fatalf("local ids %v", res.LocalIDs)
	}
	type run struct {
		id          uint32
		local       bool
		first, last string
		firstPos    int64
		lastEnd     int64
		trx, empty  int
	}
	var got []run
	for _, r := range res.Runs {
		got = append(got, run{r.ServerID, r.Local, r.FirstFile, r.LastFile, r.FirstPos, r.LastEnd, r.Trx, r.Empty})
	}
	want := []run{
		{1, false, "mysql-bin.000002", "mysql-bin.000002", 238, 3078, 10, 0},
		{2, true, "mysql-bin.000002", "mysql-bin.000002", 3078, 9819, 24, 0}, // promoted
		{1, false, "mysql-bin.000003", "mysql-bin.000003", 238, 5948, 20, 0}, // demoted
		{2, true, "mysql-bin.000003", "mysql-bin.000003", 5948, 6168, 1, 1},  // empty GTID committed locally
		{1, false, "mysql-bin.000003", "mysql-bin.000003", 6168, 8186, 7, 0},
	}
	if len(got) != len(want) {
		t.Fatalf("runs:\n%+v\nwant\n%+v", got, want)
	}
	for i := range want {
		if got[i] != want[i] {
			t.Errorf("run %d: %+v, want %+v", i+1, got[i], want[i])
		}
	}
	direct := res.Runs[1]
	for table, w := range map[string][3]int{"app.orders": {10, 3, 0}, "app.pay": {10, 0, 1},
		"percona.heartbeat": {0, 1, 0}} {
		if c := direct.Rows[table]; c == nil || *c != w {
			t.Errorf("%s: %v, want %v", table, c, w)
		}
	}
	if direct.DDLCount != 1 || !strings.Contains(direct.DDL[0], "ALTER TABLE app.orders ADD COLUMN note") {
		t.Errorf("ddl %q", direct.DDL)
	}

	// the heartbeat transaction at the end of the direct run is left out
	res = originsOf(t, OriginsOptions{Range: &Range{Files: files}, Ignore: []string{"percona.*"}})
	if res.Runs[1].Trx != 23 || res.Runs[1].LastEnd != 9504 || res.Ignored[2] != 1 {
		t.Errorf("with --ignore-tables: trx %d end %d ignored %v", res.Runs[1].Trx, res.Runs[1].LastEnd, res.Ignored)
	}

	// the same binlogs, seen from the primary's server_id
	res = originsOf(t, OriginsOptions{Range: &Range{Files: files}, LocalServerID: 1})
	if !res.Runs[0].Local || res.Runs[1].Local {
		t.Errorf("--local-server-id 1: %v %v", res.Runs[0].Local, res.Runs[1].Local)
	}

	// a range: the direct run only
	res = originsOf(t, OriginsOptions{Range: &Range{Files: files, StartFile: "mysql-bin.000002",
		StartPosition: 3078, StopFile: "mysql-bin.000002", StopPosition: 9819}})
	if len(res.Runs) != 1 || res.Runs[0].Trx != 24 || !res.Runs[0].Local {
		t.Errorf("range: %+v", res.Runs)
	}
}

func TestOriginsReport(t *testing.T) {
	needMysqlbinlog(t)
	var out bytes.Buffer
	direct, err := Origins(context.Background(), Env{Out: &out, Err: io.Discard},
		OriginsOptions{Range: &Range{Files: []string{"testdata/origins/mysql-bin.*"}}})
	if err != nil {
		t.Fatal(err)
	}
	text := out.String()
	if direct != 2 {
		t.Errorf("direct runs %d", direct)
	}
	for _, want := range []string{
		"this instance's server_id: 2 (from the binlog files)",
		"run 2: DIRECT WRITES, server_id 2, 24 transactions",
		"pt-binlog-backfill extract testdata/origins/mysql-bin.* --start-file mysql-bin.000002 --start-position 3078 " +
			"--stop-file mysql-bin.000002 --stop-position 9819 --keep-gtids -o run2.sql",
		"pt-binlog-backfill apply run2.sql --target <this instance's source>",
		"SELECT GTID_SUBTRACT('633fa3fe-fa90-11f1-a431-0d4d5be36241:2-25', @@gtid_executed);",
		"the file runs the 1 DDL statement(s) above too",
		"empty transactions: 1",
	} {
		if !strings.Contains(text, want) {
			t.Errorf("report lacks %q:\n%s", want, text)
		}
	}
	if strings.Contains(text, "--start-position 5948") {
		t.Errorf("a replay line for a run of empty transactions:\n%s", text)
	}
}

func TestOriginRunGTIDSet(t *testing.T) {
	r := &OriginRun{UUIDs: []string{"aaa", "bbb"}, GTIDs: map[string][]int64{"aaa": {4, 1, 2, 3, 7, 9, 10}, "bbb": {5}}}
	if got := r.GTIDSet(); got != "aaa:1-4:7:9-10,bbb:5" {
		t.Errorf("GTIDSet %q", got)
	}
}

func TestReplayHint(t *testing.T) {
	hint := func(r *OriginRun) string {
		var out bytes.Buffer
		replayHint(Env{Out: &out, Err: io.Discard}, 3, r, "binlogs/mysql-bin.*")
		return out.String()
	}
	base := func() *OriginRun {
		return &OriginRun{FirstFile: "mysql-bin.000018", FirstPos: 3770, LastFile: "mysql-bin.000018", LastEnd: 5062,
			Trx: 4, UUIDs: []string{"e2bc"}, GTIDs: map[string][]int64{"e2bc": {1, 2, 3, 4}},
			Rows: map[string]*[3]int{}, Statements: map[string]*[3]int{}}
	}
	rng := "--start-file mysql-bin.000018 --start-position 3770 --stop-file mysql-bin.000018 --stop-position 5062"

	// GTIDs: keep them, apply on the source
	text := hint(base())
	for _, want := range []string{"extract binlogs/mysql-bin.* " + rng + " --keep-gtids -o run3.sql",
		"apply run3.sql --target <this instance's source>", "GTID_SUBTRACT('e2bc:1-4', @@gtid_executed)"} {
		if !strings.Contains(text, want) {
			t.Errorf("GTID hint lacks %q:\n%s", want, text)
		}
	}
	if strings.Contains(text, "note:") {
		t.Errorf("notes without DDL or statements:\n%s", text)
	}

	// no GTIDs: binary log off, apply on each server
	r := base()
	r.UUIDs, r.GTIDs, r.Anonymous = nil, map[string][]int64{}, 4
	text = hint(r)
	for _, want := range []string{"extract binlogs/mysql-bin.* " + rng + " --target-binlog off -o run3.sql",
		"apply run3.sql --target <each server that lacks the changes>", "These transactions have no GTIDs"} {
		if !strings.Contains(text, want) {
			t.Errorf("anonymous hint lacks %q:\n%s", want, text)
		}
	}
	if strings.Contains(text, "--keep-gtids") {
		t.Errorf("--keep-gtids without GTIDs:\n%s", text)
	}

	// DDL, statement-format changes, ignored transactions inside the range
	r = base()
	r.DDLCount, r.IgnoredInside = 2, 1
	r.Statements["app.t"] = &[3]int{1, 0, 2}
	text = hint(r)
	for _, want := range []string{"runs the 2 DDL statement(s)", "3 change(s) were logged as statements",
		"1 transaction(s) left out by --ignore-tables"} {
		if !strings.Contains(text, want) {
			t.Errorf("hint lacks %q:\n%s", want, text)
		}
	}
}

func TestFilesPattern(t *testing.T) {
	if got := filesPattern([]string{"b/mysql-bin.000012", "b/mysql-bin.000013"}); got != "b/mysql-bin.*" {
		t.Errorf("pattern %q", got)
	}
	if got := filesPattern([]string{"b/mysql-bin.000012", "c/mysql-bin.000013"}); got != "FILES" {
		t.Errorf("pattern %q", got)
	}
}

func TestPrepareAllSQLTargetBinlogOff(t *testing.T) {
	needMysqlbinlog(t)
	for _, tb := range []string{"on", "off"} {
		out := filepath.Join(t.TempDir(), "job")
		_, err := Prepare(context.Background(), Env{Out: io.Discard, Err: io.Discard}, PrepareOptions{
			Range: &Range{Files: []string{binlog}}, Output: out, KeepAll: true, TargetBinlog: tb, NoCounts: false})
		if err != nil {
			t.Fatal(err)
		}
		data, err := os.ReadFile(filepath.Join(out, "all.sql"))
		if err != nil {
			t.Fatal(err)
		}
		text := string(data)
		off := strings.HasPrefix(text, SQLLogBinOff+"\n") && strings.Contains(text, SQLLogBinRestore)
		if off != (tb == "off") {
			t.Errorf("--target-binlog %s: SQL_LOG_BIN=0 in all.sql is %v", tb, off)
		}
	}
}
