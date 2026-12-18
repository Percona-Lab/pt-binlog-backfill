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

// pt-binlog-backfill replays chosen row changes from MySQL binary logs onto another server: some tables only, and
// some change types only (for example the DELETEs first, then the INSERTs and UPDATEs), after a failover,
// blue/green switchover or rollback. It checks the target before and after.
package main

import (
	"context"
	"errors"
	"flag"
	"fmt"
	"io"
	"os"
	"os/signal"
	"path/filepath"
	"runtime"
	"strings"
	"sync/atomic"
	"time"

	"github.com/percona/percona-toolkit/src/go/pt-binlog-backfill/backfill"
)

const toolName = "pt-binlog-backfill"

// Set with -ldflags "-X main.Version=... -X main.Commit=... -X main.Build=...", as for the other toolkit tools.
var (
	Version = "0.4.0"
	Commit  = "unknown"
	Build   = "unknown"
)

// Exit codes.
const (
	exitOK      = 0
	exitDiffers = 1 // failures, differences, conflicts, statement-format changes left out
	exitError   = 2 // an error, or a check stopped the run
	exitPartial = 3 // a file did not finish, or some tables could not be checked
)

type listFlag []string

func (l *listFlag) String() string     { return strings.Join(*l, ",") }
func (l *listFlag) Set(v string) error { *l = append(*l, v); return nil }

type options struct {
	// connection defaults
	host, port, user, password, socket, defaultsFile, charset, sslMode string
	passwordSet, askPass                                               bool
	connectTimeout                                                     int
	target, source                                                     string
	replicas                                                           listFlag
	mysqlbinlog                                                        string
	help                                                               bool

	// range
	startFile, stopFile, startDatetime, stopDatetime, includeGTIDs, excludeGTIDs, tmpDir string
	startPosition, stopPosition                                                          int64

	// commands
	output, mode, deletesLayout, insupdLayout, targetBinlog, logDir, schemaCheck, where string
	gtid, datetime, fromFile, toFile, dir                                               string
	include, exclude, deletes, insupd, separate                                         listFlag
	split, keepAll, noCounts, keepGTIDs, overwrite, execute, stopOnError, idempotent    bool
	includeFailed, resume, restart, allTables, types                                    bool
	show, batchRows, sleepEvery, maxLag, maxThreadsRunning, localServerID               int
	ignoreTables                                                                        listFlag
	details                                                                             bool
	sleep, checkInterval                                                                float64
}

type command struct {
	name, summary, usage string
	flags                func(fs *flag.FlagSet, o *options)
	run                  func(ctx context.Context, c *cli, args []string) (int, error)
}

const connectionHelp = `
Connection (defaults for --target, --source and --replica DSNs):
  -h, --host HOST           -P, --port PORT          -u, --user USER
  -p, --password PASS       -S, --socket FILE        -A, --charset CHARSET
  -F, --defaults-file FILE  Read user, password, host, port and socket from its [client] section
                            (default ~/.my.cnf when it exists)
  --ask-pass                Prompt for the password
  --ssl-mode MODE           disabled, preferred (default), required, verify_identity
  --connect-timeout SECS    Connection timeout (default 5)
`

const rangeHelp = `
Range (binlog coordinates, GTIDs or UTC times; combine as needed):
  FILES                     Binary log files, such as binlogs/mysql-bin.0001* (sorted by number)
  --start-file NAME         First binlog file of the range (base name)
  --start-position N        Start position in the first file
  --stop-file NAME          Last binlog file of the range
  --stop-position N         Stop position in the last file
  --start-datetime TIME     'YYYY-MM-DD HH:MM:SS', UTC
  --stop-datetime TIME      'YYYY-MM-DD HH:MM:SS', UTC
  --include-gtids SET       Only these GTIDs, such as uuid:1000-2000
  --exclude-gtids SET       Leave these GTIDs out
`

const usageText = `Usage:
  pt-binlog-backfill COMMAND [OPTIONS] [ARGUMENTS]

Replays chosen row changes from MySQL binary logs onto another server: some tables only, and
some change types only (for example the DELETEs first, then the INSERTs and UPDATEs). Typical
case: after a failover, blue/green switchover or rollback, the changes written on the new
primary (the source) after a point in time must be copied to another server (the target).
Ranges are given with binlog coordinates, GTIDs or UTC times. Only row-based events
(binlog_format=ROW) are replayed.

Commands:
  download    Copy binary logs from a server (read-only)
  locate      Find the file and position of a GTID or a UTC time
  origins     Find the periods of direct writes (not replicated) in an instance's binlogs
  prepare     Extract and filter in one pass: delete files, an insert/update file, row counts
  extract     Binlog files to one replayable SQL file, for a range
  counts      Rows inserted, updated and deleted per table
  filter      Keep chosen change types and tables of a SQL file
  conflicts   Before applying: rows on the target that differ from what the changes expect (read-only)
  apply       Run SQL files on the target (a dry run unless --execute)
  verify      Check that the target holds the final state of every row the binlogs changed (read-only)
  to-sql      Write the row changes as plain INSERT, UPDATE and DELETE statements
  decode      Show the rows of a SQL file in readable form

Run 'pt-binlog-backfill COMMAND --help' for the options of a command.

Only "apply --execute" changes data, and only on the --target server. Every other command reads
files or runs read-only statements. Reading binlogs needs mysqlbinlog (8.0 or newer is best).

Servers are Percona Toolkit DSNs: h=host,P=3306,u=user,p=pass,S=socket,F=defaults-file,A=charset.

  --mysqlbinlog PATH        The mysqlbinlog program (default: mysqlbinlog in PATH)
  --config FILE[,FILE]      Read these configuration files instead of the defaults (must be first)
  --version                 Show the version and exit
  --help                    Show this help and exit

Configuration files: /etc/percona-toolkit/percona-toolkit.conf,
/etc/percona-toolkit/pt-binlog-backfill.conf, ~/.percona-toolkit.conf, ~/.pt-binlog-backfill.conf
(one option per line, e.g. "user=percona"; options a command does not have are ignored).

Exit status: 0 done; 1 failures, differences, conflicts, or statement-format changes left out
(origins: direct writes found); 2 error, or a safety check stopped the run; 3 a file did not
finish, or some tables could not be checked.
`

func rangeFlags(fs *flag.FlagSet, o *options) {
	fs.StringVar(&o.startFile, "start-file", "", "")
	fs.Int64Var(&o.startPosition, "start-position", 0, "")
	fs.StringVar(&o.stopFile, "stop-file", "", "")
	fs.Int64Var(&o.stopPosition, "stop-position", 0, "")
	fs.StringVar(&o.startDatetime, "start-datetime", "", "")
	fs.StringVar(&o.stopDatetime, "stop-datetime", "", "")
	fs.StringVar(&o.includeGTIDs, "include-gtids", "", "")
	fs.StringVar(&o.excludeGTIDs, "exclude-gtids", "", "")
	fs.StringVar(&o.tmpDir, "tmp-dir", "", "")
}

func tableFlags(fs *flag.FlagSet, o *options) {
	fs.Var(&o.include, "include", "")
	fs.Var(&o.exclude, "exclude", "")
}

func targetBinlogFlag(fs *flag.FlagSet, o *options) {
	fs.StringVar(&o.targetBinlog, "target-binlog", "on", "")
}

func rowsFlags(fs *flag.FlagSet, o *options) {
	rangeFlags(fs, o)
	tableFlags(fs, o)
	fs.StringVar(&o.target, "target", "", "")
	fs.IntVar(&o.show, "show", 20, "")
	fs.IntVar(&o.batchRows, "batch-rows", 200, "")
	fs.StringVar(&o.output, "output", "", "")
	fs.StringVar(&o.output, "o", "", "")
}

var commands = []*command{
	{
		name: "download", summary: "Copy binary logs from a server (read-only)",
		usage: `Usage: pt-binlog-backfill download --source DSN --from-file NAME [OPTIONS]

Copies binary logs from a server with mysqlbinlog --read-from-remote-server --raw (it only
reads; RDS and Aurora work too). The user needs REPLICATION SLAVE and REPLICATION CLIENT.

  --source DSN              The server to copy from (h=host,P=3306,u=user,...)
  --from-file NAME          First binlog to copy, such as mysql-bin-changelog.000123
  --to-file NAME            Last binlog to copy (default: up to the current one)
  --dir DIR                 Where to write them (default .)
  --overwrite               Copy again files that are already there
` + connectionHelp,
		flags: func(fs *flag.FlagSet, o *options) {
			fs.StringVar(&o.source, "source", "", "")
			fs.StringVar(&o.fromFile, "from-file", "", "")
			fs.StringVar(&o.toFile, "to-file", "", "")
			fs.StringVar(&o.dir, "dir", ".", "")
			fs.BoolVar(&o.overwrite, "overwrite", false, "")
		},
		run: runDownload,
	},
	{
		name: "locate", summary: "Find the file and position of a GTID or a UTC time",
		usage: `Usage: pt-binlog-backfill locate FILES (--gtid UUID:N | --datetime TIME)

  --gtid UUID:N             The transaction to find
  --datetime TIME           'YYYY-MM-DD HH:MM:SS' UTC: the first transaction at or after it
`,
		flags: func(fs *flag.FlagSet, o *options) {
			fs.StringVar(&o.gtid, "gtid", "", "")
			fs.StringVar(&o.datetime, "datetime", "", "")
		},
		run: runLocate,
	},
	{
		name: "origins", summary: "Find the periods of direct writes (not replicated) in an instance's binlogs",
		usage: `Usage: pt-binlog-backfill origins FILES [RANGE] [OPTIONS]

Reads an instance's binlogs and groups the transactions into runs by the server_id where each
was first written. A replica that logs what it replicates (log_replica_updates=ON) keeps the
primary's server_id on those events; changes written directly on the instance get its own
server_id. A run of its own server_id (marked *) is a period of direct writes: for example from
the position where a replica was promoted and took writes, to where it was demoted. For each
such run it gives the positions, times, tables, and how to replay it on the other servers
(with its GTIDs on the source, or with the binary log off on each server).
It only reads files.

  --local-server-id N       The instance's server_id (default: from the binlog files, the
                            server_id that wrote them)
  --ignore-tables TABLES    Transactions that change only these tables are left out, such as
                            percona.heartbeat,mysql.rds_heartbeat2 (file or comma list of
                            db.table or db.*, repeatable)
  --details                 Also list the tables of the replicated runs

Exit status: 0 no direct writes found; 1 direct writes found; 2 error.
` + rangeHelp,
		flags: func(fs *flag.FlagSet, o *options) {
			rangeFlags(fs, o)
			fs.IntVar(&o.localServerID, "local-server-id", 0, "")
			fs.Var(&o.ignoreTables, "ignore-tables", "")
			fs.BoolVar(&o.details, "details", false, "")
		},
		run: runOrigins,
	},
	{
		name: "prepare", summary: "Extract and filter in one pass",
		usage: `Usage: pt-binlog-backfill prepare FILES [RANGE] -o DIR [--deletes TABLES] [--insupd TABLES]

Reads the binlogs once and writes the replay files. Only what is asked is written: without
--deletes, no delete file; without --insupd, no insert/update file; with neither, only the row
counts per table (a first look to agree on the tables).

  -o, --output DIR          Directory to write (must be empty, or --overwrite)
  --deletes TABLES          Tables whose DELETEs to replay: file or comma list of db.table or
                            db.*, or 'all' (repeatable)
  --insupd TABLES           Tables whose INSERTs and UPDATEs to replay, or 'all'
  --insupd-separate TABLES  Large tables whose INSERTs and UPDATEs get one file each
  --deletes-layout L        per-table (default: deletes/<db.table>.sql) or single (deletes.sql)
  --insupd-layout L         per-table (default: insupd/<db.table>.sql) or single (insupd.sql:
                            every table in one file, in the original order, which keeps
                            parents before children and transactions across tables whole)
  --keep-all                Also write all.sql, every change of the range
  --no-counts               Do not count rows (that reads the binlogs a second time)
  --keep-gtids              Keep the source GTIDs (default: the target gives new GTIDs)
  --target-binlog on|off    on (default): the target logs the replayed changes; off: SQL_LOG_BIN=0
  --overwrite               Write into a directory that is not empty
` + rangeHelp,
		flags: func(fs *flag.FlagSet, o *options) {
			rangeFlags(fs, o)
			fs.StringVar(&o.output, "output", "", "")
			fs.StringVar(&o.output, "o", "", "")
			fs.Var(&o.deletes, "deletes", "")
			fs.Var(&o.insupd, "insupd", "")
			fs.Var(&o.separate, "insupd-separate", "")
			fs.StringVar(&o.deletesLayout, "deletes-layout", "per-table", "")
			fs.StringVar(&o.insupdLayout, "insupd-layout", "per-table", "")
			fs.BoolVar(&o.keepAll, "keep-all", false, "")
			fs.BoolVar(&o.noCounts, "no-counts", false, "")
			fs.BoolVar(&o.keepGTIDs, "keep-gtids", false, "")
			fs.BoolVar(&o.overwrite, "overwrite", false, "")
			targetBinlogFlag(fs, o)
		},
		run: runPrepare,
	},
	{
		name: "extract", summary: "Binlog files to one replayable SQL file",
		usage: `Usage: pt-binlog-backfill extract FILES [RANGE] -o FILE

  -o, --output FILE         SQL file to write
  --keep-gtids              Keep the source GTIDs (default: --skip-gtids, the target gives new GTIDs)
  --target-binlog on|off    on (default): the target logs the changes; off: SQL_LOG_BIN=0
` + rangeHelp,
		flags: func(fs *flag.FlagSet, o *options) {
			rangeFlags(fs, o)
			fs.StringVar(&o.output, "output", "", "")
			fs.StringVar(&o.output, "o", "", "")
			fs.BoolVar(&o.keepGTIDs, "keep-gtids", false, "")
			targetBinlogFlag(fs, o)
		},
		run: runExtract,
	},
	{
		name: "counts", summary: "Rows inserted, updated and deleted per table",
		usage: `Usage: pt-binlog-backfill counts FILES [RANGE] [OPTIONS]

FILES are binlogs, or SQL files (replay files, failed files) or directories of them.

  --include TABLES          Tables to count: file or comma list of db.table or db.* (repeatable)
  --exclude TABLES          Tables to leave out
  --all-tables              Count system tables too
  -o, --output FILE         Also write the counts to this file
  --tmp-dir DIR             Where to write temporary binlogs for SQL files
` + rangeHelp,
		flags: func(fs *flag.FlagSet, o *options) {
			rangeFlags(fs, o)
			tableFlags(fs, o)
			fs.BoolVar(&o.allTables, "all-tables", false, "")
			fs.StringVar(&o.output, "output", "", "")
			fs.StringVar(&o.output, "o", "", "")
		},
		run: runCounts,
	},
	{
		name: "filter", summary: "Keep chosen change types and tables of a SQL file",
		usage: `Usage: pt-binlog-backfill filter INPUT -o OUTPUT [OPTIONS]

INPUT is a SQL file from extract (or from mysqlbinlog).

  -o, --output PATH         SQL file to write, or a directory with --split
  --mode MODE               delete, insert, update, insupd (default all), insdel, all
  --include TABLES          Tables to keep: file or comma list of db.table or db.* (repeatable)
  --exclude TABLES          Tables to drop (repeatable)
  --split                   One file per table in the --output directory (loses the order
                            across tables)
  --target-binlog on|off    on (default): remove SQL_LOG_BIN=0 so the target logs the changes
`,
		flags: func(fs *flag.FlagSet, o *options) {
			tableFlags(fs, o)
			fs.StringVar(&o.output, "output", "", "")
			fs.StringVar(&o.output, "o", "", "")
			fs.StringVar(&o.mode, "mode", "all", "")
			fs.BoolVar(&o.split, "split", false, "")
			targetBinlogFlag(fs, o)
		},
		run: runFilter,
	},
	{
		name: "conflicts", summary: "Rows on the target that differ from what the changes expect",
		usage: `Usage: pt-binlog-backfill conflicts FILES [RANGE] --target DSN [OPTIONS]

Before applying: for the first change of every row, checks that the target is in the state it
expects. The row to update or delete must be there with the values it had before the change,
and the row to insert must not be there yet. FILES are replay files or directories (checked in
the order given), or binlogs with a range. Only SELECTs run, in a read-only session.

  CHANGED  the row was changed on the target: replaying overwrites (or deletes) that change
  MISSING  the row to update or delete is not on the target (error 1032)
  EXISTS   the key of a row to insert is taken by a different row (error 1062)
  SAME     the row to insert is already there with the same values (applied before)

  --target DSN              The server to check (h=host,P=3306,u=user,...)
  --include TABLES          Tables to check: file or comma list of db.table or db.* (repeatable)
  --exclude TABLES          Tables to leave out
  --show N                  Rows to show on the screen (default 20)
  --batch-rows N            Rows per check query (default 200)
  -o, --output FILE         Also write the report, with every row, to this file
  --tmp-dir DIR             Where to write temporary binlogs for SQL files
` + rangeHelp + connectionHelp,
		flags: rowsFlags,
		run:   runConflicts,
	},
	{
		name: "apply", summary: "Run SQL files on the target (a dry run unless --execute)",
		usage: `Usage: pt-binlog-backfill apply FILES --target DSN [--execute] [OPTIONS]

Runs SQL files (replay files, failed files, to-sql files, or directories of them) on the target,
one session per file, in name order. Without --execute it only checks: it reads the files and
runs read-only checks on the target. Before applying, it stops if the target is read-only, if
its server_id wrote the binlogs (it looks like the source), or if a table's columns differ from
the binlog's (see --schema-check). Every failed row change is written, with its error, to
<log dir>/<file>/<db.table>.failed.sql, a file that runs on its own.

  --target DSN              The server to change (h=host,P=3306,u=user,...)
  --execute                 Really run the files. Without it: checks and a dry run only
  --log-dir DIR             Logs, summary, state and failed files (default apply_logs)
  --stop-on-error           Stop at the first error (default: go on, and report every error)
  --idempotent              SET rbr_exec_mode=IDEMPOTENT: missing rows and duplicate keys are
                            skipped silently (a multi-row delete then deletes the rows that
                            exist); those errors are not reported
  --include-failed          Also run *.failed.sql files found in directories
  --resume                  Continue after an interruption: skip the files that are done, and
                            run the rest of a partly applied file from the transaction after
                            its last committed one
  --restart                 Apply files again from the start although they were applied
                            (their old logs are kept)
  --schema-check MODE       stop (default), warn or off: compare the binlog's column count and
                            types with the target's tables

Throttling (between transactions):
  --sleep SECS              Sleep SECS every --sleep-every transactions
  --sleep-every N           Transactions between sleeps (default 1)
  --max-lag SECS            Pause while a --replica is more than SECS seconds behind, or its
                            replication is not running
  --replica DSN             A replica to watch: DSN or host[:port] (repeatable); the target's
                            user and password are used
  --max-threads-running N   Pause while the target has more Threads_running
  --check-interval SECS     Seconds between checks (default 1)

Ctrl-C stops after the current statement and rolls back the open transaction; run again with
--resume to continue. A second Ctrl-C cancels the running statement.
` + connectionHelp,
		flags: func(fs *flag.FlagSet, o *options) {
			fs.StringVar(&o.target, "target", "", "")
			fs.BoolVar(&o.execute, "execute", false, "")
			fs.StringVar(&o.logDir, "log-dir", "apply_logs", "")
			fs.BoolVar(&o.stopOnError, "stop-on-error", false, "")
			fs.BoolVar(&o.idempotent, "idempotent", false, "")
			fs.BoolVar(&o.includeFailed, "include-failed", false, "")
			fs.BoolVar(&o.resume, "resume", false, "")
			fs.BoolVar(&o.restart, "restart", false, "")
			fs.StringVar(&o.schemaCheck, "schema-check", "stop", "")
			fs.Float64Var(&o.sleep, "sleep", 0, "")
			fs.IntVar(&o.sleepEvery, "sleep-every", 1, "")
			fs.IntVar(&o.maxLag, "max-lag", -1, "")
			fs.Var(&o.replicas, "replica", "")
			fs.IntVar(&o.maxThreadsRunning, "max-threads-running", 0, "")
			fs.Float64Var(&o.checkInterval, "check-interval", 1, "")
		},
		run: runApply,
	},
	{
		name: "verify", summary: "Check the target against the final state in the binlogs",
		usage: `Usage: pt-binlog-backfill verify FILES [RANGE] --target DSN [OPTIONS]

Reads the row changes of the range (binlogs, or SQL files such as all.sql), works out the final
state of every row they touched, and compares it with the target by key: rows that should exist
and are MISSING, rows that should be deleted and are still there (EXTRA), and rows with
DIFFERENT values. Only SELECTs run, in a read-only session.

  --target DSN              The server to check (h=host,P=3306,u=user,...)
  --include TABLES          Tables to verify: file or comma list of db.table or db.*
  --exclude TABLES          Tables to leave out
  --show N                  Differences to show on the screen (default 20)
  --batch-rows N            Rows per check query (default 200)
  -o, --output FILE         Also write the report, with every difference, to this file
  --tmp-dir DIR             Where to write temporary binlogs for SQL files
` + rangeHelp + connectionHelp,
		flags: rowsFlags,
		run:   runVerify,
	},
	{
		name: "to-sql", summary: "Write the row changes as plain INSERT, UPDATE and DELETE statements",
		usage: `Usage: pt-binlog-backfill to-sql FILES [RANGE] --target DSN -o FILE [OPTIONS]

Turns the row changes of replay files (or binlogs with a range) into plain SQL that is easy to
read and edit, and needs no REPLICATION_APPLIER. The column names come from the --target server
(read-only). Transactions are kept. apply runs the file like a replay file: errors per table,
failed files, --resume. An UPDATE or DELETE of a row that is not there changes nothing and
gives no error: run conflicts first.

  --target DSN              The server that gives the column names (h=host,P=3306,u=user,...)
  -o, --output FILE         SQL file to write
  --include TABLES          Only these tables
  --exclude TABLES          Not these tables
  --where key|full          UPDATE/DELETE find the row by its key (default), or by the key and
                            every other column of the before image (full: a row changed on the
                            target is then left alone)
  --idempotent              INSERT ... ON DUPLICATE KEY UPDATE: an existing row is overwritten
  --target-binlog on|off    on (default): the target logs the changes; off: SQL_LOG_BIN=0
  --tmp-dir DIR             Where to write temporary binlogs for SQL files
` + rangeHelp + connectionHelp,
		flags: func(fs *flag.FlagSet, o *options) {
			rangeFlags(fs, o)
			tableFlags(fs, o)
			fs.StringVar(&o.target, "target", "", "")
			fs.StringVar(&o.output, "output", "", "")
			fs.StringVar(&o.output, "o", "", "")
			fs.StringVar(&o.where, "where", "key", "")
			fs.BoolVar(&o.idempotent, "idempotent", false, "")
			targetBinlogFlag(fs, o)
		},
		run: runToSQL,
	},
	{
		name: "decode", summary: "Show the rows of a SQL file in readable form",
		usage: `Usage: pt-binlog-backfill decode INPUT [OPTIONS]

INPUT is a SQL file with BINLOG blocks (extract, filter, prepare, or a .failed.sql file).

  --include TABLES          Only these tables
  --exclude TABLES          Not these tables
  --types                   Keep the column type comments
  -o, --output FILE         Write to this file (default: the screen)
  --tmp-dir DIR             Where to write the temporary binlog
`,
		flags: func(fs *flag.FlagSet, o *options) {
			tableFlags(fs, o)
			fs.BoolVar(&o.types, "types", false, "")
			fs.StringVar(&o.output, "output", "", "")
			fs.StringVar(&o.output, "o", "", "")
			fs.StringVar(&o.tmpDir, "tmp-dir", "", "")
		},
		run: runDecode,
	},
}

func newFlagSet(cmd *command, o *options) *flag.FlagSet {
	fs := flag.NewFlagSet(toolName+" "+cmd.name, flag.ContinueOnError)
	fs.SetOutput(io.Discard)
	str := func(p *string, def string, names ...string) {
		for _, n := range names {
			fs.StringVar(p, n, def, "")
		}
	}
	str(&o.host, "", "host", "h")
	str(&o.port, "", "port", "P")
	str(&o.user, "", "user", "u")
	for _, n := range []string{"password", "p"} {
		fs.Func(n, "", func(v string) error { o.password, o.passwordSet = v, true; return nil })
	}
	str(&o.socket, "", "socket", "S")
	str(&o.defaultsFile, "", "defaults-file", "F")
	str(&o.charset, "", "charset", "A")
	str(&o.sslMode, "preferred", "ssl-mode")
	fs.BoolVar(&o.askPass, "ask-pass", false, "")
	fs.IntVar(&o.connectTimeout, "connect-timeout", 5, "")
	str(&o.mysqlbinlog, "mysqlbinlog", "mysqlbinlog")
	fs.BoolVar(&o.help, "help", false, "")
	cmd.flags(fs, o)
	return fs
}

// argError rewords a flag package error with Toolkit-style --options.
func argError(err error) string {
	msg := err.Error()
	for _, p := range []string{"flag needs an argument: -", "flag provided but not defined: -"} {
		if strings.HasPrefix(msg, p) {
			name := strings.TrimPrefix(strings.TrimPrefix(msg, p), "-")
			dash := "--"
			if len(name) == 1 {
				dash = "-"
			}
			if strings.HasPrefix(p, "flag needs") {
				return "option " + dash + name + " needs a value"
			}
			return "unknown option " + dash + name
		}
	}
	return strings.Replace(msg, " flag -", " option --", 1)
}

// parseArgs parses options given anywhere on the command line, before or after the positional arguments.
func parseArgs(fs *flag.FlagSet, args []string) ([]string, error) {
	var positional []string
	for {
		if err := fs.Parse(args); err != nil {
			return nil, err
		}
		rest := fs.Args()
		if len(rest) == 0 {
			return positional, nil
		}
		if rest[0] == "--" {
			return append(positional, rest[1:]...), nil
		}
		positional = append(positional, rest[0])
		args = rest[1:]
	}
}

// commandConfigArgs keeps the options of the configuration files that the command has, then the command line.
func commandConfigArgs(fs *flag.FlagSet, args []string) ([]string, error) {
	var head []string
	if len(args) > 0 && (args[0] == "--config" || args[0] == "-config") && len(args) > 1 {
		head, args = args[:2], args[2:]
	} else if len(args) > 0 && (strings.HasPrefix(args[0], "--config=") || strings.HasPrefix(args[0], "-config=")) {
		head, args = args[:1], args[1:]
	}
	all, err := configArgs(append(append([]string{}, head...), "--"))
	if err != nil {
		return nil, err
	}
	var out []string
	for _, a := range all {
		if a == "--" {
			break
		}
		name, _, _ := strings.Cut(strings.TrimLeft(a, "-"), "=")
		if fs.Lookup(name) != nil {
			out = append(out, a)
		}
	}
	return append(out, args...), nil
}

func main() {
	os.Exit(run(os.Args[1:], os.Stdout, os.Stderr))
}

type cli struct {
	o      *options
	stdout io.Writer
	stderr io.Writer
	stop   *atomic.Bool
}

func (c *cli) env() backfill.Env { return backfill.Env{Out: c.stdout, Err: c.stderr} }

func run(args []string, stdout, stderr io.Writer) int {
	fail := func(format string, a ...any) int {
		fmt.Fprintf(stderr, "%s: %s\n", toolName, fmt.Sprintf(format, a...))
		return exitError
	}
	if len(args) == 0 {
		fmt.Fprint(stderr, usageText)
		return exitError
	}
	switch args[0] {
	case "--help", "-help", "help":
		fmt.Fprint(stdout, usageText)
		return exitOK
	case "--version", "-version", "version":
		fmt.Fprintf(stdout, "%s %s (commit %s, built %s, %s)\n", toolName, Version, Commit, Build, runtime.Version())
		return exitOK
	}
	var cmd *command
	for _, c := range commands {
		if c.name == args[0] {
			cmd = c
		}
	}
	if cmd == nil {
		return fail("unknown command %q\nRun %s --help for the commands.", args[0], toolName)
	}
	rest := args[1:]
	for _, a := range rest {
		if a == "--" {
			break
		}
		if a == "--help" || a == "-help" {
			fmt.Fprint(stdout, cmd.usage)
			return exitOK
		}
	}
	var o options
	fs := newFlagSet(cmd, &o)
	all, err := commandConfigArgs(fs, rest)
	if err != nil {
		return fail("%s", err)
	}
	positional, err := parseArgs(fs, all)
	if errors.Is(err, flag.ErrHelp) {
		fmt.Fprint(stdout, cmd.usage)
		return exitOK
	}
	if err != nil {
		return fail("%s\nRun %s %s --help for the options.", argError(err), toolName, cmd.name)
	}
	backfill.Mysqlbinlog = o.mysqlbinlog

	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	var stop atomic.Bool
	signals := make(chan os.Signal, 2)
	signal.Notify(signals, os.Interrupt)
	defer signal.Stop(signals)
	go func() {
		for range signals {
			if stop.Load() {
				cancel() // the second Ctrl-C cancels the running statement
				return
			}
			stop.Store(true)
			fmt.Fprintf(stderr, "%s: stopping after the current statement (Ctrl-C again to cancel it)\n", toolName)
		}
	}()
	c := &cli{o: &o, stdout: stdout, stderr: stderr, stop: &stop}
	code, err := cmd.run(ctx, c, positional)
	if err != nil {
		return fail("%s", err)
	}
	return code
}

func (c *cli) rangeOf(files []string) *backfill.Range {
	o := c.o
	return &backfill.Range{Files: files, StartFile: o.startFile, StopFile: o.stopFile, StartPosition: o.startPosition,
		StopPosition: o.stopPosition, StartDatetime: o.startDatetime, StopDatetime: o.stopDatetime,
		IncludeGTIDs: o.includeGTIDs, ExcludeGTIDs: o.excludeGTIDs, TmpDir: o.tmpDir}
}

// defaults builds the DSN defaults from the connection options.
func (c *cli) defaults() (dsn, error) {
	o := c.o
	d := dsn{Host: o.host, Port: o.port, User: o.user, Socket: o.socket, Charset: o.charset, DefaultsFile: o.defaultsFile,
		Password: o.password, passwordSet: o.passwordSet}
	if d.DefaultsFile == "" {
		if home, err := os.UserHomeDir(); err == nil {
			if f := filepath.Join(home, ".my.cnf"); fileExists(f) {
				d.DefaultsFile = f
			}
		}
	}
	if o.askPass {
		pw, err := askPass("Enter password: ")
		if err != nil {
			return d, err
		}
		d.Password, d.passwordSet = pw, true
	}
	return d, nil
}

func fileExists(path string) bool {
	st, err := os.Stat(path)
	return err == nil && st.Mode().IsRegular()
}

// server parses a DSN (empty: the connection options alone) and fills it from the defaults.
func (c *cli) server(spec string, def dsn) (dsn, error) {
	d := dsn{}
	if spec != "" {
		var err error
		if !looksLikeDSN(spec) {
			return d, fmt.Errorf("invalid DSN %q (expected h=host,P=3306,u=user,...)", spec)
		}
		if d, err = parseDSN(spec); err != nil {
			return d, err
		}
	}
	d.fill(def)
	return d, nil
}

func (c *cli) connect(d dsn) (backfill.Target, error) {
	db, err := d.open(c.o.sslMode, time.Duration(c.o.connectTimeout)*time.Second)
	if err != nil {
		return backfill.Target{}, err
	}
	db.SetMaxOpenConns(4)
	if err := db.Ping(); err != nil {
		db.Close()
		return backfill.Target{}, fmt.Errorf("cannot connect to %s: %w", d.label(), err)
	}
	return backfill.Target{DB: db, Label: d.label()}, nil
}

// target connects to --target (or the connection options alone).
func (c *cli) target() (backfill.Target, dsn, error) {
	def, err := c.defaults()
	if err != nil {
		return backfill.Target{}, dsn{}, err
	}
	d, err := c.server(c.o.target, def)
	if err != nil {
		return backfill.Target{}, d, err
	}
	if c.o.target == "" && c.o.host == "" && c.o.socket == "" && c.o.defaultsFile == "" {
		return backfill.Target{}, d, errors.New("give the server with --target h=host,P=3306,u=user (or -h, -P, -u ...)")
	}
	t, err := c.connect(d)
	return t, d, err
}

func needFiles(args []string, what string) error {
	if len(args) == 0 {
		return fmt.Errorf("give %s", what)
	}
	return nil
}

func runDownload(ctx context.Context, c *cli, args []string) (int, error) {
	if c.o.fromFile == "" {
		return exitError, errors.New("give --from-file, the first binlog to copy")
	}
	def, err := c.defaults()
	if err != nil {
		return exitError, err
	}
	d, err := c.server(c.o.source, def)
	if err != nil {
		return exitError, err
	}
	if c.o.source == "" && c.o.host == "" && c.o.socket == "" && c.o.defaultsFile == "" {
		return exitError, errors.New("give the server with --source h=host,P=3306,u=user (or -h, -P, -u ...)")
	}
	t, err := c.connect(d)
	if err != nil {
		return exitError, err
	}
	defer t.DB.Close()
	cargs, cenv, err := d.clientArgs(c.o.sslMode)
	if err != nil {
		return exitError, err
	}
	err = backfill.Download(ctx, c.env(), t.DB, backfill.Client{Args: cargs, Env: cenv}, c.o.fromFile, c.o.toFile,
		c.o.dir, c.o.overwrite)
	return exitOK, err
}

func runLocate(ctx context.Context, c *cli, args []string) (int, error) {
	if err := needFiles(args, "binary log files"); err != nil {
		return exitError, err
	}
	found, err := backfill.Locate(ctx, c.env(), args, c.o.gtid, c.o.datetime)
	if err != nil {
		return exitError, err
	}
	if !found {
		return exitDiffers, nil
	}
	return exitOK, nil
}

func runOrigins(ctx context.Context, c *cli, args []string) (int, error) {
	if err := needFiles(args, "binary log files"); err != nil {
		return exitError, err
	}
	if c.o.localServerID < 0 || int64(c.o.localServerID) > 4294967295 {
		return exitError, fmt.Errorf("invalid --local-server-id %d", c.o.localServerID)
	}
	ignore, err := backfill.ReadTableList(c.o.ignoreTables)
	if err != nil {
		return exitError, err
	}
	direct, err := backfill.Origins(ctx, c.env(), backfill.OriginsOptions{Range: c.rangeOf(args),
		LocalServerID: uint32(c.o.localServerID), Ignore: ignore, Details: c.o.details})
	if err != nil {
		return exitError, err
	}
	if direct > 0 {
		return exitDiffers, nil
	}
	return exitOK, nil
}

func checkTargetBinlog(v string) error {
	if v != "on" && v != "off" {
		return fmt.Errorf("invalid --target-binlog %q (on, off)", v)
	}
	return nil
}

func runPrepare(ctx context.Context, c *cli, args []string) (int, error) {
	o := c.o
	if err := needFiles(args, "binary log files"); err != nil {
		return exitError, err
	}
	if o.output == "" {
		return exitError, errors.New("give -o DIR, the directory to write")
	}
	if err := checkTargetBinlog(o.targetBinlog); err != nil {
		return exitError, err
	}
	if o.deletesLayout != "per-table" && o.deletesLayout != "single" {
		return exitError, fmt.Errorf("invalid --deletes-layout %q (per-table, single)", o.deletesLayout)
	}
	if o.insupdLayout != "per-table" && o.insupdLayout != "single" {
		return exitError, fmt.Errorf("invalid --insupd-layout %q (per-table, single)", o.insupdLayout)
	}
	return backfill.Prepare(ctx, c.env(), backfill.PrepareOptions{Range: c.rangeOf(args), Output: o.output,
		Deletes: o.deletes, Insupd: o.insupd, Separate: o.separate, DeletesLayout: o.deletesLayout,
		InsupdLayout: o.insupdLayout, KeepAll: o.keepAll, NoCounts: o.noCounts, KeepGTIDs: o.keepGTIDs,
		TargetBinlog: o.targetBinlog, Overwrite: o.overwrite})
}

func runExtract(ctx context.Context, c *cli, args []string) (int, error) {
	if err := needFiles(args, "binary log files"); err != nil {
		return exitError, err
	}
	if c.o.output == "" {
		return exitError, errors.New("give -o FILE, the SQL file to write")
	}
	if err := checkTargetBinlog(c.o.targetBinlog); err != nil {
		return exitError, err
	}
	return exitOK, backfill.Extract(ctx, c.env(), c.rangeOf(args), c.o.output, c.o.keepGTIDs, c.o.targetBinlog)
}

func (c *cli) matcher() (*backfill.TableMatcher, error) {
	include, err := backfill.ReadTableList(c.o.include)
	if err != nil {
		return nil, err
	}
	exclude, err := backfill.ReadTableList(c.o.exclude)
	if err != nil {
		return nil, err
	}
	return backfill.NewTableMatcher(include, exclude), nil
}

func runCounts(ctx context.Context, c *cli, args []string) (int, error) {
	if err := needFiles(args, "binary log files or SQL files"); err != nil {
		return exitError, err
	}
	m, err := c.matcher()
	if err != nil {
		return exitError, err
	}
	return exitOK, backfill.Counts(ctx, c.env(), c.rangeOf(args), m, c.o.allTables, c.o.output)
}

func runFilter(ctx context.Context, c *cli, args []string) (int, error) {
	if len(args) != 1 {
		return exitError, errors.New("give one INPUT file")
	}
	if c.o.output == "" {
		return exitError, errors.New("give -o, the file (or directory with --split) to write")
	}
	if err := checkTargetBinlog(c.o.targetBinlog); err != nil {
		return exitError, err
	}
	return backfill.Filter(c.env(), backfill.FilterOptions{Input: args[0], Output: c.o.output, Mode: c.o.mode,
		Include: c.o.include, Exclude: c.o.exclude, Split: c.o.split, TargetBinlog: c.o.targetBinlog})
}

func (c *cli) rowsOptions(args []string) backfill.RowsOptions {
	return backfill.RowsOptions{Range: c.rangeOf(args), Include: c.o.include, Exclude: c.o.exclude, Show: c.o.show,
		BatchRows: max(c.o.batchRows, 1), Output: c.o.output}
}

func runConflicts(ctx context.Context, c *cli, args []string) (int, error) {
	if err := needFiles(args, "replay files, directories or binlogs"); err != nil {
		return exitError, err
	}
	t, _, err := c.target()
	if err != nil {
		return exitError, err
	}
	defer t.DB.Close()
	return backfill.Conflicts(ctx, c.env(), t, c.rowsOptions(args))
}

func runVerify(ctx context.Context, c *cli, args []string) (int, error) {
	if err := needFiles(args, "binary log files (or SQL files)"); err != nil {
		return exitError, err
	}
	t, _, err := c.target()
	if err != nil {
		return exitError, err
	}
	defer t.DB.Close()
	return backfill.Verify(ctx, c.env(), t, c.rowsOptions(args))
}

func runToSQL(ctx context.Context, c *cli, args []string) (int, error) {
	if err := needFiles(args, "replay files or binlogs"); err != nil {
		return exitError, err
	}
	if c.o.output == "" {
		return exitError, errors.New("give -o FILE, the SQL file to write")
	}
	if c.o.where != "key" && c.o.where != "full" {
		return exitError, fmt.Errorf("invalid --where %q (key, full)", c.o.where)
	}
	if err := checkTargetBinlog(c.o.targetBinlog); err != nil {
		return exitError, err
	}
	t, _, err := c.target()
	if err != nil {
		return exitError, err
	}
	defer t.DB.Close()
	return exitOK, backfill.ToSQL(ctx, c.env(), t, backfill.ToSQLOptions{Range: c.rangeOf(args), Include: c.o.include,
		Exclude: c.o.exclude, Output: c.o.output, WhereFull: c.o.where == "full", Idempotent: c.o.idempotent,
		TargetBinlog: c.o.targetBinlog}, Version)
}

func runDecode(ctx context.Context, c *cli, args []string) (int, error) {
	if len(args) != 1 {
		return exitError, errors.New("give one INPUT file")
	}
	m, err := c.matcher()
	if err != nil {
		return exitError, err
	}
	var filter *backfill.TableMatcher
	if len(c.o.include) > 0 || len(c.o.exclude) > 0 {
		filter = m
	}
	env := c.env()
	if c.o.output != "" {
		f, err := os.Create(c.o.output)
		if err != nil {
			return exitError, err
		}
		defer f.Close()
		env.Out = f
	}
	if err := backfill.Decode(ctx, env, args[0], filter, c.o.types, c.o.tmpDir); err != nil {
		return exitPartial, err
	}
	return exitOK, nil
}

func runApply(ctx context.Context, c *cli, args []string) (int, error) {
	o := c.o
	if err := needFiles(args, "SQL files or directories"); err != nil {
		return exitError, err
	}
	if o.schemaCheck != "stop" && o.schemaCheck != "warn" && o.schemaCheck != "off" {
		return exitError, fmt.Errorf("invalid --schema-check %q (stop, warn, off)", o.schemaCheck)
	}
	if o.maxLag >= 0 && len(o.replicas) == 0 {
		return exitError, errors.New("--max-lag needs at least one --replica DSN")
	}
	t, base, err := c.target()
	if err != nil {
		return exitError, err
	}
	defer t.DB.Close()
	var replicas []backfill.Target
	for _, spec := range o.replicas {
		r, err := replicaDSN(spec, base)
		if err != nil {
			return exitError, err
		}
		rt, err := c.connect(r)
		if err != nil {
			return exitError, err
		}
		defer rt.DB.Close()
		replicas = append(replicas, rt)
	}
	opts := backfill.ApplyOptions{Files: args, Execute: o.execute, StopOnError: o.stopOnError, Idempotent: o.idempotent,
		IncludeFailed: o.includeFailed, Resume: o.resume, Restart: o.restart, LogDir: o.logDir, SchemaCheck: o.schemaCheck,
		Stop: c.stop.Load,
		Throttle: backfill.ThrottleOptions{Sleep: time.Duration(o.sleep * float64(time.Second)), SleepEvery: o.sleepEvery,
			MaxLag: o.maxLag, Replicas: replicas, MaxThreadsRunning: o.maxThreadsRunning,
			CheckInterval: time.Duration(o.checkInterval * float64(time.Second))}}
	return backfill.Apply(ctx, c.env(), t, opts)
}

// replicaDSN reads a DSN or host[:port], with the target's user, password and options.
func replicaDSN(spec string, target dsn) (dsn, error) {
	var d dsn
	if looksLikeDSN(spec) {
		var err error
		if d, err = parseDSN(spec); err != nil {
			return d, err
		}
	} else {
		host, port, _ := strings.Cut(spec, ":")
		if host == "" {
			return d, fmt.Errorf("invalid --replica %q (DSN or host[:port])", spec)
		}
		d.Host, d.Port = host, port
	}
	base := target
	base.Host, base.Socket = "", ""
	if d.Port == "" && (d.Host != "" || d.Socket != "") {
		base.Port = ""
	}
	d.fill(base)
	return d, nil
}
