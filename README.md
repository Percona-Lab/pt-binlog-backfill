# pt-binlog-backfill

Replay chosen row changes from MySQL binary logs onto another server: some tables only, and
some change types only (for example the DELETEs first, then the INSERTs and UPDATEs).

Typical case: after a blue/green switchover, failover or rollback, the changes written on the
new primary (the source) after a point in time must be copied to another server (the target),
table by table, with a report of what failed and why.

The range is given with **binlog coordinates** (file and position), with **GTIDs**, or with
**UTC times**. It is written in Go, laid out as a [Percona Toolkit](https://github.com/percona/percona-toolkit)
tool (`src/go/pt-binlog-backfill`), and is one static binary. It talks to MySQL with the Go
driver; it needs only `mysqlbinlog` (8.0 or newer is best) to read binlogs.

## How it works

Only `download` connects to the source; every other command reads the local binlog files with
`mysqlbinlog`. Changes are replayed as the original binary row events (`BINLOG '...'`
statements, as `mysqlbinlog` writes them), split per table; no SQL is made up. The decoded
rows (`mysqlbinlog --base64-output=DECODE-ROWS -v`) are used only to analyse and to review.

```
 SOURCE SERVER                      (read-only access)
      |
      | download  (mysqlbinlog --read-from-remote-server --raw)
      v
 +--------------------+
 |  binlogs/          |   binary binlog files, copied as-is
 |  mysql-bin.0000NN  |
 +--------------------+
      |
      | every command below runs mysqlbinlog on these files
      v
 +----------------------------------------------------------------+
 |  mysqlbinlog                                                   |
 |   - raw output      -> BINLOG '<base64 row events>'  (replay)  |
 |   - DECODE-ROWS -v  -> ### readable rows             (analysis)|
 +----------------------------------------------------------------+
      |                          |                          |
      v                          v                          v
 +-----------+          +-----------------+         +----------------+
 | locate    |          | origins         |         | prepare        |
 | time/GTID |          | group trx by    |         | split per table|
 | -> file:  |          | origin server_id|         |  deletes/      |
 |    pos    |          | -> direct-write |         |  insupd/       |
 +-----------+          |    runs + cmds  |         |  expected_rows |
                        +-----------------+         |  skipped DDL   |
                                 |                  +----------------+
                                 v                          |
                        +-----------------+                 |
                        | extract         |                 |
                        | one file, in    |                 |
                        | original order  |                 |
                        | (--keep-gtids)  |                 |
                        +-----------------+                 |
                                 |                          |
                                 +------------+-------------+
                                              |
                       review (optional): decode / to-sql -> readable SQL
                                              |
                                              v
                        +------------------------------------------+
                        | conflicts  (read-only)                   |
                        | compare target rows with expected rows   |
                        +------------------------------------------+
                                              |
                                              v
                        +------------------------------------------+
                        | apply  (dry run unless --execute)        |
                        |  checks: server_id, read_only, columns   |
                        |  runs BINLOG statements on the target    |
                        |  failed -> per-table files, --resume     |
                        |  throttle on lag / Threads_running       |
                        +------------------------------------------+
                                              |
                                              v
                                       TARGET SERVER
                                              |
                                              v
                        +------------------------------------------+
                        | verify  (read-only)                      |
                        | target holds the final state of each row |
                        +------------------------------------------+
```

## Building

```
go build -o bin/pt-binlog-backfill ./src/go/pt-binlog-backfill
GOOS=linux GOARCH=amd64 go build -o bin/pt-binlog-backfill.linux-amd64 ./src/go/pt-binlog-backfill
go test ./src/go/pt-binlog-backfill/...
```

The first Python version (0.3.0, the same commands and reports, using the `mysql` client) is
kept in `python/` until the Go version has been used in the field.

## Safety

- Only `apply --execute` changes data, and only on the server given to it. `apply` without
  `--execute` is a dry run: it indexes the file and runs read-only checks on the target.
- Before applying, it checks the target (read-only): it stops if the target is read-only, or if
  its `server_id` is the one that wrote the binlogs (that is, the target looks like the source).
  It warns when the user lacks `REPLICATION_APPLIER` (error 1227 otherwise).
- `download`, `locate`, `origins`, `extract`, `counts`, `filter` and `decode` only read binlogs and files.
  `verify` and `conflicts` run only SELECTs, in a `READ ONLY` session. `to-sql` only reads
  `information_schema` (for the column names).
- Before applying, `apply` compares the column count and types of every table in the file (from
  the binlog's table map events) with the target's tables, and stops on a difference
  (`--schema-check warn` or `off` to go on). Row events of a table with other columns would fail,
  or land in the wrong columns.
- A warning is printed when `mysqlbinlog` is older than the server that wrote the binlogs, or is
  MariaDB's: it may not read newer events.
- DDL and statement-based statements are never replayed: `filter` puts them aside in a
  `skipped_statements.sql` file. Changes to `mysql`, `sys` and `performance_schema` tables
  (such as the RDS heartbeat) are always dropped.
- **Statement-format data changes are an error, not a footnote.** If an `INSERT`, `UPDATE`,
  `DELETE`, `REPLACE` or `LOAD DATA` was logged as a statement (binlog_format `STATEMENT` or
  `MIXED`), its rows are not in the replay files. `prepare` and `filter` then print an `ERROR`
  with the count per table, and exit with code 1.
- `apply --execute` remembers what it applied (`apply_state.json` in the log directory). Run
  again on the same files, it stops instead of applying them twice: use `--resume` or `--restart`.

## Commands

| Command | What it does |
|---|---|
| `download` | Copy binlogs from a server (`mysqlbinlog --read-from-remote-server --raw`), for example from RDS |
| `locate` | Find the file and position of a GTID, or of the first transaction at or after a UTC time |
| `origins` | Find the periods when an instance took direct writes (not replicated): where a replica was promoted and demoted (read-only) |
| `prepare` | **The simple way.** Reads the binlogs once and writes everything: delete and insert/update files per table, row counts, a summary |
| `extract` | Binlogs to one replayable SQL file for a range; `--skip-gtids` by default, so the target gives new GTIDs |
| `counts` | Inserted, updated and deleted **rows** per table, in binlogs or in any SQL file |
| `filter` | Keep change types (`--mode delete/insert/update/insupd/insdel/all`) and tables (`--include`, `--exclude`), in one file in original order, or one file per table (`--split`) |
| `apply` | Run SQL files on the target, one session per file; report every error with its table; write `<db.table>.failed.sql` files that run on their own |
| `conflicts` | Before applying: rows on the target that differ from what the changes expect (changed on the target, missing, already there) (read-only) |
| `to-sql` | Write the row changes as plain `INSERT`, `UPDATE` and `DELETE` statements, easy to read and edit |
| `verify` | Check that the target holds the final state of every row the binlogs changed: missing rows, rows that should be gone, different values (read-only) |
| `decode` | Show the rows of any SQL file (extract, filter or failed file) as readable statements |

Servers are given as Percona Toolkit DSNs: `--target` for apply, verify, conflicts and
to-sql, `--source` for download, `--replica` for throttling. DSN keys: `h` host, `P` port,
`u` user, `p` password, `S` socket, `F` defaults file, `A` charset. The usual options
(`-h -P -u -p -S -F -A`, `--ask-pass`, `--ssl-mode`, `--connect-timeout`) give the defaults
for every DSN, and `~/.my.cnf` is read when it exists:

```
pt-binlog-backfill apply deletes/ --execute --target h=target.example.com,u=backfill --ask-pass
pt-binlog-backfill apply deletes/ --execute --target F=/root/target.cnf
```

Options can also come from `/etc/percona-toolkit/percona-toolkit.conf`,
`/etc/percona-toolkit/pt-binlog-backfill.conf`, `~/.percona-toolkit.conf`,
`~/.pt-binlog-backfill.conf`, or `--config FILE` (first on the command line).

## Direct writes on a replica: `origins`

Every binlog event keeps the `server_id` of the server where the change was first written. A
replica that logs what it replicates (`log_replica_updates=ON`) keeps the primary's `server_id`
on those events, while a change written on the replica itself gets the replica's own `server_id`.
`origins` groups the transactions of an instance's binlogs into runs by that `server_id`. A run of
the instance's own `server_id` (marked `*`) is a period of direct writes: for example from the
position where a replica was promoted and took writes, to where it was demoted.

```
pt-binlog-backfill origins binlogs/mysql-bin.* --ignore-tables percona.heartbeat
```

```
binlogs:   mysql-bin.000001 .. mysql-bin.000003 (3 files)
this instance's server_id: 2 (from the binlog files)

RUN  SERVER_ID   UUID      FIRST (file:pos)           END (file:pos)             FIRST (UTC)          LAST (UTC)                 TRX
1    1           61c671ba  mysql-bin.000001:158       mysql-bin.000002:3078      2026-12-18 03:09:23  2026-12-18 03:09:26         59
2    2 *         633fa3fe  mysql-bin.000002:3078      mysql-bin.000002:9504      2026-12-18 03:09:29  2026-12-18 03:09:29         23
3    1           61c671ba  mysql-bin.000003:238       mysql-bin.000003:5948      2026-12-18 03:09:29  2026-12-18 03:09:32         20
4    2 *         61c671ba  mysql-bin.000003:5948      mysql-bin.000003:6168      2026-12-18 03:09:34  2026-12-18 03:09:34          1
5    1           61c671ba  mysql-bin.000003:6168      mysql-bin.000003:8186      2026-12-18 03:09:34  2026-12-18 03:09:55          7

* = this instance's own server_id: changes written directly on it, not replicated

run 2: DIRECT WRITES, server_id 2, 23 transactions, 2026-12-18 03:09:29 .. 2026-12-18 03:09:29 UTC
  gtid uuid: 633fa3fe-fa90-11f1-a431-0d4d5be36241
  TABLE (rows)                                               INSERT    UPDATE    DELETE
  app.orders                                                     10         3         0
  app.pay                                                        10         0         1
  DDL: 1
    ALTER TABLE app.orders ADD COLUMN note VARCHAR(10)
  to replay these changes on the other servers (one file, in the original order):
    pt-binlog-backfill extract bl/mysql-bin.* --start-file mysql-bin.000002 --start-position 3078 --stop-file mysql-bin.000002 --stop-position 9504 --keep-gtids -o run2.sql
    pt-binlog-backfill apply run2.sql --target <this instance's source>   (dry run, then add --execute)
    The file keeps the GTIDs 633fa3fe-fa90-11f1-a431-0d4d5be36241:2-24.
    The source logs the changes with them, so its replicas (this one too) skip what they already
    have, and these errant GTIDs are gone. First check what the source lacks:
      SELECT GTID_SUBTRACT('633fa3fe-fa90-11f1-a431-0d4d5be36241:2-24', @@gtid_executed);
    All of them: apply as above. None or only some: the source would skip those it has without
    an error (for example GTIDs filled with empty transactions). Then extract with
    --target-binlog off instead of --keep-gtids, and apply the file on each server that lacks
    the changes, this one excepted.
    note: the file runs the 1 DDL statement(s) above too: remove them from it if the other
    servers must not get them.

run 4: DIRECT WRITES, server_id 2, 1 transactions, 2026-12-18 03:09:34 .. 2026-12-18 03:09:34 UTC
  gtid uuid: 61c671ba-fa90-11f1-9c74-b2e46033e1ce
  empty transactions: 1 (no change: a GTID committed empty, for example to skip a replication error)

note: left out (only --ignore-tables changed): server_id 2: 2 transactions
```

Here the replica (server_id 2) was promoted at `mysql-bin.000002:3078` and demoted where run 3
starts. Run 4 is an empty transaction with the primary's GTID, committed on the replica (as done
to skip a replication error).

- The instance's `server_id` is the one that wrote the binlog files (their format description
  event), or `--local-server-id N`.
- Each run gives its first position (the start of its first transaction) and its end (the end of
  its last one), the times in UTC, the transaction count, and for direct writes the rows per table,
  the DDL, and how to replay that run on the other servers. `--details` lists the tables of the
  replicated runs too.
- **Replaying a run of direct writes** needs one file in the original order (`extract`, not the
  per-table files of `prepare`: a row inserted and then deleted must stay deleted). The command
  it gives depends on the run's transactions:
  - **With GTIDs:** `extract --keep-gtids`, applied on the instance's source. The source logs the
    changes with their original GTIDs, so its replicas skip what they already have (the instance
    itself too), the others get the changes, and the errant GTIDs are gone. Check first with
    `GTID_SUBTRACT` that the source lacks them: a GTID it already has (for example filled with
    an empty transaction) makes it skip that transaction **without an error**. In that case, use
    the next way.
  - **Without GTIDs** (or GTIDs already on the source): `extract --target-binlog off`, applied on
    each server that lacks the changes, the instance excepted. With binary logging on, the changes
    would replicate back to the instance and fail there.
  - It warns when the file would also run DDL or statement-format changes, or holds transactions
    left out by `--ignore-tables`.
  Both ways were tested on a primary with two replicas: the same rows on all three, replication
  still running, and `verify` clean.
- `--ignore-tables` leaves out transactions that change only these tables, such as
  `percona.heartbeat` or `mysql.rds_heartbeat2`: heartbeat writers on the instance would
  otherwise show up as short periods of direct writes.
- The range options (`--start-file`, `--start-datetime`, ...) limit what is read.
- With `log_replica_updates=OFF`, replicated changes are not in the replica's binlogs: every
  transaction is the instance's own, and the replicated periods cannot be seen (it says so).
  Changes written with `SQL_LOG_BIN=0` are in no binlog. The origin is the server where a change
  was first written, which may not be the direct source in a chain of replicas.
- Exit code: 0 no direct writes, 1 direct writes found.

## The simple way: `prepare`

```
# the range: by position as here, or by GTID with --include-gtids 'uuid:1001-2000'
pt-binlog-backfill prepare binlogs/mysql-bin.* \
    --start-file mysql-bin.000120 --start-position 4 \
    --deletes delete_tables.txt \
    --insupd  insupd_tables.txt \
    -o backfill_job
```

```
backfill_job/
  deletes/<db.table>.sql   the DELETEs, one file per table
  insupd/<db.table>.sql    the INSERTs and UPDATEs, one file per table
  expected_rows.txt        rows per table (INSERT / UPDATE / DELETE) and which ones are replayed
  skipped_statements.sql   DDL and statement-based statements: never replayed
  summary.txt              the range, what was kept per table, the next commands
```

Only what is asked is written:

| Option | Gives |
|---|---|
| `--deletes FILE`, `--deletes 'db.t1,db.*'`, `--deletes all` | The deletes of those tables (`all`: every table but mysql, sys, ...) |
| `--insupd ...` | The inserts and updates of those tables |
| neither | Only `expected_rows.txt` and `summary.txt`: a first look to agree on the tables |
| `--deletes-layout single` | All deletes in `deletes.sql` (default: one file per table) |
| `--insupd-layout single` | All inserts and updates in `insupd.sql`, in the original order: use it when tables have foreign keys between them, or are changed together in transactions (default: one file per table) |
| `--insupd-layout single --insupd-separate ...` | One file in order, but these large tables get one file each (`insupd_separate/`) |
| `--keep-all` | Also `all.sql`, every change of the range, to filter again later without the binlogs |
| `--no-counts` | No row counts (counting reads the binlogs a second time) |

Without `--deletes`, no delete is ever written. Then check for conflicts, apply, and verify:

```
pt-binlog-backfill conflicts backfill_job/all.sql --target h=target.example.com                 # read-only
pt-binlog-backfill apply backfill_job/deletes --target h=target.example.com                     # dry run
pt-binlog-backfill apply backfill_job/deletes --execute --log-dir logs_deletes --target h=target.example.com
pt-binlog-backfill apply backfill_job/insupd --execute --log-dir logs_insupd --target h=target.example.com
pt-binlog-backfill apply logs_deletes/*/*.failed.sql --execute --idempotent --log-dir logs_rerun --target h=target.example.com
pt-binlog-backfill verify binlogs/mysql-bin.* --start-file mysql-bin.000120 --start-position 4 --target h=target.example.com
```

## Step by step (the same, with separate commands)

```
# 1. Copy the source's binlogs (read-only on the source)
pt-binlog-backfill download --from-file mysql-bin.000120 --dir binlogs --source h=source.example.com,u=repl --ask-pass

# 2. Find where the changes start: a GTID, or a time (UTC)
pt-binlog-backfill locate binlogs/mysql-bin.* --datetime '2026-01-01 00:00:00'
pt-binlog-backfill locate binlogs/mysql-bin.* --gtid 3e11fa47-71ca-11e1-9e33-c80aa9429562:1001

# 3. One replayable file for the range: by position, or by GTID
pt-binlog-backfill extract binlogs/mysql-bin.* --start-file mysql-bin.000120 --start-position 4 -o all.sql
pt-binlog-backfill extract binlogs/mysql-bin.* --include-gtids '3e11fa47-71ca-11e1-9e33-c80aa9429562:1001-2000' -o all.sql

# 4. Expected rows per table, to compare later
pt-binlog-backfill counts all.sql -o expected_rows.txt

# 5. DELETEs of the agreed tables, one file per table
pt-binlog-backfill filter all.sql --mode delete --include delete_tables.txt --split -o deletes

# 6. Dry run, then apply; read the summary and the failed files
pt-binlog-backfill apply deletes --target h=target.example.com
pt-binlog-backfill apply deletes --execute --log-dir logs_deletes --target h=target.example.com

# 7. INSERTs and UPDATEs together, in original order, in ONE file (keeps parents before children)
pt-binlog-backfill filter all.sql --mode insupd --include insupd_tables.txt -o insupd.sql
pt-binlog-backfill apply insupd.sql --execute --log-dir logs_insupd --target h=target.example.com

# 8. Re-run the failed deletes now that the inserts are in (see "Order" below)
pt-binlog-backfill apply logs_deletes/*/*.failed.sql --execute --idempotent --log-dir logs_rerun --target h=target.example.com

# Read what a file holds
pt-binlog-backfill decode logs_deletes/db1.t1/db1.t1.failed.sql
```

A table list file has one `db.table` per line; `db.*` patterns, backticks, blank lines and
`#` comments are allowed. Names are matched without regard to case.

## What `apply` reports

```
== db1.t1.sql: 5 row blocks
   target: target-1:3306  version 8.0.28  server_id 202  server_uuid ...
   user: backfill@%  read_only=0 super_read_only=0 log_bin=1
   START 2026-12-16 08:31:25 UTC  END 2026-12-16 08:31:25 UTC  (0s)
   TABLE                       BLOCKS   FAILED  NOT RUN       OK  ERRORS
   db1.t1                           5        2        0        3  1032 x2
   failed blocks of db1.t1: logs/db1.t1/db1.t1.failed.sql (2)
```

- A *block* is one row-based statement: it can change many rows. If one row fails, the whole
  statement is rolled back, and none of its rows change.
- The file runs statement by statement over one session, and goes on after an error (unless
  `--stop-on-error`). Each error is tied to its block and table, and the failed blocks are
  written (each in its own transaction, with the error as a comment) to a file that can be run
  again after the cause is fixed.
- An error outside a row change (a `SET` the server refuses, for example) is listed under
  `ERRORS OUTSIDE ROW CHANGES`: check those first.
- `summary.txt` in the log directory keeps every run.

Common errors:

| Error | Meaning | Action |
|---|---|---|
| 1032 Can't find record | The row to delete or update is not on the target | Expected for rows created on the source after the start point; for older rows, data is missing on the target |
| 1062 Duplicate entry | The inserted row is already there | Compare the row on both servers; usually skip |
| 1452 Cannot add or update a child row | Parent row missing (foreign key) | Apply the parent's changes first, then re-run this failed file |
| 1227 Access denied | No `REPLICATION_APPLIER` | `GRANT REPLICATION_APPLIER ON *.* TO \`user\`@\`host\`;` |

## Interrupted runs: `--resume`

`apply --execute` records the line of the last committed transaction of every file in
`apply_state.json` in the log directory. When a run stops early (Ctrl-C, a lost connection, or
the first error with `--stop-on-error`), the report says `NOT FINISHED`, the line it got to,
and how many blocks did not run, and `apply` exits with code 3.

```
pt-binlog-backfill apply job/insupd --execute --resume --target h=TARGET
```

- `--resume` skips the files that are done and runs the rest of a partly applied file, from
  the transaction after the last committed one, after the header, format description and
  session settings it needs. Its logs and failed files go to `<log dir>/<file>/resume-N/`.
- Ctrl-C stops after the current statement and rolls back the open transaction, so it runs
  again on resume. Nothing runs twice. A second Ctrl-C cancels the running statement.
- `--restart` applies the files again from the start. The old logs are kept as `<dir>.old-<time>`.
- Without either, running files that the state file lists stops with nothing done.
- The tool never reconnects in the middle of a file: a new session would lose the format
  description and the session settings, so a lost connection stops the file cleanly.
- `--resume` refuses a file that changed (size or time) since it was partly applied.

## Checking the result: `verify`

```
pt-binlog-backfill verify binlogs/mysql-bin.* --start-file mysql-bin.000120 --start-position 4 \
    -o verify.txt --target h=TARGET
```

It reads the row changes of the range (the same range options as `prepare`; or one SQL file
such as `all.sql`), works out the final state of every row they touched, and compares it with
the target by primary key (or a unique NOT NULL key):

```
TABLE                                                        ROWS        OK   MISSING     EXTRA DIFFERENT
rs.t                                                         4000      3996         1         1         2
TOTAL                                                        4000      3996         1         1         2

4 rows differ from the final state in the binlogs:
  MISSING    rs.t  id=1  (the binlogs leave it in place; the target lacks it)
  EXTRA      rs.t  id=2  (the binlogs delete it; the target still has it)
  DIFFERENT  rs.t  id=3  columns: v
```

- Only the rows the binlogs touched are checked, and only SELECTs run, in a read-only session.
- Values are compared as MySQL stores them: strings byte for byte, numbers, dates, times,
  `TIMESTAMP` (in UTC), `ENUM`, `SET`, `BIT`, `JSON`. `FLOAT` and `DOUBLE` allow a tiny rounding
  difference.
- Use `--include`/`--exclude` to check only the tables that were replayed.
- Rows that the application changed on the target after the replay show as different too.
- Tables without a primary key (or unique NOT NULL key), tables missing on the target, and
  tables with more columns in the binlog than on the target are listed as not verified.
- Exit code: 0 all match, 1 differences, 3 some tables could not be verified.
- It keeps the expected state of the touched rows in memory: for tens of millions of rows,
  verify a few tables at a time.

## Before applying: `conflicts`

```
pt-binlog-backfill conflicts backfill_job/all.sql -o conflicts.txt --target h=TARGET
```

For the first change of every row, it checks that the target is in the state that change
expects: the row to update or delete is there with the values it had before the change (its
before image), and the row to insert is not there yet. Inputs are replay files or directories
(in the order given), or binlogs with a range.

```
TABLE                                                        ROWS        OK   CHANGED   MISSING    EXISTS      SAME
e2.p                                                          575       572         1         1         1         0
  CHANGED    e2.p  id=1  (changed on the target; replaying overwrites: name)
  MISSING    e2.p  id=10  (to update or delete; not on the target: 1032)
  EXISTS     e2.p  id=102  (to insert; already there, different: name, amount, ts)
  SAME       e2.ty  id=1  (to insert; already there with the same values)
```

- `CHANGED` is the one to look at first: the application changed that row on the target, and
  replaying the source's change overwrites (or deletes) it.
- Checked in apply order (`conflicts backfill_job/deletes backfill_job/insupd`), rows that
  were inserted and then deleted on the source show as `MISSING`: those deletes fail until the
  inserts have run (see below). Checked on `all.sql` (the original order), they don't.
- With `binlog_row_image=MINIMAL`, the before image holds only the key, so `CHANGED` cannot be
  seen; `MISSING`, `EXISTS` and `SAME` still can.
- Exit code: 0 no conflict, 1 conflicts, 3 some tables could not be checked.

## Plain SQL: `to-sql`

```
pt-binlog-backfill to-sql backfill_job/all.sql -o plain.sql --target h=TARGET
```

```
BEGIN
/*!*/;
INSERT INTO `e2`.`p` (`id`, `name`, `amount`, `ts`) VALUES (101, 'new 101', 101.50, '2026-12-17 06:19:11.761')
/*!*/;
UPDATE `e2`.`p` SET `name` = 'n1-u', `amount` = 2.25 WHERE `id` = 1 LIMIT 1
/*!*/;
DELETE FROM `e2`.`p` WHERE `id` = 18 LIMIT 1
/*!*/;
COMMIT/*!*/;
```

- The column names come from the `--target` server (read-only). The original transactions are
  kept. An UPDATE sets only the columns that changed.
- Text is written as quoted strings when it needs no escapes, otherwise in hex (`_utf8mb4 X'..'`)
  so that every byte stays exact; ENUM and SET as their member names; TIMESTAMP in UTC (the file
  sets `time_zone` to UTC).
- `apply` runs the file like a replay file: errors per table, failed files, `--resume`,
  throttling. It needs no `REPLICATION_APPLIER`. `mysql < plain.sql` works too.
- `--where full`: UPDATEs and DELETEs match the key and every other column of the before image,
  so a row that was changed on the target is left alone (0 rows changed, no error).
- `--idempotent`: `INSERT ... ON DUPLICATE KEY UPDATE`, so an existing row is overwritten.
- An UPDATE or DELETE of a row that is not there changes nothing and **gives no error** (a
  BINLOG block fails with 1032). Run `conflicts` first to see those rows.
- Tables without a primary key: UPDATEs and DELETEs match every column, with `LIMIT 1`.

## Throttling

```
pt-binlog-backfill apply backfill_job/insupd --execute \
    --sleep 0.01 --sleep-every 10 \
    --max-lag 5 --replica replica1:3306 --replica h=replica2,u=monitor \
    --max-threads-running 40 --target h=TARGET
```

- `--sleep S --sleep-every N`: sleep S seconds after every N transactions.
- `--max-lag S --replica DSN`: pause while a replica is more than S seconds behind, or its
  replication is not running. A replica is a DSN or `host[:port]`; what it does not give comes
  from the target's DSN (user, password, defaults file).
- `--max-threads-running N`: pause while the target has more than N `Threads_running`.
- The checks run between transactions, every `--check-interval` seconds (default 1). A pause is
  reported when it starts and every 30 seconds, and how long it took when it ends.

## Order, and `--idempotent`

- Per-table files (the default of `prepare` for deletes and for inserts/updates, and `filter
  --split`) lose the order across tables. A child table can then run before its parent (error
  1452), and a transaction that changed several tables is split. For tables that depend on each
  other, use `prepare --insupd-layout single`: one `insupd.sql` in the original order.
- Running the DELETEs before the INSERTs breaks the order within a table too: a row created and
  deleted on the source after the start point cannot be deleted yet (1032), and the insert then
  brings it back. Re-run the failed delete files after the inserts. The simplest way to keep
  every change in order is `--mode all` with one combined file.
- `apply --idempotent` sets `rbr_exec_mode=IDEMPOTENT` for the session: missing rows (1032)
  and duplicate keys (1062) are skipped silently, so a multi-row delete deletes the rows that
  exist instead of failing as a whole. Those errors are then not reported: use it for re-runs
  of failed files, after reviewing them.

## Binary logging on the target

By default the target writes the replayed changes to its own binary log, so its replicas get
them: `extract` writes no `SQL_LOG_BIN=0`, and `filter` removes it from files made with
`mysqlbinlog --disable-log-bin`. `--target-binlog off` turns logging off for the replay.

## Mixed blocks

A statement that changes a wanted table and an unwanted one (a trigger, a multi-table
statement), or a wanted and an unwanted change type, cannot be split safely. `filter` leaves it
out, writes it to `mixed_blocks.sql`, and says so in its summary: review those by hand.

## Tests

```
go test ./src/go/pt-binlog-backfill/...          # Go version
cd python && python3 -m unittest discover -s tests   # Python version
```

`src/go/pt-binlog-backfill/backfill/testdata/mysql-bin.000002` is a real binlog from a test
server, and `sample.sql` its `mysqlbinlog --skip-gtids` output. The Go version writes the same
replay files as the Python version, byte for byte. Both were tested end to end on local MySQL
9.7 servers (a source, a target, and a replica of the target):
- extract by position and by GTID, locate by GTID and by time, and download with a password
- prepare (the same files as extract + filter), counts, and filter (combined, split, mixed,
  DDL, statement-format DML)
- apply with failures per table (1032, 1062, 1452) and failed-file re-runs, `--idempotent`,
  and foreign keys
- the safety stops: the source server, a read-only target, and the schema check (an added
  column, a changed type)
- `--resume` after Ctrl-C and after a killed connection
- `origins` on a replica that was promoted (stopped replicating and took direct writes, DDL, a
  heartbeat write) and demoted, with an empty GTID committed on it; its `prepare` line gave the
  same row counts. `testdata/origins/` holds two of that replica's binlogs.
- `verify` on every column type, with and without differences, and `conflicts` on a clean and
  on a changed target
- `to-sql` replayed through `apply` with the throttle on

After each replay, the source, the target and its replica had the same table checksums.
