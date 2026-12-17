# pt-binlog-backfill

Replay chosen row changes from MySQL binary logs onto another server: some tables only, and
some change types only (for example the DELETEs first, then the INSERTs and UPDATEs).

Typical case: after a blue/green switchover, failover or rollback, the changes written on the
new primary (the source) after a point in time must be copied to another server (the target),
table by table, with a report of what failed and why.

The range is given with **binlog coordinates** (file and position), with **GTIDs**, or with
**UTC times**. One Python 3 file, no extra packages; it needs the `mysql` and `mysqlbinlog`
clients (8.0 or newer is best).

## Safety

- Only `apply --execute` changes data, and only on the server given to it. `apply` without
  `--execute` is a dry run: it indexes the file and runs read-only checks on the target.
- Before applying, it checks the target (read-only): it stops if the target is read-only, or if
  its `server_id` is the one that wrote the binlogs (that is, the target looks like the source).
  It warns when the user lacks `REPLICATION_APPLIER` (error 1227 otherwise).
- `download`, `locate`, `extract`, `counts`, `filter` and `decode` only read binlogs and files.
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
| `prepare` | **The simple way.** Reads the binlogs once and writes everything: per-table delete files, one insert/update file in original order, row counts, a summary |
| `extract` | Binlogs to one replayable SQL file for a range; `--skip-gtids` by default, so the target gives new GTIDs |
| `counts` | Inserted, updated and deleted **rows** per table, in binlogs or in any SQL file |
| `filter` | Keep change types (`--mode delete/insert/update/insupd/insdel/all`) and tables (`--include`, `--exclude`), in one file in original order, or one file per table (`--split`) |
| `apply` | Run SQL files on the target, one `mysql --force` session per file; map every error back to its table; write `<db.table>.failed.sql` files that run on their own |
| `conflicts` | Before applying: rows on the target that differ from what the changes expect (changed on the target, missing, already there) (read-only) |
| `to-sql` | Write the row changes as plain `INSERT`, `UPDATE` and `DELETE` statements, easy to read and edit |
| `verify` | Check that the target holds the final state of every row the binlogs changed: missing rows, rows that should be gone, different values (read-only) |
| `decode` | Show the rows of any SQL file (extract, filter or failed file) as readable statements |

Connection options go after `--` and are passed to `mysql`/`mysqlbinlog`; without them
`~/.my.cnf` is used:

```
pt-binlog-backfill.py apply deletes/ --execute -- -h target.example.com
```

## The simple way: `prepare`

```
# the range: by position as here, or by GTID with --include-gtids 'uuid:1001-2000'
pt-binlog-backfill.py prepare binlogs/mysql-bin.* \
    --start-file mysql-bin.000120 --start-position 4 \
    --deletes delete_tables.txt \
    --insupd  insupd_tables.txt \
    -o backfill_job
```

```
backfill_job/
  deletes/<db.table>.sql   the DELETEs, one file per table
  insupd.sql               the INSERTs and UPDATEs, in original order (parents before children)
  expected_rows.txt        rows per table (INSERT / UPDATE / DELETE) and which ones are replayed
  skipped_statements.sql   DDL and statement-based statements: never replayed
  summary.txt              the range, what was kept per table, the next commands
```

Only what is asked is written:

| Option | Gives |
|---|---|
| `--deletes FILE`, `--deletes 'db.t1,db.*'`, `--deletes all` | The deletes of those tables (`all`: every table but mysql, sys, ...) |
| `--insupd ...` | The inserts and updates of those tables, together |
| `--insupd-separate ...` | Large tables whose inserts and updates get one file each (`insupd_separate/`) |
| neither | Only `expected_rows.txt` and `summary.txt`: a first look to agree on the tables |
| `--deletes-layout single` | All deletes in `deletes.sql` (default: one file per table) |
| `--insupd-layout per-table` | One insert/update file per table (default: one file, which keeps the order) |
| `--keep-all` | Also `all.sql`, every change of the range, to filter again later without the binlogs |
| `--no-counts` | No row counts (counting reads the binlogs a second time) |

Without `--deletes`, no delete is ever written. Then check for conflicts, apply, and verify:

```
pt-binlog-backfill.py conflicts backfill_job/all.sql -- -h target.example.com                 # read-only
pt-binlog-backfill.py apply backfill_job/deletes -- -h target.example.com                     # dry run
pt-binlog-backfill.py apply backfill_job/deletes --execute --log-dir logs_deletes -- -h target.example.com
pt-binlog-backfill.py apply backfill_job/insupd.sql --execute --log-dir logs_insupd -- -h target.example.com
pt-binlog-backfill.py apply logs_deletes/*/*.failed.sql --execute --idempotent --log-dir logs_rerun -- -h target.example.com
pt-binlog-backfill.py verify binlogs/mysql-bin.* --start-file mysql-bin.000120 --start-position 4 -- -h target.example.com
```

## Step by step (the same, with separate commands)

```
# 1. Copy the source's binlogs (read-only on the source)
pt-binlog-backfill.py download --from-file mysql-bin.000120 --dir binlogs -- -h source.example.com

# 2. Find where the changes start: a GTID, or a time (UTC)
pt-binlog-backfill.py locate binlogs/mysql-bin.* --datetime '2026-01-01 00:00:00'
pt-binlog-backfill.py locate binlogs/mysql-bin.* --gtid 3e11fa47-71ca-11e1-9e33-c80aa9429562:1001

# 3. One replayable file for the range: by position, or by GTID
pt-binlog-backfill.py extract binlogs/mysql-bin.* --start-file mysql-bin.000120 --start-position 4 -o all.sql
pt-binlog-backfill.py extract binlogs/mysql-bin.* --include-gtids '3e11fa47-71ca-11e1-9e33-c80aa9429562:1001-2000' -o all.sql

# 4. Expected rows per table, to compare later
pt-binlog-backfill.py counts all.sql -o expected_rows.txt

# 5. DELETEs of the agreed tables, one file per table
pt-binlog-backfill.py filter all.sql --mode delete --include delete_tables.txt --split -o deletes

# 6. Dry run, then apply; read the summary and the failed files
pt-binlog-backfill.py apply deletes -- -h target.example.com
pt-binlog-backfill.py apply deletes --execute --log-dir logs_deletes -- -h target.example.com

# 7. INSERTs and UPDATEs together, in original order, in ONE file (keeps parents before children)
pt-binlog-backfill.py filter all.sql --mode insupd --include insupd_tables.txt -o insupd.sql
pt-binlog-backfill.py apply insupd.sql --execute --log-dir logs_insupd -- -h target.example.com

# 8. Re-run the failed deletes now that the inserts are in (see "Order" below)
pt-binlog-backfill.py apply logs_deletes/*/*.failed.sql --execute --idempotent --log-dir logs_rerun -- -h target.example.com

# Read what a file holds
pt-binlog-backfill.py decode logs_deletes/db1.t1/db1.t1.failed.sql
```

A table list file has one `db.table` per line; `db.*` patterns, backticks, blank lines and
`#` comments are allowed. Names are matched without regard to case.

## What `apply` reports

```
== db1.t1.sql: 5 row blocks
   target: target-1:3306  version 8.0.28  server_id 202  server_uuid ...
   user: backfill@%  read_only=0 super_read_only=0 log_bin=1
   START 2026-12-16 08:31:25 UTC  END 2026-12-16 08:31:25 UTC  (0s)  mysql exit code 0
   TABLE                       BLOCKS   FAILED  NOT RUN       OK  ERRORS
   db1.t1                           5        2        0        3  1032 x2
   failed blocks of db1.t1: logs/db1.t1/db1.t1.failed.sql (2)
```

- A *block* is one row-based statement: it can change many rows. If one row fails, the whole
  statement is rolled back, and none of its rows change.
- `mysql --force` exits with 0 even when statements fail: the tool reads every `ERROR ... at
  line N` line, finds the block and table it belongs to, and writes the failed blocks (each in
  its own transaction, with the error as a comment) to a file that can be run again after the
  cause is fixed.
- `summary.txt` in the log directory keeps every run.

Common errors:

| Error | Meaning | Action |
|---|---|---|
| 1032 Can't find record | The row to delete or update is not on the target | Expected for rows created on the source after the start point; for older rows, data is missing on the target |
| 1062 Duplicate entry | The inserted row is already there | Compare the row on both servers; usually skip |
| 1452 Cannot add or update a child row | Parent row missing (foreign key) | Apply the parent's changes first, then re-run this failed file |
| 1227 Access denied | No `REPLICATION_APPLIER` | `GRANT REPLICATION_APPLIER ON *.* TO \`user\`@\`host\`;` |

## Interrupted runs: `--resume`

`apply --execute` sends a small marker (`SELECT 'pt-binlog-backfill-done <line>'`) after every
`COMMIT`, so the mysql output says exactly which transactions committed. It records that in
`apply_state.json` in the log directory. When a run stops early (Ctrl-C, a lost connection, or
the first error with `--stop-on-error`), the report says `NOT FINISHED`, the line it got to,
and how many blocks did not run, and `apply` exits with code 3.

```
pt-binlog-backfill.py apply job/insupd.sql --execute --resume -- -h TARGET
```

- `--resume` skips the files that are done and runs the rest of a partly applied file, from
  the transaction after the last committed one. It writes that rest as a new file, with the
  header, format description and session settings it needs, under `<log dir>/<file>/resume-N/`.
- The transaction that was running when the run stopped was rolled back, so it runs again.
  Nothing runs twice.
- `--restart` applies the files again from the start. The old logs are kept as `<dir>.old-<time>`.
- Without either, running files that the state file lists stops with nothing done.
- The tool turns off mysql's automatic reconnect: a new session would lose the format
  description and the session settings, so a lost connection now stops the file cleanly.
- `--resume` refuses a file that changed (size or time) since it was partly applied.

## Checking the result: `verify`

```
pt-binlog-backfill.py verify binlogs/mysql-bin.* --start-file mysql-bin.000120 --start-position 4 \
    -o verify.txt -- -h TARGET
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
pt-binlog-backfill.py conflicts backfill_job/all.sql -o conflicts.txt -- -h TARGET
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
- Checked in apply order (`conflicts backfill_job/deletes backfill_job/insupd.sql`), rows that
  were inserted and then deleted on the source show as `MISSING`: those deletes fail until the
  inserts have run (see below). Checked on `all.sql` (the original order), they don't.
- With `binlog_row_image=MINIMAL`, the before image holds only the key, so `CHANGED` cannot be
  seen; `MISSING`, `EXISTS` and `SAME` still can.
- Exit code: 0 no conflict, 1 conflicts, 3 some tables could not be checked.

## Plain SQL: `to-sql`

```
pt-binlog-backfill.py to-sql backfill_job/all.sql -o plain.sql -- -h TARGET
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

- The column names come from the server after `--` (read-only). The original transactions are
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
pt-binlog-backfill.py apply backfill_job/insupd.sql --execute \
    --sleep 0.01 --sleep-every 10 \
    --max-lag 5 --replica replica1:3306 --replica replica2 \
    --max-threads-running 40 -- -h TARGET
```

- `--sleep S --sleep-every N`: sleep S seconds after every N transactions.
- `--max-lag S --replica HOST[:PORT]`: pause while a replica is more than S seconds behind, or its
  replication is not running. The replicas are read with the target's user and options.
- `--max-threads-running N`: pause while the target has more than N `Threads_running`.
- The checks run between transactions, every `--check-interval` seconds (default 1). A pause is
  reported when it starts and every 30 seconds, and how long it took when it ends.

## Order, and `--idempotent`

- `--split` files lose the order across tables. A child table can then run before its parent
  (error 1452). Use one combined file for tables that depend on each other.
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
python3 -m unittest discover -s tests
```

`tests/data/mysql-bin.000002` is a real binlog from a test server, and `tests/data/sample.sql`
its `mysqlbinlog --skip-gtids` output. The tool
was also tested end to end on two local MySQL 9.7 servers: extract by position and by
GTID, locate by GTID and by time, prepare (same files as extract + filter), counts, filter
(combined, split, mixed, DDL, statement-format DML), apply with error mapping, failed-file
re-runs, `--idempotent`, the source-server safety stop, foreign keys, `--resume` after Ctrl-C
and after a killed connection (the target then matched the source), `verify` on every
column type with and without differences, the schema check (an added column, a changed type),
`conflicts` on a clean and on a changed target, `to-sql` replayed through `apply` with every
throttle on (a stopped replica paused the run until it ran again), after which the source, the
target and its replica had the same data.
