.. _pt-binlog-backfill:

=============================
:program:`pt-binlog-backfill`
=============================

Replay chosen row changes from MySQL binary logs onto another server: some
tables only, and some change types only (for example the ``DELETE``\ s first,
then the ``INSERT``\ s and ``UPDATE``\ s), with checks before and after.

Typical case: after a failover, blue/green switchover or rollback, the changes
written on the new primary (the *source*) after a point in time must be copied
to another server (the *target*), table by table, with a report of what failed
and why. The range is given with binlog coordinates, GTIDs or UTC times. Only
row-based events (``binlog_format=ROW``) are replayed.

Usage
=====

.. code-block:: bash

   pt-binlog-backfill COMMAND [OPTIONS] [ARGUMENTS]

Commands:

``download``
  Copy binary logs from a server (``mysqlbinlog --read-from-remote-server
  --raw``; RDS and Aurora work too). Read-only.

``locate``
  Find the file and position of a GTID, or of the first transaction at or
  after a UTC time.

``origins``
  Find the periods when an instance took direct writes (not replicated), such
  as where a replica was promoted and demoted. Read-only.

``prepare``
  Read the binlogs once and write the replay files: delete files, an
  insert/update file in original order, the row counts per table, a summary.

``extract``
  Binlogs to one replayable SQL file for a range.

``counts``
  Rows inserted, updated and deleted per table, in binlogs or SQL files.

``filter``
  Keep chosen change types and tables of a SQL file.

``conflicts``
  Before applying: rows on the target that differ from what the changes
  expect. Read-only.

``apply``
  Run SQL files on the target, one session per file. A dry run unless
  ``--execute``.

``verify``
  Check that the target holds the final state of every row the binlogs
  changed. Read-only.

``to-sql``
  Write the row changes as plain ``INSERT``, ``UPDATE`` and ``DELETE``
  statements.

``decode``
  Show the rows of a SQL file in readable form.

``pt-binlog-backfill COMMAND --help`` lists the options of a command.

Servers are DSNs (``h=host,P=3306,u=user``; keys ``h``, ``P``, ``u``, ``p``,
``S``, ``F``, ``A``): ``--target`` for ``apply``, ``verify``, ``conflicts``
and ``to-sql``, ``--source`` for ``download``, ``--replica`` for throttling.

Reading binlogs needs ``mysqlbinlog`` (8.0 or newer is best). A warning is
printed when it is older than the server that wrote the binlogs, or is
MariaDB's.

How it works
============

Only ``download`` connects to the source (``mysqlbinlog --read-from-remote-server
--raw``); every other command reads the local binlog files with ``mysqlbinlog``.

.. code-block:: text

   source --download--> binlogs/ --mysqlbinlog--> locate | origins | prepare | extract
          --> (decode / to-sql: review) --> conflicts --> apply --> target --> verify

Changes are replayed as the original binary row events (``BINLOG '...'``
statements, as ``mysqlbinlog`` writes them), split per table; no SQL is made up.
The decoded rows (``mysqlbinlog --base64-output=DECODE-ROWS -v``) are used only to
analyse (``origins``, ``conflicts``, ``verify``, the counts of ``prepare``) and to
review (``decode``, ``to-sql``). Only ``apply --execute`` changes data.

Examples
========

The simple way:

.. code-block:: bash

   # copy the binlogs, and find where the changes start
   pt-binlog-backfill download --source h=new-primary,u=repl --ask-pass \
       --from-file mysql-bin.000120 --dir binlogs
   pt-binlog-backfill locate binlogs/mysql-bin.* --datetime '2026-01-01 00:00:00'

   # the replay files
   pt-binlog-backfill prepare binlogs/mysql-bin.* \
       --start-file mysql-bin.000120 --start-position 4 \
       --deletes delete_tables.txt --insupd insupd_tables.txt --keep-all -o job

   # check, apply, verify
   T=h=target,u=backfill,F=/root/target.cnf
   pt-binlog-backfill conflicts job/all.sql --target $T
   pt-binlog-backfill apply job/deletes --target $T                 # dry run
   pt-binlog-backfill apply job/deletes --execute --log-dir logs_deletes --target $T
   pt-binlog-backfill apply job/insupd --execute --log-dir logs_insupd --target $T
   pt-binlog-backfill apply logs_deletes/*/*.failed.sql --execute --idempotent \
       --log-dir logs_rerun --target $T
   pt-binlog-backfill verify binlogs/mysql-bin.* \
       --start-file mysql-bin.000120 --start-position 4 --target $T

``prepare`` writes only what is asked:

.. code-block:: text

   job/
     deletes/<db.table>.sql   the DELETEs, one file per table
     insupd/<db.table>.sql    the INSERTs and UPDATEs, one file per table
     expected_rows.txt        rows per table, and which ones are replayed
     skipped_statements.sql   DDL and statement-based statements: never replayed
     all.sql                  every change of the range (--keep-all)
     summary.txt              the range, what was kept per table, the next commands

Without ``--deletes``, no delete is written; with neither ``--deletes`` nor
``--insupd``, only the counts and the summary (a first look to agree on the
tables). A table list is a file or a comma list of ``db.table`` and ``db.*``
patterns, or ``all`` (every table but the system schemas).

Plain SQL instead of ``BINLOG`` statements, throttled:

.. code-block:: bash

   pt-binlog-backfill to-sql job/all.sql --target $T -o plain.sql
   pt-binlog-backfill apply plain.sql --execute --target $T \
       --max-lag 5 --replica replica1:3306 --max-threads-running 40

Direct writes on a replica:

.. code-block:: bash

   pt-binlog-backfill origins binlogs/mysql-bin.* --ignore-tables percona.heartbeat

.. code-block:: text

   RUN  SERVER_ID   UUID      FIRST (file:pos)        END (file:pos)          ...  TRX
   1    1           61c671ba  mysql-bin.000001:158    mysql-bin.000002:3078   ...   59
   2    2 *         633fa3fe  mysql-bin.000002:3078   mysql-bin.000002:9504   ...   23
   3    1           61c671ba  mysql-bin.000003:238    mysql-bin.000003:5948   ...   20

Every binlog event keeps the ``server_id`` of the server where the change was
first written. A replica with ``log_replica_updates=ON`` keeps the primary's
``server_id`` on what it replicates; changes written on it directly get its
own ``server_id`` (the one that wrote the binlog files, or
``--local-server-id``). A run of its own ``server_id`` (``*``) is a period of
direct writes; here the replica was promoted at ``mysql-bin.000002:3078`` and
demoted where run 3 starts. For each such run, ``origins`` lists the rows per
table, the DDL, and how to replay that run on the other servers: one file in
the original order. With GTIDs, ``extract --keep-gtids`` applied on the
instance's source: its replicas skip what they already have, and the errant
GTIDs are gone (check first with ``GTID_SUBTRACT`` that the source lacks them:
a GTID it has makes it skip that transaction without an error). Without GTIDs,
or when the source already has them, ``extract --target-binlog off`` applied
on each server that lacks the changes.
``--ignore-tables`` leaves out transactions that change only heartbeat-like
tables. With ``log_replica_updates=OFF`` the replicated periods cannot be
seen, and changes written with ``SQL_LOG_BIN=0`` are in no binlog.

Sample output
=============

``apply``:

.. code-block:: text

   == db1.t1.sql: 5 row blocks
      target: target-1:3306  version 8.0.36  server_id 202  server_uuid ...
      user: backfill@%  read_only=0 super_read_only=0 log_bin=1
      schema: the 1 tables have the binlog's column count and types
      START 2026-12-16 08:31:25 UTC  END 2026-12-16 08:31:25 UTC  (0s)
      TABLE                                                          ROW   FAILED  NOT RUN       OK  ERRORS
      db1.t1                                                           5        2        0        3  1032 x2
      TOTAL                                                            5        2        0        3
      failed units of db1.t1: logs/db1.t1/db1.t1.failed.sql (2)

``verify``:

.. code-block:: text

   TABLE                                                        ROWS        OK   MISSING     EXTRA DIFFERENT
   rs.t                                                         4000      3996         1         1         2
     MISSING    rs.t  id=1  (the binlogs leave it in place; the target lacks it)
     EXTRA      rs.t  id=2  (the binlogs delete it; the target still has it)
     DIFFERENT  rs.t  id=3  columns: v

``conflicts``:

.. code-block:: text

   TABLE                                                        ROWS        OK   CHANGED   MISSING    EXISTS      SAME
   gp.p                                                            7         4         1         1         1         0
     EXISTS     gp.p  id=5  (to insert; already there, different: name, n)
     CHANGED    gp.p  id=2  (changed on the target; replaying overwrites: n)
     MISSING    gp.p  id=4  (to update or delete; not on the target: 1032)

Safety
======

* Only ``apply --execute`` changes data, and only on ``--target``. Every other
  command reads files, or runs read-only statements: ``verify`` and
  ``conflicts`` run only ``SELECT``\ s, in a ``READ ONLY`` session, and
  ``to-sql`` reads only ``information_schema``.
* Before applying, ``apply`` stops if the target is read-only, if its
  ``server_id`` wrote the binlogs (the target looks like the source), or if a
  table's column count or types differ from the binlog's table map events
  (``--schema-check warn`` or ``off`` to go on). It warns when the user lacks
  ``REPLICATION_APPLIER`` (``BINLOG`` statements then fail with 1227).
* DDL and statement-based statements are never replayed; they are written to
  ``skipped_statements.sql``. Changes to ``mysql``, ``sys``,
  ``performance_schema`` and ``information_schema`` tables are always dropped.
* Data changes logged as statements (``binlog_format`` ``STATEMENT`` or
  ``MIXED``) are not in the replay files: ``prepare`` and ``filter`` print an
  ``ERROR`` with the count per table, and exit with 1.
* A row block that changes a wanted table and an unwanted one (a trigger), or a
  wanted and an unwanted change type, cannot be split: it is left out and
  written to ``mixed_blocks.sql`` for review.
* ``apply --execute`` records what it applied in ``apply_state.json``. Run
  again on the same files, it stops instead of applying them twice.

How apply works
===============

Each file runs over one session, statement by statement. A *row block* (one
``BINLOG`` statement) can change many rows: if one row fails, the whole
statement is rolled back. ``apply`` goes on after an error (unless
``--stop-on-error``), ties every error to its block and table, and writes the
failed blocks, each in its own transaction with the error as a comment, to
``<log dir>/<file>/<db.table>.failed.sql``, which runs on its own.

Common errors:

1032 Can't find record
  The row to update or delete is not on the target.
1062 Duplicate entry
  The row to insert is already there.
1452 Cannot add or update a child row
  The parent row is missing: apply the parent's changes first, then re-run the
  failed file.
1227 Access denied
  ``GRANT REPLICATION_APPLIER ON *.* TO `user`@`host`;``

Running the ``DELETE``\ s before the ``INSERT``\ s breaks the order: a row
created and deleted on the source after the start point cannot be deleted yet
(1032). Re-run the failed delete files after the inserts. ``--split`` files and
per-table files (the default for both) lose the order across tables: a child
row can be inserted before its parent (1452), and a transaction that changed
several tables is split. For such tables use ``--insupd-layout single``: one
``insupd.sql`` in the original order.

Interrupted runs
================

When a file stops early (Ctrl-C, a lost connection, or ``--stop-on-error``),
the report says ``NOT FINISHED``, the line of the last committed transaction,
and how many units did not run, and ``apply`` exits with 3. Ctrl-C stops after
the current statement and rolls back the open transaction; a second Ctrl-C
cancels the running statement. The tool never reconnects in the middle of a
file.

``--resume`` skips the files that are done, and runs the rest of a partly
applied file from the transaction after the last committed one, after the
header, format description and session settings it needs. Nothing runs twice.
It refuses a file that changed since. ``--restart`` applies the files again
from the start.

Options
=======

Range (``prepare``, ``extract``, ``counts``, ``verify``, ``conflicts``,
``to-sql``, ``origins``):

``FILES``
  Binary logs (sorted by number), or SQL files and directories of them.
``--start-file``, ``--start-position``, ``--stop-file``, ``--stop-position``
  Binlog coordinates.
``--start-datetime``, ``--stop-datetime``
  ``'YYYY-MM-DD HH:MM:SS'``, UTC.
``--include-gtids``, ``--exclude-gtids``
  GTID sets.
``--tmp-dir``
  Where to write the temporary binlogs rebuilt from SQL files.

Tables: ``--include`` and ``--exclude`` (repeatable; file or comma list of
``db.table`` and ``db.*``, matched without regard to case).

``prepare``: ``-o DIR``, ``--deletes``, ``--insupd``, ``--insupd-separate``,
``--deletes-layout per-table|single``, ``--insupd-layout per-table|single``,
``--keep-all``, ``--no-counts``, ``--keep-gtids``, ``--target-binlog on|off``,
``--overwrite``.

``filter``: ``-o``, ``--mode delete|insert|update|insupd|insdel|all``,
``--split``, ``--target-binlog``.

``apply``: ``--execute``, ``--log-dir`` (default ``apply_logs``),
``--stop-on-error``, ``--idempotent`` (``rbr_exec_mode=IDEMPOTENT``: missing
rows and duplicate keys are skipped silently), ``--include-failed``,
``--resume``, ``--restart``, ``--schema-check stop|warn|off``.

Throttling (``apply``, between transactions):

``--sleep SECS``, ``--sleep-every N``
  Sleep SECS seconds every N transactions.
``--max-lag SECS``, ``--replica DSN``
  Pause while a replica is more than SECS seconds behind, or its replication is
  not running. A replica is a DSN or ``host[:port]``; what it does not give
  comes from the target's DSN.
``--max-threads-running N``
  Pause while the target has more ``Threads_running``.
``--check-interval SECS``
  Seconds between checks (default 1).

``verify`` and ``conflicts``: ``--show N`` (default 20), ``--batch-rows N``
(rows per query, default 200), ``-o FILE`` (the report with every row).

``to-sql``: ``-o FILE``, ``--where key|full``, ``--idempotent`` (``INSERT ...
ON DUPLICATE KEY UPDATE``), ``--target-binlog``.

Connection (defaults for every DSN):

``-h``, ``--host``; ``-P``, ``--port``; ``-u``, ``--user``; ``-p``, ``--password``; ``-S``, ``--socket``; ``-A``, ``--charset``
  As in the DSN.
``-F``, ``--defaults-file``
  Read ``user``, ``password``, ``host``, ``port`` and ``socket`` from its
  ``[client]`` section (default ``~/.my.cnf`` when it exists).
``--ask-pass``
  Prompt for the password.
``--ssl-mode``
  ``disabled``, ``preferred`` (default), ``required``, ``verify_identity``.
``--connect-timeout``
  Seconds (default 5).

``origins``: ``--local-server-id N`` (the instance's ``server_id``; default:
from the binlog files), ``--ignore-tables TABLES`` (leave out transactions
that change only these tables), ``--details`` (list the tables of the
replicated runs too).

General:

``--mysqlbinlog PATH``
  The ``mysqlbinlog`` program (default: the one in ``PATH``).
``--config FILE[,FILE]``
  Read these configuration files instead of the defaults; must be first.
``--help``, ``--version``

Exit status
===========

``0``
  Done.
``1``
  Failures, differences, conflicts, or statement-format changes left out;
  for ``origins``, direct writes found.
``2``
  An error, or a safety check stopped the run.
``3``
  A file did not finish, or some tables could not be checked.

Configuration files
===================

``/etc/percona-toolkit/percona-toolkit.conf``,
``/etc/percona-toolkit/pt-binlog-backfill.conf``, ``~/.percona-toolkit.conf``
and ``~/.pt-binlog-backfill.conf``, read in this order; one option per line,
without the dashes. Options a command does not have are ignored.

.. code-block:: text

   user=backfill
   defaults-file=/root/target.cnf
   log-dir=/var/log/backfill

Privileges
==========

* ``download``: ``REPLICATION SLAVE`` and ``REPLICATION CLIENT`` on the source.
* ``apply``: ``INSERT``, ``UPDATE``, ``DELETE`` on the replayed tables, and
  ``REPLICATION_APPLIER`` (or ``SUPER``) for ``BINLOG`` statements; with
  ``--idempotent``, ``SESSION_VARIABLES_ADMIN``. Plain SQL from ``to-sql``
  needs no ``REPLICATION_APPLIER``.
* ``verify``, ``conflicts``, ``to-sql``: ``SELECT`` on the tables.
* ``--max-lag``: ``REPLICATION CLIENT`` on the replicas.

Authors
=======

Arunjith Aravindan

ABOUT PERCONA TOOLKIT
=====================

This tool is part of Percona Toolkit, a collection of advanced command-line
tools for MySQL developed by Percona.  Percona Toolkit was forked from two
projects in June, 2011: Maatkit and Aspersa.  Those projects were created by
Baron Schwartz and primarily developed by him and Daniel Nichter.  Visit
`http://www.percona.com/software/ <http://www.percona.com/software/>`_ to learn about other free, open-source
software from Percona.

COPYRIGHT, LICENSE, AND WARRANTY
================================

This program is copyright 2026 Percona LLC and/or its affiliates.

THIS PROGRAM IS PROVIDED "AS IS" AND WITHOUT ANY EXPRESS OR IMPLIED
WARRANTIES, INCLUDING, WITHOUT LIMITATION, THE IMPLIED WARRANTIES OF
MERCHANTABILITY AND FITNESS FOR A PARTICULAR PURPOSE.

This program is free software; you can redistribute it and/or modify it under
the terms of the GNU General Public License as published by the Free Software
Foundation, version 2.

You should have received a copy of the GNU General Public License, version 2
along with this program; if not, see <https://www.gnu.org/licenses/>.

VERSION
=======

:program:`pt-binlog-backfill` 0.4.0
