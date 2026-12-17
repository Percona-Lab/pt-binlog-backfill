#!/usr/bin/env python3
"""pt-binlog-backfill: replay chosen row changes from MySQL binary logs onto another server.

Typical use: after a failover, blue/green switchover or rollback, copy the row changes made
on one server (the source) after a point in time onto another server (the target), for some
tables only and some change types only (for example DELETEs first, then INSERTs and UPDATEs).

The range can be given with binlog coordinates (file and position), with GTIDs, or with
times. Only row-based events (binlog_format=ROW) are replayed.

Subcommands:
  download  copy binary logs from a server (read-only: mysqlbinlog --read-from-remote-server)
  locate    find the file and position of a GTID or of a time in local binlog files
  prepare   extract and filter in one pass: delete files, an insert/update file, row counts
  extract   turn binlog files into a replayable SQL file (mysqlbinlog), for a range
  counts    count the inserted, updated and deleted rows per table, in binlogs or a SQL file
  filter    keep the row changes of chosen types and tables, in one file or one file per table
  apply     run SQL files on the target, one mysql session each; map every error to its table
            and write a re-runnable file of the failed changes (dry run unless --execute);
            --resume continues an interrupted run after its last committed transaction
  verify    check that the target holds the final state of every row the binlogs changed:
            missing rows, rows that should be gone, different values (read-only)
  conflicts before applying: rows on the target that differ from what the changes expect (read-only)
  to-sql    write the row changes as plain INSERT, UPDATE and DELETE statements
  decode    show the rows of a SQL file in readable form (mysqlbinlog -vv)

Only "apply --execute" changes data, and only on the server given to it. Every other
subcommand reads files or runs read-only statements.

Requires Python 3.7+, and the mysql and mysqlbinlog clients (8.0 or newer is best).
"""

import argparse
import base64
import bisect
import fnmatch
import glob
import io
import json
import os
import re
import shutil
import struct
import subprocess
import sys
import time
from array import array
from collections import Counter, OrderedDict, defaultdict
from datetime import datetime, timezone

__version__ = "0.3.0"
TOOL = "pt-binlog-backfill"

# Binlog event types
FORMAT_DESCRIPTION_EVENT = 15
TABLE_MAP_EVENT = 19
WRITE_TYPES = (23, 30)  # WRITE_ROWS v1, v2
UPDATE_TYPES = (24, 31, 39)  # UPDATE_ROWS v1, v2, PARTIAL_UPDATE_ROWS
DELETE_TYPES = (25, 32)  # DELETE_ROWS v1, v2
EVENT_HEADER_LEN = 19
BINLOG_MAGIC = b"\xfebin"

TYPE_NAMES = {"I": "insert", "U": "update", "D": "delete"}
MODES = {
    "delete": {"D"},
    "insert": {"I"},
    "update": {"U"},
    "insupd": {"I", "U"},
    "insdel": {"I", "D"},
    "all": {"I", "U", "D"},
}
SYSTEM_DBS = {"mysql", "sys", "performance_schema", "information_schema"}

SQL_LOG_BIN_OFF = "/*!32316 SET @OLD_SQL_LOG_BIN=@@SQL_LOG_BIN, SQL_LOG_BIN=0*/;"
SQL_LOG_BIN_RESTORE = "/*!32316 SET SQL_LOG_BIN=@OLD_SQL_LOG_BIN*/;"
END_MARK = "/*!*/;"

MYSQL_ERROR_RE = re.compile(r"^ERROR (\d+) \(([^)]*)\) at line (\d+): (.*)$")


def stderr(message):
    print(message, file=sys.stderr, flush=True)


def die(message, code=2):
    stderr(f"{TOOL}: error: {message}")
    sys.exit(code)


def utc_env():
    """mysqlbinlog prints and reads times in the local time zone: make it UTC"""
    env = dict(os.environ)
    env["TZ"] = "UTC"
    return env


def need(program):
    path = shutil.which(program)
    if not path:
        die(f"{program} is not in PATH")
    return path


# ---------------------------------------------------------------------------------------
# Reading mysqlbinlog output
# ---------------------------------------------------------------------------------------
class Statement:
    """One statement of mysqlbinlog output, with the comment lines before it"""

    __slots__ = ("kind", "lines", "comments", "start", "end", "pos", "key", "info")

    def __init__(self, kind, lines, comments, start, end, pos, key=None):
        self.kind = kind  # header, block, begin, commit, persistent, txn, other, trailer
        self.lines = lines
        self.comments = comments
        self.start = start  # first line number (1-based), comments not counted
        self.end = end
        self.pos = pos  # the last "# at N" seen
        self.key = key  # for persistent statements: what they set

    def text(self, with_comments=True):
        lines = (self.comments if with_comments else []) + self.lines
        return "\n".join(lines) + "\n"


SESSION_SET_RE = re.compile(r"^SET\s+@@session\.([a-z_0-9]+)\s*=\s*(.*)$", re.IGNORECASE | re.DOTALL)
VERSION_COMMENT_RE = re.compile(r"^/\*!\d{5}\s+(.*?)\*/(?:/\*!\*/;)?$", re.DOTALL)
# Session variables that mysqlbinlog sets again for every transaction
PER_TRANSACTION_VARS = {"original_commit_timestamp", "original_server_version", "immediate_server_version"}


def classify(first):
    """Give the kind of a statement, and its key when it sets session state that later events need.

    mysqlbinlog writes a session setting only when it changes, so a setting must follow the
    blocks it applies to even when the transaction it came with is filtered out.
    """
    head = first.strip()
    if head.startswith("BINLOG '"):
        return "block", None
    inner = head
    match = VERSION_COMMENT_RE.match(head)
    if match:  # /*!50616 SET ... */ : look at the statement inside
        inner = match.group(1).strip()
    word = re.match(r"^([A-Za-z]+)", inner)
    word = word.group(1).upper() if word else ""
    if word == "BEGIN" or inner.upper().startswith("XA START"):
        return "begin", None
    if word in ("COMMIT", "ROLLBACK") or inner.upper().startswith(("XA END", "XA PREPARE", "XA COMMIT")):
        return "commit", None
    match = SESSION_SET_RE.match(inner)
    if match:
        name = match.group(1).lower()
        if name == "gtid_next":
            # AUTOMATIC stays for every later transaction; a named GTID is for one transaction
            return ("persistent", "gtid_next") if "AUTOMATIC" in match.group(2).upper() else ("txn", None)
        if name in PER_TRANSACTION_VARS:
            return "txn", None
        return "persistent", inner.split("=", 1)[0].strip().lower()
    if head.startswith("/*!\\C"):
        return "persistent", "charset"
    if inner.lower().startswith("use "):
        return "persistent", "use"
    if word == "SET" or head.startswith("/*!"):
        return "txn", None
    return "other", None


def read_statements(handle):
    """Split mysqlbinlog output into statements.

    The output has a header (up to the first "# at" line), then statements that end with
    the /*!*/; delimiter, each after its comment lines, then a trailer from "DELIMITER ;".
    """
    header = []
    comments = []
    current = []
    start = 0
    pos = None
    line_no = 0
    in_header = True
    in_trailer = False
    trailer = []
    for raw in handle:
        line_no += 1
        line = raw.rstrip("\n").rstrip("\r")
        if in_trailer:
            trailer.append(line)
            continue
        if in_header:
            if line.startswith("# at ") or line.startswith("BINLOG '"):
                in_header = False
                yield Statement("header", header, [], 1, line_no - 1, None)
            else:
                header.append(line)
                continue
        if not current:
            if line.startswith("#"):
                comments.append(line)
                if line.startswith("# at "):
                    pos = line[5:].strip()
                continue
            if not line.strip():
                continue
            if line.startswith("DELIMITER ;"):
                in_trailer = True
                trailer.append(line)
                continue
            start = line_no
        current.append(line)
        if line.rstrip().endswith(END_MARK):
            kind, key = classify(current[0])
            yield Statement(kind, current, comments, start, line_no, pos, key)
            current, comments = [], []
    if in_header:
        yield Statement("header", header, [], 1, line_no, None)
    if current:  # a statement without its delimiter: the file is cut
        kind, key = classify(current[0])
        yield Statement(kind, current, comments, start, line_no, pos, key)
    yield Statement("trailer", trailer, [], line_no - len(trailer) + 1, line_no, None)


# ---------------------------------------------------------------------------------------
# Decoding BINLOG '...' blocks
# ---------------------------------------------------------------------------------------
def block_bytes(lines):
    """Decode the base64 lines of a BINLOG statement into raw event bytes"""
    raw = bytearray()
    chunk = ""
    for line in lines[1:]:
        text = line.strip()
        if text.startswith("'"):
            break
        chunk += text
        if chunk.endswith("="):  # mysqlbinlog encodes each event on its own
            raw += base64.b64decode(chunk)
            chunk = ""
    if chunk:
        raw += base64.b64decode(chunk)
    return bytes(raw)


def iter_events(raw):
    """Give (type, header and body bytes) of each event"""
    offset = 0
    while offset + EVENT_HEADER_LEN <= len(raw):
        event_type = raw[offset + 4]
        size = struct.unpack_from("<I", raw, offset + 9)[0]
        if size < EVENT_HEADER_LEN or offset + size > len(raw):
            break
        yield event_type, raw[offset : offset + size]
        offset += size


class BlockInfo:
    """What a BINLOG block holds"""

    __slots__ = ("fde", "server_id", "server_version", "tables", "columns", "pairs", "events", "raw")

    def __init__(self):
        self.fde = False
        self.server_id = None
        self.server_version = None
        self.columns = {}  # db.table -> column types, as the table map event gives them
        self.tables = []  # db.table, in order
        self.pairs = set()  # (db.table, I/U/D)
        self.events = Counter()  # (db.table, I/U/D) -> rows events
        self.raw = b""


# metadata bytes per column type in a table map event
TYPE_METADATA_LEN = {4: 1, 5: 1, 252: 1, 255: 1, 245: 1, 242: 1, 17: 1, 18: 1, 19: 1, 15: 2, 253: 2, 16: 2, 246: 2,
                     254: 2, 247: 2, 248: 2}
TYPE_NAMES_BINLOG = {
    0: "DECIMAL", 1: "TINYINT", 2: "SMALLINT", 3: "INT", 4: "FLOAT", 5: "DOUBLE", 7: "TIMESTAMP", 8: "BIGINT",
    9: "MEDIUMINT", 10: "DATE", 11: "TIME", 12: "DATETIME", 13: "YEAR", 14: "DATE", 15: "VARCHAR", 16: "BIT",
    17: "TIMESTAMP", 18: "DATETIME", 19: "TIME", 242: "VECTOR", 245: "JSON", 246: "DECIMAL", 247: "ENUM", 248: "SET",
    249: "BLOB/TEXT", 250: "BLOB/TEXT", 251: "BLOB/TEXT", 252: "BLOB/TEXT", 253: "VARCHAR", 254: "CHAR",
    255: "GEOMETRY",
}
_BLOBS = {"tinytext", "text", "mediumtext", "longtext", "tinyblob", "blob", "mediumblob", "longblob"}
_GEOMETRY = {"geometry", "point", "linestring", "polygon", "multipoint", "multilinestring", "multipolygon",
             "geomcollection", "geometrycollection"}
# the information_schema DATA_TYPEs each binlog column type can be
TYPE_MATCHES = {
    0: {"decimal"}, 246: {"decimal"}, 1: {"tinyint"}, 2: {"smallint"}, 9: {"mediumint"}, 3: {"int"},
    8: {"bigint"}, 4: {"float"}, 5: {"double"}, 7: {"timestamp"}, 17: {"timestamp"}, 10: {"date"}, 14: {"date"},
    11: {"time"}, 19: {"time"}, 12: {"datetime"}, 18: {"datetime"}, 13: {"year"}, 15: {"varchar", "varbinary"},
    253: {"varchar", "varbinary"}, 16: {"bit"}, 245: {"json"}, 247: {"enum"}, 248: {"set"},
    254: {"char", "binary"}, 249: _BLOBS, 250: _BLOBS, 251: _BLOBS, 252: _BLOBS, 255: _GEOMETRY, 242: {"vector"},
}


def packed_int(data, pos):
    first = data[pos]
    if first < 251:
        return first, pos + 1
    size = {252: 2, 253: 3, 254: 8}.get(first)
    if size is None:
        raise ValueError("bad packed integer")
    return int.from_bytes(data[pos + 1 : pos + 1 + size], "little"), pos + 1 + size


def table_map_columns(body, pos):
    """The column types of a table map event; CHAR columns that are really ENUM or SET get those types"""
    count, pos = packed_int(body, pos)
    types = list(body[pos : pos + count])
    if len(types) != count:
        raise ValueError("short table map event")
    pos += count
    _, pos = packed_int(body, pos)
    for i, column_type in enumerate(types):
        size = TYPE_METADATA_LEN.get(column_type, 0)
        if column_type == 254:  # STRING: the real type is in the first metadata byte
            real = body[pos] | 0x30
            if real in (247, 248):
                types[i] = real
        pos += size
    return types


def block_info(lines, keep_raw=False):
    raw = block_bytes(lines)
    info = BlockInfo()
    if keep_raw:
        info.raw = raw
    table_ids = {}
    for event_type, event in iter_events(raw):
        body = event[EVENT_HEADER_LEN:]
        if event_type == FORMAT_DESCRIPTION_EVENT:
            info.fde = True
            info.server_id = struct.unpack_from("<I", event, 5)[0]
            info.server_version = body[2:52].split(b"\0", 1)[0].decode("ascii", "replace")
        elif event_type == TABLE_MAP_EVENT and len(body) > 10:
            table_id = int.from_bytes(body[0:6], "little")
            db_len = body[8]
            db = body[9 : 9 + db_len].decode("utf-8", "replace")
            p = 9 + db_len + 1
            name_len = body[p]
            name = body[p + 1 : p + 1 + name_len].decode("utf-8", "replace")
            table = f"{db}.{name}"
            table_ids[table_id] = table
            if table not in info.tables:
                info.tables.append(table)
            if table not in info.columns:
                try:
                    info.columns[table] = table_map_columns(body, p + 1 + name_len + 1)
                except (IndexError, ValueError):
                    pass
        elif event_type in WRITE_TYPES + UPDATE_TYPES + DELETE_TYPES and len(body) >= 6:
            table = table_ids.get(int.from_bytes(body[0:6], "little"), "unknown.unknown")
            kind = "I" if event_type in WRITE_TYPES else "U" if event_type in UPDATE_TYPES else "D"
            info.pairs.add((table, kind))
            info.events[(table, kind)] += 1
    return info


# ---------------------------------------------------------------------------------------
# Table selection
# ---------------------------------------------------------------------------------------
def read_table_list(values):
    """Read db.table patterns from files and comma-separated lists"""
    patterns = []
    for value in values or []:
        if os.path.isfile(value):
            with open(value, encoding="utf-8") as handle:
                items = handle.read().split("\n")
        else:
            items = value.split(",")
        for item in items:
            item = item.split("#", 1)[0].replace("`", "").strip().lower()
            if item:
                patterns.append(item)
    return patterns


class TableMatcher:
    """Which tables to keep: --include and --exclude, db.table or db.* patterns, case ignored"""

    def __init__(self, include=None, exclude=None):
        self.include = [p.replace("`", "").strip().lower() for p in include or []]
        self.exclude = [p.replace("`", "").strip().lower() for p in exclude or []]
        self.cache = {}

    def system(self, table):
        return table.split(".", 1)[0].lower() in SYSTEM_DBS

    def __call__(self, table):
        if table not in self.cache:
            key = table.lower()
            keep = not self.system(table)
            if keep and self.include:
                keep = any(fnmatch.fnmatchcase(key, p) for p in self.include)
            if keep and self.exclude:
                keep = not any(fnmatch.fnmatchcase(key, p) for p in self.exclude)
            self.cache[table] = keep
        return self.cache[table]


def decide(info, types, matcher):
    """keep, drop, system or mixed, for a data block"""
    wanted = [(t, k) for t, k in info.pairs if matcher(t) and k in types]
    if not info.pairs:
        return "drop"
    if len(wanted) == len(info.pairs):
        return "keep"
    if wanted:
        return "mixed"
    if all(matcher.system(t) for t, _ in info.pairs):
        return "system"
    return "drop"


# ---------------------------------------------------------------------------------------
# Writing SQL files
# ---------------------------------------------------------------------------------------
def adjust_header(lines, target_binlog):
    """Keep or turn off the target's binary logging in a header"""
    lines = [line for line in lines if "SQL_LOG_BIN=0" not in line]
    if target_binlog == "off":
        lines = [SQL_LOG_BIN_OFF] + lines
    return lines


def adjust_trailer(lines, target_binlog):
    lines = [line for line in lines if "SQL_LOG_BIN" not in line]
    if not lines:
        lines = ["DELIMITER ;"]
    if target_binlog == "off":
        lines.append(SQL_LOG_BIN_RESTORE)
    return lines


class SqlWriter:
    """A replayable SQL file: header, format description, session state, transactions"""

    def __init__(self, path, header, target_binlog, encoding="latin-1"):
        self.path = path
        self.header = header
        self.target_binlog = target_binlog
        self.encoding = encoding
        self.handle = None
        self.fde = None
        self.written_fde = None
        self.state = {}
        self.blocks = 0
        self.per_table = Counter()

    def open(self):
        if self.handle is None:
            os.makedirs(os.path.dirname(os.path.abspath(self.path)), exist_ok=True)
            self.handle = open(self.path, "w", encoding=self.encoding, newline="\n")
            self.handle.write("\n".join(adjust_header(self.header, self.target_binlog)) + "\n")

    def write(self, text):
        self.open()
        self.handle.write(text)

    def sync(self, fde, state):
        """Write the format description and the session state the next block needs"""
        self.open()
        if fde is not None and fde is not self.written_fde:
            self.handle.write(fde.text())
            self.written_fde = fde
        for key, statement in state.items():
            if self.state.get(key) is not statement:
                self.handle.write(statement.text(with_comments=False))
                self.state[key] = statement

    def close(self, trailer, gtid_auto=None):
        if self.handle is None:
            return
        if gtid_auto is not None:
            self.handle.write(gtid_auto.text(with_comments=False))
        self.handle.write("\n".join(adjust_trailer(list(trailer), self.target_binlog)) + "\n")
        self.handle.close()
        self.handle = None


def safe_name(key):
    return re.sub(r"[^A-Za-z0-9_.+-]", "_", key)[:200]


# ---------------------------------------------------------------------------------------
# The filter engine: one pass over mysqlbinlog output, any number of outputs (jobs)
# ---------------------------------------------------------------------------------------
class Job:
    """One output: change types and tables, in one file (original order) or one file per table"""

    def __init__(self, name, types, matcher, output, split, target_binlog):
        self.name = name
        self.types = types
        self.matcher = matcher
        self.output = output
        self.split = split
        self.target_binlog = target_binlog
        if split:
            self.side_dir, self.prefix = output, "_"
        else:
            self.side_dir, self.prefix = os.path.dirname(os.path.abspath(output)), os.path.basename(output) + "."
        self.writers = OrderedDict()
        self.mixed = None
        self.stats = Counter()
        self.kept = Counter()  # (table, kind) -> rows events kept

    def side_path(self, name):
        return os.path.join(self.side_dir, self.prefix + name)

    def writer_for(self, key, header):
        if key not in self.writers:
            path = os.path.join(self.output, safe_name(key) + ".sql") if self.split else self.output
            self.writers[key] = SqlWriter(path, header, self.target_binlog)
        return self.writers[key]

    def emit(self, unit, header, fde, state):
        """Write the wanted blocks of one transaction, with its other statements"""
        groups = OrderedDict()
        for statement in unit:
            if statement.kind != "block":
                continue
            info = statement.info
            verdict = decide(info, self.types, self.matcher)
            self.stats[f"blocks {verdict}"] += 1
            if verdict == "keep":
                key = "+".join(info.tables) if self.split else "all"
                groups.setdefault(key, []).append(statement)
                for pair, count in info.events.items():
                    self.kept[pair] += count
            elif verdict == "mixed":
                if self.mixed is None:
                    self.mixed = SqlWriter(self.side_path("mixed_blocks.sql"), header, self.target_binlog)
                self.mixed.sync(fde, state)
                self.mixed.write(f"# MIXED: {describe(info)}\nBEGIN\n/*!*/;\n" + statement.text() + "COMMIT/*!*/;\n")
                self.mixed.blocks += 1
        for key, chosen in groups.items():
            writer = self.writer_for(key, header)
            writer.sync(fde, state)
            ids = {id(s) for s in chosen}
            for statement in unit:
                if statement.kind != "block":
                    writer.write(statement.text())
                elif id(statement) in ids:
                    writer.write(statement.text())
                    writer.blocks += 1

    def close(self, trailer, gtid_auto):
        for writer in self.writers.values():
            writer.close(trailer, gtid_auto)
        if self.mixed is not None:
            self.mixed.close(trailer)

    def report(self, title):
        stats = self.stats
        lines = [
            title,
            f"  row blocks kept: {stats['blocks keep']}",
            f"  row blocks of other types or tables dropped: {stats['blocks drop']}",
            f"  row blocks of system tables dropped (mysql, sys, ...): {stats['blocks system']}",
            f"  mixed row blocks skipped: {stats['blocks mixed']}",
        ]
        if stats["blocks mixed"]:
            lines.append(
                f"  WARNING: {stats['blocks mixed']} blocks change a wanted table and an unwanted table or type in one "
                f"statement (triggers, multi-table statements). They are in {self.side_path('mixed_blocks.sql')}: "
                "review them before deciding."
            )
        lines.append(f"  {'TABLE':55} {'INSERT':>8} {'UPDATE':>8} {'DELETE':>8}   (rows events kept)")
        for table in sorted({t for t, _ in self.kept}):
            counts = [self.kept.get((table, k), 0) for k in "IUD"]
            lines.append(f"  {table:55} {counts[0]:8} {counts[1]:8} {counts[2]:8}")
        if not self.writers:
            lines.append("  nothing kept: no file written")
        elif self.split:
            lines.append(f"  files written: {len(self.writers)} in {self.output}")
        else:
            lines.append(f"  file written: {self.output}")
        return lines


DML_RE = re.compile(
    r"^\s*(?:/\*(?!!).*?\*/\s*)*(INSERT|REPLACE|UPDATE|DELETE|LOAD\s+DATA|LOAD\s+XML)\b", re.IGNORECASE | re.DOTALL
)
NAME = r"(?:`(?:[^`]|``)+`|[A-Za-z0-9_$]+)"
DML_TABLE_RE = {
    "INSERT": re.compile(
        rf"^\s*INSERT\s+(?:(?:LOW_PRIORITY|DELAYED|HIGH_PRIORITY|IGNORE)\s+)*(?:INTO\s+)?({NAME}(?:\.{NAME})?)", re.I
    ),
    "REPLACE": re.compile(rf"^\s*REPLACE\s+(?:(?:LOW_PRIORITY|DELAYED)\s+)*(?:INTO\s+)?({NAME}(?:\.{NAME})?)", re.I),
    "UPDATE": re.compile(rf"^\s*UPDATE\s+(?:(?:LOW_PRIORITY|IGNORE)\s+)*({NAME}(?:\.{NAME})?)", re.I),
    "DELETE": re.compile(rf"^\s*DELETE\s+(?:(?:LOW_PRIORITY|QUICK|IGNORE)\s+)*FROM\s+({NAME}(?:\.{NAME})?)", re.I),
    "LOAD": re.compile(rf"INTO\s+TABLE\s+({NAME}(?:\.{NAME})?)", re.I),
}
USE_RE = re.compile(rf"^use\s+({NAME})", re.IGNORECASE)


def unquote_name(name):
    return name[1:-1].replace("``", "`") if name.startswith("`") else name


def statement_dml(text, current_db):
    """For an INSERT/UPDATE/DELETE/REPLACE/LOAD DATA logged as a statement: (verb, db.table); otherwise None"""
    match = DML_RE.match(text)
    if not match:
        return None
    verb = match.group(1).split()[0].upper()
    body = re.sub(r"^\s*(?:/\*(?!!).*?\*/\s*)*", "", text, flags=re.DOTALL)
    found = DML_TABLE_RE[verb].search(body)
    table = "?"
    if found:
        parts = re.findall(NAME, found.group(1))
        parts = [unquote_name(p) for p in parts]
        if len(parts) == 1:
            parts = [current_db or "?"] + parts
        table = ".".join(parts[:2])
    return ("LOAD DATA" if verb == "LOAD" else verb), table


def run_engine(lines, jobs, skipped_path):
    """Read mysqlbinlog output once and feed every job. Give the overall statistics"""
    stats = Counter()
    header, trailer = [], []
    fde = None
    state = OrderedDict()
    unit = []  # statements since the last transaction end
    gtid_auto = None
    skipped = None
    inside = False
    current_db = None

    def emit(unit):
        if any(s.kind == "block" for s in unit):
            for job in jobs:
                job.emit(unit, header, fde, state)

    for statement in read_statements(lines):
        kind = statement.kind
        if kind == "header":
            header = statement.lines
        elif kind == "trailer":
            trailer = statement.lines
        elif kind == "block":
            statement.info = block_info(statement.lines)
            if statement.info.fde:
                fde = statement
            else:
                unit.append(statement)
                stats["row blocks"] += 1
        elif kind == "persistent":
            state[statement.key] = statement
            if statement.key == "use":
                match = USE_RE.match(statement.lines[0].strip())
                current_db = unquote_name(match.group(1)) if match else current_db
        elif kind == "begin":
            inside = True
            unit.append(statement)
        elif kind == "commit":
            unit.append(statement)
            emit(unit)
            unit, inside = [], False
        elif kind == "txn":
            unit.append(statement)
        else:  # DDL or statement-based DML: never replayed
            stats["statements skipped"] += 1
            dml = statement_dml("\n".join(statement.lines), current_db)
            if dml:
                stats["statement dml"] += 1
                stats[("dml",) + dml] += 1
            if inside:
                stats["statements skipped inside a transaction"] += 1
            if skipped is None:
                skipped = SqlWriter(skipped_path, header, "on")
                skipped.open()
            skipped.write(statement.text())
            if not inside:
                unit = []
    if unit and any(s.kind == "block" for s in unit):
        stats["incomplete transaction at the end"] += 1
        emit(unit + [Statement("commit", ["COMMIT/*!*/;"], [], 0, 0, None)])
    for job in jobs:
        job.close(trailer, gtid_auto)
    if skipped is not None:
        skipped.close(trailer)
    return stats


def engine_warnings(stats, skipped_path):
    lines = [f"  DDL or statement-based statements skipped: {stats['statements skipped']}"]
    if stats["statements skipped"]:
        lines[0] += f" (in {skipped_path}, never replayed)"
    if stats["statement dml"]:
        lines += statement_dml_error(stats, skipped_path)
    elif stats["statements skipped inside a transaction"]:
        lines.append(
            f"  WARNING: {stats['statements skipped inside a transaction']} non-row statements were inside "
            "transactions (binlog_format is not ROW for them). They are not replayed."
        )
    if stats["incomplete transaction at the end"]:
        lines.append("  WARNING: the input ends inside a transaction; its row blocks were written with a COMMIT.")
    return lines


def statement_dml_error(stats, skipped_path):
    """The loud part: data changes that the replay files do not have"""
    per = sorted(((k[1], k[2], n) for k, n in stats.items() if isinstance(k, tuple) and k[0] == "dml"),
                 key=lambda r: (-r[2], r[1], r[0]))
    lines = [
        f"  ERROR: {stats['statement dml']} INSERT/UPDATE/DELETE statements were logged in STATEMENT format "
        "(binlog_format STATEMENT or MIXED).",
        "         Their row changes are NOT in the replay files: the target will miss them unless you replay",
        f"         or fix them by hand. They are in {skipped_path}. Per table:",
        f"           {'STATEMENT':10} {'TABLE':55} {'COUNT':>8}",
    ]
    for verb, table, count in per[:50]:
        lines.append(f"           {verb:10} {table:55} {count:8}")
    if len(per) > 50:
        lines.append(f"           ... and {len(per) - 50} more (verb, table) pairs")
    return lines


def dml_exit_code(stats):
    """1 when statement-format data changes were left out, so scripts notice"""
    if stats["statement dml"]:
        stderr(f"ERROR: {stats['statement dml']} statement-format data changes are not in the replay files "
               "(see the summary)")
        return 1
    return 0


# ---------------------------------------------------------------------------------------
# filter
# ---------------------------------------------------------------------------------------
def run_filter(args):
    matcher = TableMatcher(read_table_list(args.include), read_table_list(args.exclude))
    if args.split:
        os.makedirs(args.output, exist_ok=True)
    job = Job(args.mode, MODES[args.mode], matcher, args.output, args.split, args.target_binlog)
    skipped_path = job.side_path("skipped_statements.sql")
    with open(args.input, encoding="latin-1", newline="") as handle:
        stats = run_engine(handle, [job], skipped_path)
    lines = job.report(f"MODE={args.mode}  input={args.input}")
    lines[5:5] = engine_warnings(stats, skipped_path)
    report = "\n".join(lines)
    print(report)
    with open(job.side_path("filter_summary.txt"), "w", encoding="utf-8") as handle:
        handle.write(report + "\n")
    return dml_exit_code(stats)


# ---------------------------------------------------------------------------------------
# prepare: extract and filter in one pass, for deletes and inserts/updates
# ---------------------------------------------------------------------------------------
def table_choice(values):
    """--deletes all, or patterns: give (requested, include patterns)"""
    if not values:
        return False, []
    if any(v.strip().lower() == "all" for v in values):
        return True, []
    patterns = read_table_list(values)
    if not patterns:
        die(f"no table in {', '.join(values)}")
    return True, patterns


def tee(lines, handle):
    for line in lines:
        handle.write(line)
        yield line


def run_prepare(args):
    mysqlbinlog = need("mysqlbinlog")
    files, options = select_range(args)
    out = args.output
    if os.path.isdir(out) and os.listdir(out) and not args.overwrite:
        die(f"{out} is not empty: use another directory, or --overwrite")
    os.makedirs(out, exist_ok=True)

    want_deletes, delete_tables = table_choice(args.deletes)
    want_insupd, insupd_tables = table_choice(args.insupd)
    want_separate, separate_tables = table_choice(args.insupd_separate)
    jobs = []
    if want_deletes:
        split = args.deletes_layout == "per-table"
        path = os.path.join(out, "deletes" if split else "deletes.sql")
        jobs.append(Job("deletes", MODES["delete"], TableMatcher(delete_tables), path, split, args.target_binlog))
    if want_insupd:
        split = args.insupd_layout == "per-table"
        path = os.path.join(out, "insupd" if split else "insupd.sql")
        matcher = TableMatcher(insupd_tables, separate_tables)  # the separate tables get their own files
        jobs.append(Job("inserts and updates", MODES["insupd"], matcher, path, split, args.target_binlog))
    if want_separate:
        path = os.path.join(out, "insupd_separate")
        jobs.append(
            Job(
                "inserts and updates, one file per table",
                MODES["insupd"],
                TableMatcher(separate_tables),
                path,
                True,
                args.target_binlog,
            )
        )
    if not jobs and args.no_counts:
        die("nothing to do: give --deletes and/or --insupd, or leave out --no-counts for the counts only")
    for job in jobs:
        if job.split:
            os.makedirs(job.output, exist_ok=True)

    command = [mysqlbinlog, *options]
    if not args.keep_gtids:
        command.append("--skip-gtids")
    command += files
    skipped_path = os.path.join(out, "skipped_statements.sql")
    started = time.time()
    stats = Counter()
    if True:  # also for the counts only: it finds the statement-format changes
        stderr("reading: " + " ".join(command))
        proc = subprocess.Popen(command, stdout=subprocess.PIPE, stderr=subprocess.PIPE, env=utc_env())
        reader = io.TextIOWrapper(proc.stdout, encoding="latin-1", newline="")
        lines = reader
        all_handle = None
        if args.keep_all:
            all_handle = open(os.path.join(out, "all.sql"), "w", encoding="latin-1", newline="")
            lines = tee(lines, all_handle)
        try:
            stats = run_engine(lines, jobs, skipped_path)
        finally:
            if all_handle is not None:
                all_handle.close()
            reader.close()
        error = proc.stderr.read().decode("utf-8", "replace")
        proc.stderr.close()
        if proc.wait() != 0:
            die(f"mysqlbinlog failed: {error.strip()}")
        if error.strip():
            stderr(error.rstrip())

    report = [
        f"{TOOL} prepare  {datetime.now(timezone.utc):%Y-%m-%d %H:%M:%S} UTC",
        f"binlogs: {len(files)} file(s), {os.path.basename(files[0])} .. {os.path.basename(files[-1])}",
        "range: " + (" ".join(options) or "whole files"),
        "mysqlbinlog: " + " ".join(command),
        f"target binary logging when applied: {args.target_binlog}",
        "",
    ]
    if not want_deletes:
        report.append("deletes: not requested (no --deletes): none written")
    if not want_insupd and not want_separate:
        report.append("inserts and updates: not requested (no --insupd): none written")
    report += engine_warnings(stats, skipped_path)
    for job in jobs:
        report += [""] + job.report(f"== {job.name}")

    if not args.no_counts:
        stderr("counting rows per table (second read of the binlogs)")
        counts = defaultdict(Counter)
        count_args = argparse.Namespace(**vars(args))
        for line in decoded_lines(count_args, out):
            match = ROW_LINE_RE.match(line)
            if match:
                table = match.group(2).replace("`", "")
                if table.split(".", 1)[0].lower() not in SYSTEM_DBS:
                    counts[table][match.group(1).split()[0][0]] += 1
        rows = [f"{'TABLE':55} {'INSERT':>10} {'UPDATE':>10} {'DELETE':>10}  REPLAYED"]
        for table in sorted(counts):
            c = counts[table]
            replayed = []
            for job in jobs:
                has_rows = any(c[k] for k in job.types)
                label = "deletes" if job.types == MODES["delete"] else "ins/upd"
                if job.matcher(table) and has_rows and label not in replayed:
                    replayed.append(label)
            rows.append(f"{table:55} {c['I']:10} {c['U']:10} {c['D']:10}  {', '.join(replayed) or '-'}")
        with open(os.path.join(out, "expected_rows.txt"), "w", encoding="utf-8") as handle:
            handle.write("\n".join(rows) + "\n")
        report += ["", f"rows per table (all tables of the range): {os.path.join(out, 'expected_rows.txt')}"]
        if not jobs:
            report += rows

    report += ["", f"time: {time.time() - started:.0f}s", "", "next:"]
    if jobs:
        report.append(f"  {TOOL} conflicts {' '.join(j.output for j in jobs if j.writers)} -- -h TARGET   (read-only)")
    for job in jobs:
        if job.writers:
            report.append(f"  {TOOL} apply {job.output} -- -h TARGET            (dry run, then add --execute)")
    if jobs:
        report.append(f"  {TOOL} verify <the same binlogs and range> -- -h TARGET   (after applying: read-only)")
    if not jobs:
        report.append("  agree on the tables, then run prepare again with --deletes and/or --insupd")
    text = "\n".join(report)
    print(text)
    with open(os.path.join(out, "summary.txt"), "w", encoding="utf-8") as handle:
        handle.write(text + "\n")
    return dml_exit_code(stats)


def describe(info):
    return ", ".join(f"{TYPE_NAMES[k]} {t}" for t, k in sorted(info.pairs))


# ---------------------------------------------------------------------------------------
# Binlog files and ranges
# ---------------------------------------------------------------------------------------
def binlog_sort_key(path):
    match = re.search(r"\.(\d+)$", path)
    return (os.path.dirname(path), re.sub(r"\.\d+$", "", os.path.basename(path)), int(match.group(1)) if match else -1)


def expand_files(values):
    files = []
    for value in values:
        matches = glob.glob(value)
        files.extend(matches if matches else [value])
    files = sorted(set(files), key=binlog_sort_key)
    missing = [f for f in files if not os.path.isfile(f)]
    if missing:
        die(f"not a file: {', '.join(missing)}")
    return files


def is_binary_binlog(path):
    with open(path, "rb") as handle:
        return handle.read(4) == BINLOG_MAGIC


def version_tuple(text):
    match = re.search(r"(\d+)\.(\d+)(?:\.(\d+))?", text or "")
    return tuple(int(x or 0) for x in match.groups()) if match else None


def binlog_server_version(path):
    """The server version in the format description event at the start of a binlog file"""
    with open(path, "rb") as handle:
        head = handle.read(4 + EVENT_HEADER_LEN + 2 + 50)
    if head[:4] != BINLOG_MAGIC or len(head) < 4 + EVENT_HEADER_LEN + 52 or head[4 + 4] != FORMAT_DESCRIPTION_EVENT:
        return None
    body = head[4 + EVENT_HEADER_LEN :]
    return body[2:52].split(b"\0", 1)[0].decode("ascii", "replace")


_CHECKED_MYSQLBINLOG = set()


def check_mysqlbinlog(mysqlbinlog, server_version):
    """Warn when mysqlbinlog is older than the server that wrote the binlogs, or is MariaDB's"""
    if not server_version or (mysqlbinlog, server_version) in _CHECKED_MYSQLBINLOG:
        return
    _CHECKED_MYSQLBINLOG.add((mysqlbinlog, server_version))
    try:
        out = subprocess.run([mysqlbinlog, "--version"], stdout=subprocess.PIPE, stderr=subprocess.STDOUT,
                             check=False).stdout.decode("utf-8", "replace").strip()
    except OSError:
        return
    server = version_tuple(server_version)
    if "mariadb" in out.lower() and "mariadb" not in server_version.lower():
        stderr(f"WARNING: {mysqlbinlog} is MariaDB's mysqlbinlog; the binlogs were written by MySQL "
               f"{server_version}. Use MySQL's or Percona's mysqlbinlog.")
        return
    if "mariadb" in out.lower():
        return
    match = re.search(r"Ver\s+(\S+)", out)
    tool = version_tuple(match.group(1)) if match else None
    if tool and tool[:2] == (3, 4):
        tool = (5, 7, 0)  # MySQL 5.7 and older print "Ver 3.4"
    if server and tool and tool[:2] < server[:2]:
        stderr(f"WARNING: mysqlbinlog {'.'.join(map(str, tool))} is older than the server that wrote the binlogs "
               f"({server_version}): it may not read newer events (compressed transactions, partial JSON updates). "
               "Use a mysqlbinlog of the same version or newer.")


def select_range(args):
    """Give the binlog files and the mysqlbinlog range options"""
    files = expand_files(args.files)
    if files and os.path.isfile(files[0]) and is_binary_binlog(files[0]):
        mysqlbinlog = shutil.which("mysqlbinlog")
        if mysqlbinlog:
            check_mysqlbinlog(mysqlbinlog, binlog_server_version(files[0]))
    names = [os.path.basename(f) for f in files]
    if args.start_file:
        if args.start_file not in names:
            die(f"--start-file {args.start_file} is not among the files")
        files = files[names.index(args.start_file) :]
        names = names[names.index(args.start_file) :]
    if args.stop_file:
        if args.stop_file not in names:
            die(f"--stop-file {args.stop_file} is not among the files")
        files = files[: names.index(args.stop_file) + 1]
    if not files:
        die("no binlog file in the range")
    options = []
    if args.start_position is not None:
        if not args.start_file and len(files) > 1:
            stderr(f"note: --start-position applies to the first file, {os.path.basename(files[0])}")
        options.append(f"--start-position={args.start_position}")
    if args.stop_position is not None:
        if not args.stop_file and len(files) > 1:
            stderr(f"note: --stop-position applies to the last file, {os.path.basename(files[-1])}")
        options.append(f"--stop-position={args.stop_position}")
    for name in ("start_datetime", "stop_datetime"):
        value = getattr(args, name)
        if value:
            try:
                datetime.strptime(value, "%Y-%m-%d %H:%M:%S")
            except ValueError:
                die(f"--{name.replace('_', '-')} must be 'YYYY-MM-DD HH:MM:SS' (UTC)")
            options.append(f"--{name.replace('_', '-')}={value}")
    if args.include_gtids:
        options.append(f"--include-gtids={args.include_gtids}")
    if args.exclude_gtids:
        options.append(f"--exclude-gtids={args.exclude_gtids}")
    return files, options


def add_range_arguments(parser):
    group = parser.add_argument_group("range (binlog coordinates, GTIDs or UTC times; combine as needed)")
    group.add_argument("files", nargs="+", help="Binary log files, such as mysql-bin.0001* (sorted by number)")
    group.add_argument("--start-file", help="First binlog file of the range (base name)")
    group.add_argument("--start-position", type=int, help="Start position in the first file")
    group.add_argument("--stop-file", help="Last binlog file of the range (base name)")
    group.add_argument("--stop-position", type=int, help="Stop position in the last file")
    group.add_argument("--start-datetime", help="'YYYY-MM-DD HH:MM:SS', UTC")
    group.add_argument("--stop-datetime", help="'YYYY-MM-DD HH:MM:SS', UTC")
    group.add_argument("--include-gtids", help="Only these GTIDs, such as uuid:1000-2000")
    group.add_argument("--exclude-gtids", help="Leave these GTIDs out")


# ---------------------------------------------------------------------------------------
# extract
# ---------------------------------------------------------------------------------------
def run_extract(args):
    mysqlbinlog = need("mysqlbinlog")
    files, options = select_range(args)
    command = [mysqlbinlog, *options]
    if not args.keep_gtids:
        command.append("--skip-gtids")
    command += files
    stderr("running: " + " ".join(command))
    with open(args.output, "wb") as out:
        proc = subprocess.run(command, stdout=out, stderr=subprocess.PIPE, env=utc_env(), check=False)
    if proc.returncode != 0:
        stderr(proc.stderr.decode("utf-8", "replace"))
        die(f"mysqlbinlog failed with exit code {proc.returncode}")
    if proc.stderr:
        stderr(proc.stderr.decode("utf-8", "replace").rstrip())
    # The header decides whether the target writes its binary log
    fix_sql_log_bin(args.output, args.target_binlog)
    size = os.path.getsize(args.output)
    print(f"written: {args.output} ({size / 1048576:.1f} MiB) from {len(files)} file(s)")
    print(f"target binary logging when this file is applied: {args.target_binlog}")
    print("next: counts and filter this file, then apply the filtered file")
    return 0


def fix_sql_log_bin(path, target_binlog):
    """Rewrite only the header and trailer lines about SQL_LOG_BIN, in place"""
    tmp = path + ".tmp"
    with open(path, encoding="latin-1", newline="") as src, open(tmp, "w", encoding="latin-1", newline="") as dst:
        if target_binlog == "off":
            dst.write(SQL_LOG_BIN_OFF + "\n")
        for line in src:
            if "SQL_LOG_BIN" in line and line.lstrip().startswith("/*!32316"):
                continue
            dst.write(line)
        if target_binlog == "off":
            dst.write(SQL_LOG_BIN_RESTORE + "\n")
    os.replace(tmp, path)


# ---------------------------------------------------------------------------------------
# Rebuilding a binary binlog from a SQL file (for mysqlbinlog -vv)
# ---------------------------------------------------------------------------------------
def rebuild_binlog(sql_path, out_path, matcher=None, marks=None):
    """Write the events of the BINLOG blocks of a SQL file as a binary binlog file.

    With MARKS (a list), append (offset in the new file, transaction number) for every row block,
    so that the transactions of the SQL file can be found again in mysqlbinlog's output.
    """
    fde_written = False
    blocks = 0
    txn = 0
    with open(sql_path, encoding="latin-1", newline="") as handle, open(out_path, "wb") as out:
        out.write(BINLOG_MAGIC)
        for statement in read_statements(handle):
            if statement.kind == "begin":
                txn += 1
            if statement.kind != "block":
                continue
            info = block_info(statement.lines, keep_raw=True)
            if info.fde:
                if not fde_written:
                    out.write(info.raw)
                    fde_written = True
                continue
            if not fde_written:
                die(f"{sql_path}: no format description block before the first row block")
            if matcher is not None and not any(matcher(t) for t in info.tables):
                continue
            if marks is not None:
                marks.append((out.tell(), txn))
            out.write(info.raw)
            blocks += 1
    return blocks


# ---------------------------------------------------------------------------------------
# counts and decode
# ---------------------------------------------------------------------------------------
ROW_LINE_RE = re.compile(r"^### (INSERT INTO|UPDATE|DELETE FROM) (\S+)")


def sql_inputs(values):
    """SQL files (replay files, failed files) among VALUES, directories expanded; None if any is a binlog"""
    files = []
    for value in values:
        if os.path.isdir(value):
            found = glob.glob(os.path.join(value, "*.sql"))
            files += sorted(f for f in found if not os.path.basename(f).startswith("_"))
        elif os.path.isfile(value) and not is_binary_binlog(value):
            files.append(value)
        else:
            return None
    return files


def mysqlbinlog_lines(command, encoding, cleanup=None):
    proc = subprocess.Popen(command, stdout=subprocess.PIPE, env=utc_env())
    try:
        for raw in proc.stdout:
            yield raw.decode(encoding, "replace")
    finally:
        proc.stdout.close()
        code = proc.wait()
        if cleanup:
            os.unlink(cleanup)
        if code != 0:
            die(f"mysqlbinlog failed with exit code {code}")


def decoded_lines(args, tmp_dir, encoding="utf-8"):
    """mysqlbinlog -vv output of binlog files (with the range), or of SQL files.

    For SQL files, each is rebuilt as a binary binlog, and BEGIN and COMMIT/*!*/; lines are put
    back where the SQL file's transactions start and end (a rebuilt binlog has row events only).
    """
    mysqlbinlog = need("mysqlbinlog")
    sql_files = sql_inputs(args.files)
    if not sql_files:
        if sql_files is not None:
            die("no SQL file found in " + ", ".join(args.files))
        files, options = select_range(args)
        yield from mysqlbinlog_lines([mysqlbinlog, "--base64-output=DECODE-ROWS", "-vv", *options, *files], encoding)
        return
    for path in sql_files:
        rebuilt = os.path.join(tmp_dir, f".{TOOL}-{os.getpid()}.bin")
        marks = []
        rebuild_binlog(path, rebuilt, marks=marks)
        starts = [m[0] for m in marks]
        current = None
        yield f"# {TOOL}: {path}\n"
        command = [mysqlbinlog, "--base64-output=DECODE-ROWS", "-vv", rebuilt]
        for line in mysqlbinlog_lines(command, encoding, cleanup=rebuilt):
            if line.startswith("# at ") and starts:
                try:
                    offset = int(line[5:].strip())
                except ValueError:
                    offset = -1
                i = bisect.bisect_right(starts, offset) - 1
                if i >= 0 and marks[i][1] != current:
                    if current is not None:
                        yield "COMMIT/*!*/;\n"
                    current = marks[i][1]
                    yield "BEGIN\n"
            yield line
        if current is not None:
            yield "COMMIT/*!*/;\n"


def run_counts(args):
    matcher = TableMatcher(read_table_list(args.include), read_table_list(args.exclude))
    counts = defaultdict(Counter)
    for line in decoded_lines(args, args.tmp_dir):
        match = ROW_LINE_RE.match(line)
        if match:
            table = match.group(2).replace("`", "")
            if matcher(table) or args.all_tables:
                counts[table][match.group(1).split()[0][0]] += 1
    lines = [f"{'TABLE':55} {'INSERT':>10} {'UPDATE':>10} {'DELETE':>10}   (rows)"]
    total = Counter()
    for table in sorted(counts):
        c = counts[table]
        total.update(c)
        lines.append(f"{table:55} {c['I']:10} {c['U']:10} {c['D']:10}")
    lines.append(f"{'TOTAL':55} {total['I']:10} {total['U']:10} {total['D']:10}")
    report = "\n".join(lines)
    print(report)
    if args.output:
        with open(args.output, "w", encoding="utf-8") as handle:
            handle.write(report + "\n")
    return 0


def run_decode(args):
    matcher = TableMatcher(read_table_list(args.include), read_table_list(args.exclude))
    mysqlbinlog = need("mysqlbinlog")
    rebuilt = os.path.join(args.tmp_dir, f".{TOOL}-{os.getpid()}.bin")
    blocks = rebuild_binlog(args.input, rebuilt, matcher if (args.include or args.exclude) else None)
    out = open(args.output, "w", encoding="utf-8") if args.output else sys.stdout
    rows = Counter()
    try:
        command = [mysqlbinlog, "--base64-output=DECODE-ROWS", "-vv", rebuilt]
        proc = subprocess.Popen(command, stdout=subprocess.PIPE, env=utc_env())
        for raw in proc.stdout:
            line = raw.decode("utf-8", "replace").rstrip("\n")
            if not line.startswith("###"):
                continue
            text = line[4:] if line.startswith("### ") else line[3:]
            match = ROW_LINE_RE.match(line)
            if match:
                rows[match.group(1).split()[0]] += 1
                out.write("\n")
            if not args.types:
                text = re.sub(r"\s*/\*.*\*/\s*$", "", text)
            out.write(text + "\n")
        code = proc.wait()
    finally:
        os.unlink(rebuilt)
        if args.output:
            out.close()
    stderr(f"row blocks: {blocks}; rows: " + ", ".join(f"{k} {v}" for k, v in sorted(rows.items())))
    return 0 if code == 0 else 3


# ---------------------------------------------------------------------------------------
# locate
# ---------------------------------------------------------------------------------------
HEADER_RE = re.compile(
    r"^#(\d{6})\s+(\d{1,2}:\d{2}:\d{2})\s+server id\s+(\d+)\s+end_log_pos\s+(\d+)"
    r"(?:\s+CRC32\s+0x[0-9a-fA-F]+)?\s+(\S+)"
)
GTID_NEXT_RE = re.compile(r"SET @@SESSION\.GTID_NEXT=\s*'([^']+)'", re.IGNORECASE)


def gtid_in(gtid, wanted):
    """Is uuid:n the wanted uuid:n, or inside uuid:a-b"""
    uuid, _, number = gtid.rpartition(":")
    w_uuid, _, w_range = wanted.rpartition(":")
    if uuid.lower() != w_uuid.lower():
        return False
    low, _, high = w_range.partition("-")
    return int(low) <= int(number) <= int(high or low)


def scan_for(mysqlbinlog, path, gtid, when):
    """Give (position, time, gtid) of the wanted transaction in one binlog file, or None"""
    command = [mysqlbinlog, "--base64-output=DECODE-ROWS", path]
    proc = subprocess.Popen(command, stdout=subprocess.PIPE, env=utc_env())
    pos = None
    candidate = None
    found = None
    try:
        for raw in proc.stdout:
            line = raw.decode("utf-8", "replace")
            if line.startswith("# at "):
                pos = int(line[5:].strip())
                continue
            match = HEADER_RE.match(line)
            if match:
                if match.group(5) in ("GTID", "Anonymous_GTID", "GTID_TAGGED_LOG_EVENT"):
                    stamp = datetime.strptime(match.group(1) + " " + match.group(2), "%y%m%d %H:%M:%S")
                    candidate = (pos, stamp)
                continue
            match = GTID_NEXT_RE.search(line)
            if match and candidate:
                value = match.group(1)
                named = value.upper() not in ("AUTOMATIC", "ANONYMOUS")
                if gtid and named and gtid_in(value, gtid):
                    found = (candidate[0], candidate[1], value)
                elif when is not None and candidate[1] >= when:
                    found = (candidate[0], candidate[1], value if named else None)
                candidate = None
                if found:
                    break
    finally:
        proc.stdout.close()
        proc.kill()
        proc.wait()
    return found


def run_locate(args):
    mysqlbinlog = need("mysqlbinlog")
    files = expand_files(args.files)
    if bool(args.gtid) == bool(args.datetime):
        die("give --gtid or --datetime")
    when = None
    if args.datetime:
        try:
            when = datetime.strptime(args.datetime, "%Y-%m-%d %H:%M:%S")
        except ValueError:
            die("--datetime must be 'YYYY-MM-DD HH:MM:SS' (UTC)")
    for path in files:
        found = scan_for(mysqlbinlog, path, args.gtid, when)
        if found:
            pos, stamp, gtid = found
            print(f"file:      {os.path.basename(path)}")
            print(f"position:  {pos}")
            print(f"time:      {stamp:%Y-%m-%d %H:%M:%S} UTC")
            if gtid:
                print(f"gtid:      {gtid}")
            print(
                f"\nto start there:  {TOOL} extract --start-file {os.path.basename(path)} "
                f"--start-position {pos} FILES ... -o OUT.sql"
            )
            return 0
    print("not found in these files")
    return 1


# ---------------------------------------------------------------------------------------
# download
# ---------------------------------------------------------------------------------------
DEFAULTS_OPTIONS = ("--no-defaults", "--defaults-file", "--defaults-extra-file", "--defaults-group-suffix")


def client_command(program, mysql_args, *options):
    """program [defaults options] options [connection options]: mysql wants the defaults options first"""
    first = [a for a in mysql_args if a.startswith(DEFAULTS_OPTIONS)]
    rest = [a for a in mysql_args if not a.startswith(DEFAULTS_OPTIONS)]
    return [program, *first, *options, *rest]


def mysql_query(mysql_args, sql):
    mysql = need("mysql")
    proc = subprocess.run(
        client_command(mysql, mysql_args, "-N", "-B") + ["-e", sql],
        stdout=subprocess.PIPE,
        stderr=subprocess.PIPE,
        check=False,
    )
    if proc.returncode != 0:
        raise RuntimeError(proc.stderr.decode("utf-8", "replace").strip())
    return [line.split("\t") for line in proc.stdout.decode("utf-8", "replace").splitlines()]


def run_download(args):
    mysqlbinlog = need("mysqlbinlog")
    try:
        logs = [row[0] for row in mysql_query(args.mysql_args, "SHOW BINARY LOGS")]
    except RuntimeError as err:
        die(f"SHOW BINARY LOGS failed: {err}")
    if args.from_file not in logs:
        first, last = (logs[0], logs[-1]) if logs else ("-", "-")
        die(f"{args.from_file} is not on the server (first: {first}, last: {last})")
    chosen = logs[logs.index(args.from_file) :]
    if args.to_file:
        if args.to_file not in chosen:
            die(f"{args.to_file} is not on the server after {args.from_file}")
        chosen = chosen[: chosen.index(args.to_file) + 1]
    os.makedirs(args.dir, exist_ok=True)
    print(f"downloading {len(chosen)} file(s) to {args.dir}: {chosen[0]} .. {chosen[-1]}")
    for name in chosen:
        target = os.path.join(args.dir, name)
        if os.path.exists(target) and not args.overwrite and name != logs[-1]:
            print(f"  {name}: already there, kept (use --overwrite)")
            continue
        result_file = f"--result-file={os.path.join(args.dir, '')}"
        command = client_command(mysqlbinlog, args.mysql_args, "--read-from-remote-server", "--raw", result_file)
        command.append(name)
        proc = subprocess.run(command, stderr=subprocess.PIPE, check=False)
        if proc.returncode != 0:
            die(f"{name}: {proc.stderr.decode('utf-8', 'replace').strip()}")
        print(f"  {name}: {os.path.getsize(target) / 1048576:.1f} MiB")
    if args.to_file is None or chosen[-1] == logs[-1]:
        print(f"note: {logs[-1]} is the server's current binlog; it was copied as it is now")
    return 0


# ---------------------------------------------------------------------------------------
# apply
# ---------------------------------------------------------------------------------------
def apply_unit(statement):
    """What apply counts as one unit: a BINLOG row block or a plain INSERT/UPDATE/DELETE statement.

    Give its tables, "fde" for a format description block, or None for anything else.
    """
    if statement.kind == "block":
        statement.info = block_info(statement.lines)
        return "fde" if statement.info.fde else statement.info.tables
    if statement.kind == "other":
        dml = statement_dml("\n".join(statement.lines), None)
        if dml:
            return [dml[1]]
    return None


class FileIndex:
    """Line ranges and tables of the row blocks of a SQL file, compact enough for large files"""

    def __init__(self, path):
        self.path = path
        self.starts = array("L")
        self.ends = array("L")
        self.table_ids = array("L")
        self.tables = []  # tuples of tables
        self.table_index = {}
        self.server_ids = set()
        self.server_version = None
        self.per_key = Counter()
        self.columns = {}  # db.table -> column types from the table map events
        self.binlog_blocks = 0
        self.header_sql_log_bin_off = False
        with open(path, encoding="latin-1", newline="") as handle:
            for statement in read_statements(handle):
                if statement.kind == "header":
                    self.header_sql_log_bin_off = any("SQL_LOG_BIN=0" in line for line in statement.lines)
                tables = apply_unit(statement)
                if tables is None:
                    continue
                if tables == "fde":
                    self.server_ids.add(statement.info.server_id)
                    self.server_version = self.server_version or statement.info.server_version
                    continue
                if statement.kind == "block":
                    self.binlog_blocks += 1
                    for table, types in statement.info.columns.items():
                        self.columns.setdefault(table, types)
                key = tuple(tables) or ("unknown.unknown",)
                if key not in self.table_index:
                    self.table_index[key] = len(self.tables)
                    self.tables.append(key)
                self.starts.append(statement.start)
                self.ends.append(statement.end)
                self.table_ids.append(self.table_index[key])
                self.per_key["+".join(key)] += 1

    def __len__(self):
        return len(self.starts)

    def block_at(self, line):
        index = bisect.bisect_right(self.starts, line) - 1
        if index >= 0 and line <= self.ends[index]:
            return index
        return None

    def key(self, index):
        return "+".join(self.tables[self.table_ids[index]])


def schema_problems(mysql_args, columns):
    """Compare the column count and types of the binlog's table map events with the target's tables"""
    hexs = lambda v: "X'" + v.encode("utf-8").hex() + "'"  # noqa: E731
    pairs = [t.split(".", 1) for t in sorted(columns)]
    where = " OR ".join(f"(TABLE_SCHEMA = {hexs(d)} AND TABLE_NAME = {hexs(n)})" for d, n in pairs)
    rows = mysql_query(
        mysql_args,
        "SELECT TABLE_SCHEMA, TABLE_NAME, ORDINAL_POSITION, COLUMN_NAME, DATA_TYPE FROM information_schema.COLUMNS "
        f"WHERE {where} ORDER BY TABLE_SCHEMA, TABLE_NAME, ORDINAL_POSITION",
    )
    target = defaultdict(list)
    for db, name, _, column, data_type in rows:
        target[f"{db}.{name}".lower()].append((column, data_type.lower()))
    problems = []
    for table in sorted(columns):
        types = columns[table]
        have = target.get(table.lower())
        if not have:
            problems.append(f"{table}: not on the target")
            continue
        if len(have) != len(types):
            problems.append(f"{table}: the binlog has {len(types)} columns, the target {len(have)}")
            continue
        for n, (code, (column, data_type)) in enumerate(zip(types, have), 1):  # noqa: B905
            allowed = TYPE_MATCHES.get(code)
            if allowed is not None and data_type not in allowed:
                problems.append(
                    f"{table}: column {n} ({column}) is {data_type.upper()} on the target, "
                    f"{TYPE_NAMES_BINLOG.get(code, code)} in the binlog"
                )
    return problems


def preflight(mysql_args, index, idempotent, schema_check="stop"):
    """Read-only checks of the target. Give (ok, report lines)"""
    lines = []
    ok = True
    try:
        row = mysql_query(
            mysql_args,
            "SELECT @@hostname, @@port, @@server_id, @@server_uuid, @@version, @@read_only, @@super_read_only, "
            "@@log_bin, CURRENT_USER()",
        )[0]
        grants = " ".join(r[0] for r in mysql_query(mysql_args, "SHOW GRANTS")).upper()
    except (RuntimeError, IndexError) as err:
        return False, [f"cannot connect to the target: {err}"]
    host, port, server_id, uuid, version, ro, sro, log_bin, user = row
    lines.append(f"target: {host}:{port}  version {version}  server_id {server_id}  server_uuid {uuid}")
    lines.append(f"user: {user}  read_only={ro} super_read_only={sro} log_bin={log_bin}")
    if ro == "1" or sro == "1":
        ok = False
        lines.append("STOP: the target is read-only")
    if server_id and server_id.isdigit() and int(server_id) in index.server_ids:
        ok = False
        lines.append(
            f"STOP: the target's server_id {server_id} is the server_id that wrote these binlogs: "
            "this looks like the source server"
        )
    if index.binlog_blocks and not any(
        p in grants for p in ("ALL PRIVILEGES", "SUPER", "REPLICATION_APPLIER", "BINLOG_ADMIN")
    ):
        lines.append(
            "WARNING: the user has no REPLICATION_APPLIER (or SUPER, BINLOG_ADMIN): BINLOG statements fail with "
            "error 1227. Grant it: GRANT REPLICATION_APPLIER ON *.* TO `user`@`host`;"
        )
    if idempotent and not any(
        p in grants for p in ("ALL PRIVILEGES", "SUPER", "SESSION_VARIABLES_ADMIN", "SYSTEM_VARIABLES_ADMIN")
    ):
        lines.append("WARNING: --idempotent sets rbr_exec_mode: the user may need SESSION_VARIABLES_ADMIN")
    if index.columns and schema_check != "off":
        problems = schema_problems(mysql_args, index.columns)
        for problem in problems:
            lines.append(("STOP: " if schema_check == "stop" else "WARNING: ") + problem)
        if problems and schema_check == "stop":
            ok = False
            lines.append(
                "      the target's tables must have the binlog's columns, in the same order (or --schema-check warn)"
            )
        elif not problems:
            lines.append(f"schema: the {len(index.columns)} tables have the binlog's column count and types")
    if index.header_sql_log_bin_off:
        lines.append("note: the file turns the target's binary logging off (SQL_LOG_BIN=0): its replicas get nothing")
    elif log_bin == "1":
        lines.append("note: the changes go to the target's binary log too (its replicas get them)")
    return ok, lines


def write_failed(path, index, failed, outdir):
    """Write OUTDIR/<db.table>.failed.sql with the failed blocks, each in its own transaction"""
    writers = OrderedDict()
    header, trailer = [], []
    fde = None
    state = OrderedDict()
    block_no = -1
    with open(path, encoding="latin-1", newline="") as handle:
        for statement in read_statements(handle):
            kind = statement.kind
            if kind == "header":
                header = statement.lines
            elif kind == "trailer":
                trailer = statement.lines
            elif kind == "persistent":
                state[statement.key] = statement
            elif kind in ("block", "other"):
                tables = apply_unit(statement)
                if tables is None:
                    continue
                if tables == "fde":
                    fde = statement
                    continue
                block_no += 1
                if block_no not in failed:
                    continue
                key = index.key(block_no)
                if key not in writers:
                    keep_off = "off" if any("SQL_LOG_BIN=0" in line for line in header) else "on"
                    writers[key] = SqlWriter(os.path.join(outdir, safe_name(key) + ".failed.sql"), header, keep_off)
                writer = writers[key]
                writer.sync(fde, state)
                code, line_no, message = failed[block_no]
                writer.write(f"# ERROR {code} at line {line_no} of {os.path.basename(path)}: {message}\n")
                writer.write("BEGIN\n/*!*/;\n" + statement.text() + "COMMIT/*!*/;\n")
                writer.blocks += 1
    for writer in writers.values():
        writer.close(trailer)
    return {key: (w.path, w.blocks) for key, w in writers.items()}


DONE_MARK = "pt-binlog-backfill-done"
DONE_RE = re.compile(r"^" + DONE_MARK + r" (\d+)\s*$")
CONNECTION_ERRORS = {"2002", "2003", "2006", "2013", "2055"}
STATE_FILE = "apply_state.json"


class Throttle:
    """Slow down or pause between transactions: --sleep, --max-lag on replicas, --max-threads-running"""

    def __init__(self, args):
        self.sleep = args.sleep
        self.every = max(args.sleep_every, 1)
        self.max_lag = args.max_lag
        self.max_running = args.max_threads_running
        self.interval = max(args.check_interval, 0.1)
        self.target = args.mysql_args
        self.replicas = [(spec, replica_args(args.mysql_args, spec)) for spec in args.replica or []]
        self.commits = 0
        self.last_check = 0.0
        self.paused_total = 0.0

    def active(self):
        return bool(self.sleep or self.max_lag is not None or self.max_running)

    def describe(self):
        parts = []
        if self.sleep:
            parts.append(f"sleep {self.sleep}s every {self.every} transaction(s)")
        if self.max_lag is not None:
            names = ", ".join(spec for spec, _ in self.replicas)
            parts.append(f"pause while a replica lags more than {self.max_lag}s ({names})")
        if self.max_running:
            parts.append(f"pause while the target has more than {self.max_running} Threads_running")
        return "; ".join(parts)

    def reasons(self):
        """Why to wait now (empty: go on). Raise RuntimeError when a server cannot be read"""
        found = []
        if self.max_running:
            running = int(mysql_query(self.target, "SHOW GLOBAL STATUS LIKE 'Threads_running'")[0][1])
            if running > self.max_running:
                found.append(f"Threads_running {running} > {self.max_running}")
        if self.max_lag is not None:
            for spec, mysql_args in self.replicas:
                lag = replica_lag(mysql_args)
                if lag is None:
                    found.append(f"{spec}: replication is not running")
                elif lag > self.max_lag:
                    found.append(f"{spec}: {lag}s behind")
        return found

    def at_commit(self):
        self.commits += 1
        if self.sleep and self.commits % self.every == 0:
            time.sleep(self.sleep)
        if (self.max_lag is None and not self.max_running) or time.time() - self.last_check < self.interval:
            return
        started = time.time()
        said = 0.0
        while True:
            try:
                why = self.reasons()
            except (RuntimeError, IndexError, ValueError) as err:
                why = [f"cannot check: {err}"]
            if not why:
                break
            if time.time() - said >= 30:
                stderr(f"  paused: {'; '.join(why)}")
                said = time.time()
            time.sleep(self.interval)
        waited = time.time() - started
        if waited >= self.interval:
            stderr(f"  resumed after {waited:.0f}s")
        self.paused_total += waited
        self.last_check = time.time()


HOST_OPTIONS = ("-h", "--host", "-P", "--port", "-S", "--socket")


def replica_args(mysql_args, spec):
    """The target's connection options, with the host and port of SPEC (host[:port])"""
    rest = []
    skip = False
    for arg in mysql_args:
        if skip:
            skip = False
            continue
        if arg in HOST_OPTIONS:
            skip = True
            continue
        if arg.startswith(("--host=", "--port=", "--socket=")) or (arg[:2] in ("-h", "-P", "-S") and len(arg) > 2):
            continue
        rest.append(arg)
    host, _, port = spec.partition(":")
    return rest + ["-h", host] + (["-P", port] if port else [])


def replica_lag(mysql_args):
    """Seconds behind the source (the largest of all channels), or None when replication is not running"""
    mysql = need("mysql")
    queries = (("SHOW REPLICA STATUS", "Seconds_Behind_Source"), ("SHOW SLAVE STATUS", "Seconds_Behind_Master"))
    for sql, column in queries:
        proc = subprocess.run(client_command(mysql, mysql_args, "-B") + ["-e", sql], stdout=subprocess.PIPE,
                              stderr=subprocess.PIPE, check=False)
        if proc.returncode != 0:
            continue
        lines = proc.stdout.decode("utf-8", "replace").splitlines()
        if not lines:
            raise RuntimeError("not a replica (no replication status)")
        names = lines[0].split("\t")
        if column not in names:
            continue
        values = [line.split("\t")[names.index(column)] for line in lines[1:]]
        if not values:
            raise RuntimeError("not a replica (no replication status)")
        if any(v in ("NULL", "") for v in values):
            return None
        return max(int(v) for v in values)
    raise RuntimeError("cannot read the replication status")


def feed(proc, path, label, offset=0, throttle=None):
    """Send the file to mysql line by line, with a progress marker after every COMMIT.

    The marker prints the line number of that COMMIT in the original file (offset maps a resume
    file back to it), so the mysql output tells how far the file got. Give the input line
    numbers of the markers, to map mysql's error line numbers back to the file.
    """
    size = max(os.path.getsize(path), 1)
    sent = 0
    last = time.time()
    markers = array("L")
    line_no = 0
    input_no = 0
    with open(path, "rb") as handle:
        for line in handle:
            line_no += 1
            input_no += 1
            chunk = line
            commit = line.rstrip(b"\r\n") == b"COMMIT/*!*/;"
            if commit:
                input_no += 1
                markers.append(input_no)
                if not line.endswith(b"\n"):
                    chunk += b"\n"
                chunk += f"SELECT '{DONE_MARK} {line_no + offset}' AS progress/*!*/;\n".encode()
            try:
                proc.stdin.write(chunk)
                if throttle is not None and commit:
                    proc.stdin.flush()
                    throttle.at_commit()
            except BrokenPipeError:
                break
            sent += len(line)
            if time.time() - last >= 30:
                stderr(f"  {label}: {100 * sent / size:5.1f}% sent")
                last = time.time()
    try:
        proc.stdin.close()
    except BrokenPipeError:
        pass
    return markers


def apply_command(mysql, args):
    # no reconnect: a new session would lose the format description and the session settings
    options = ["--unbuffered", "--skip-reconnect"]
    if not args.stop_on_error:
        options.append("--force")
    if args.idempotent:
        options.append("--init-command=SET SESSION rbr_exec_mode=IDEMPOTENT")
    return client_command(mysql, args.mysql_args, *options)


def file_id(path):
    st = os.stat(path)
    return {"size": st.st_size, "mtime_ns": st.st_mtime_ns}


def load_state(outroot):
    path = os.path.join(outroot, STATE_FILE)
    if not os.path.exists(path):
        return {}
    with open(path, encoding="utf-8") as handle:
        return json.load(handle)


def save_state(outroot, state):
    os.makedirs(outroot, exist_ok=True)
    path = os.path.join(outroot, STATE_FILE)
    with open(path + ".tmp", "w", encoding="utf-8") as handle:
        json.dump(state, handle, indent=1, sort_keys=True)
    os.replace(path + ".tmp", path)


def write_resume_file(path, done_line, out_path):
    """A file that continues PATH after line DONE_LINE (a COMMIT): its header, format description
    and session settings, then the rest of PATH as it is. Give the number of lines before the rest."""
    header = []
    fde = None
    state = OrderedDict()
    with open(path, encoding="latin-1", newline="") as handle:
        for statement in read_statements(handle):
            if statement.kind == "header":
                header = statement.lines
                continue
            if statement.start > done_line or statement.kind == "trailer":
                break
            if statement.kind == "persistent":
                state[statement.key] = statement
            elif statement.kind == "block" and block_info(statement.lines).fde:
                fde = statement
    prefix = "\n".join(header) + "\n"
    if fde is not None:
        prefix += fde.text()
    for statement in state.values():
        prefix += statement.text(with_comments=False)
    os.makedirs(os.path.dirname(os.path.abspath(out_path)), exist_ok=True)
    with open(path, "rb") as src, open(out_path, "wb") as out:
        out.write(prefix.encode("latin-1"))
        for no, line in enumerate(src, 1):
            if no > done_line:
                out.write(line)
    return prefix.count("\n")


def apply_one(path, outdir, args, mysql, entry=None, throttle=None):
    """Apply one file, or with ENTRY (its saved state) the rest of it. Give (report, ok, stats, new entry)"""
    stamp = lambda: datetime.now(timezone.utc).strftime("%Y-%m-%d %H:%M:%S UTC")  # noqa: E731
    name = os.path.basename(path)
    resume_from = entry["done_line"] if entry else 0
    run_no = entry.get("runs", 1) + 1 if entry else 1
    if resume_from:
        outdir = os.path.join(outdir, f"resume-{run_no}")
        fed = os.path.join(outdir, f"{name}.from-line-{resume_from + 1}")
        prefix_lines = write_resume_file(path, resume_from, fed)
        offset = resume_from - prefix_lines
    else:
        fed, offset = path, 0
    index = FileIndex(fed)
    if index.binlog_blocks == len(index):
        unit = "row blocks"
    elif index.binlog_blocks == 0:
        unit = "statements"
    else:
        unit = "row blocks and statements"
    title = f"== {name}: {len(index)} {unit}"
    if resume_from:
        title = title.replace(f" {unit}", f" {unit} left after line {resume_from}")
        title += f" (resume run {run_no}; the earlier lines were applied)"
    report = [title]
    for key, count in sorted(index.per_key.items()):
        report.append(f"   {count:8}  {key}")
    ok, checks = preflight(args.mysql_args, index, args.idempotent, args.schema_check)
    report += ["   " + line for line in checks]
    if not args.execute:
        command = apply_command(mysql, args)
        what = f"the rest of {path}, from line {resume_from + 1}" if resume_from else path
        report.append("   DRY RUN: nothing was run. Would run: " + " ".join(command) + f" < {what}")
        if resume_from:
            os.unlink(fed)
        return report, ok, {}, None
    if not ok:
        report.append("   not applied: fix the STOP items above")
        return report, False, {}, None

    print("\n".join(report), flush=True)  # what is about to run, before it runs
    report = []
    os.makedirs(outdir, exist_ok=True)
    err_path = os.path.join(outdir, "mysql_errors.log")
    out_path = os.path.join(outdir, "mysql_output.log")
    command = apply_command(mysql, args)
    started = stamp()
    stderr(f"  {name}: START {started}")
    t0 = time.time()
    interrupted = False
    with open(err_path, "wb") as err, open(out_path, "wb") as out:
        # its own session: Ctrl-C stops the feeding here, and mysql finishes what it has read
        proc = subprocess.Popen(command, stdin=subprocess.PIPE, stdout=out, stderr=err, start_new_session=True)
        try:
            markers = feed(proc, fed, name, offset, throttle if throttle and throttle.active() else None)
        except KeyboardInterrupt:
            interrupted = True
            markers = None
            try:
                proc.stdin.close()
            except BrokenPipeError:
                pass
            stderr(f"  {name}: interrupted: waiting for mysql to finish what it has read (Ctrl-C again to kill it)")
        try:
            code = proc.wait()
        except KeyboardInterrupt:
            interrupted = True
            proc.kill()
            code = proc.wait()
    if markers is None:  # interrupted while feeding: the markers of the whole file map the part that was sent
        markers = commit_input_lines(fed)
    ended = stamp()

    done_line = resume_from
    with open(out_path, encoding="utf-8", errors="replace") as handle:
        for line in handle:
            match = DONE_RE.match(line)
            if match:
                done_line = int(match.group(1))
    done_fed = done_line - offset  # the same line in the fed file

    failed = {}
    outside = []
    codes = Counter()
    lost = None
    with open(err_path, encoding="utf-8", errors="replace") as handle:
        for line in handle:
            match = MYSQL_ERROR_RE.match(line.rstrip("\n"))
            if not match:
                if line.strip() and not line.startswith("mysql: [Warning]"):
                    outside.append(line.rstrip("\n"))
                continue
            code_s, _, line_s, message = match.groups()
            if code_s in CONNECTION_ERRORS:
                lost = line.rstrip("\n")
                break  # the statements after it did not run
            input_line = int(line_s)
            fed_line = input_line - bisect.bisect_left(markers, input_line)
            block = index.block_at(fed_line)
            if block is None:
                outside.append(line.rstrip("\n"))
                continue
            if index.ends[block] > done_fed:
                continue  # its transaction did not commit: it runs again on resume
            if block not in failed:
                failed[block] = (code_s, line_s, message)
                codes[(index.key(block), code_s)] += 1
    completed = not interrupted and lost is None and not (args.stop_on_error and code != 0)
    files = write_failed(fed, index, failed, outdir) if failed else {}
    per_failed = Counter(index.key(b) for b in failed)
    per_not_run = Counter()
    if not completed:
        per_not_run = Counter(index.key(i) for i in range(len(index)) if index.ends[i] > done_fed)
    report.append(f"   START {started}  END {ended}  ({time.time() - t0:.0f}s)  mysql exit code {code}")
    report.append(f"   {'TABLE':55} {'BLOCKS':>8} {'FAILED':>8} {'NOT RUN':>8} {'OK':>8}  ERRORS")
    for key, count in sorted(index.per_key.items()):
        errs = ", ".join(f"{c} x{n}" for (k, c), n in sorted(codes.items()) if k == key)
        done = count - per_failed[key] - per_not_run[key]
        report.append(f"   {key:55} {count:8} {per_failed[key]:8} {per_not_run[key]:8} {done:8}  {errs}")
    total_failed = len(failed)
    not_run = sum(per_not_run.values())
    report.append(
        f"   {'TOTAL':55} {len(index):8} {total_failed:8} {not_run:8} {len(index) - total_failed - not_run:8}"
    )
    for key, (file_path, blocks) in files.items():
        report.append(f"   failed blocks of {key}: {file_path} ({blocks})")
    if outside:
        report.append("   ERRORS OUTSIDE ROW BLOCKS (check these first):")
        report += ["     " + line for line in outside[:50]]
    new_entry = dict(file_id(path), path=os.path.abspath(path), runs=run_no, updated=ended)
    if completed:
        new_entry.update(status="done", done_line=0)
    else:
        new_entry.update(status="partial", done_line=done_line)
        why = "interrupted" if interrupted else "connection lost: " + lost if lost else "stopped at the first error"
        report.append(f"   NOT FINISHED ({why})")
        report.append(f"   committed up to line {done_line} of {path}; {not_run} row blocks after it did not run")
        report.append(f"   to continue: {TOOL} apply {path} --execute --resume --log-dir {args.log_dir} -- ...")
        if args.stop_on_error and code != 0 and not interrupted and lost is None:
            report.append("   the transaction with the error was rolled back: fix the cause, then resume")
    report.append(f"   mysql output: {err_path}")
    stats = {"blocks": len(index), "failed": total_failed, "outside": len(outside), "unfinished": int(not completed),
             "binlog_blocks": index.binlog_blocks}
    return report, True, stats, new_entry


def commit_input_lines(path):
    """The input line numbers of the markers feed() puts after the COMMITs of PATH"""
    markers = array("L")
    input_no = 0
    with open(path, "rb") as handle:
        for line in handle:
            input_no += 1
            if line.rstrip(b"\r\n") == b"COMMIT/*!*/;":
                input_no += 1
                markers.append(input_no)
    return markers


def run_apply(args):
    mysql = need("mysql")
    if args.resume and args.restart:
        die("give --resume or --restart, not both")
    files = []
    for value in args.files:
        if os.path.isdir(value):
            # files starting with _ are the filter's side files (skipped statements, mixed blocks)
            found = glob.glob(os.path.join(value, "*.sql"))
            files += sorted(f for f in found if not os.path.basename(f).startswith("_"))
        else:
            files += sorted(glob.glob(value)) or [value]
    files = [f for f in files if not f.endswith(".failed.sql") or args.include_failed or f in args.files]
    if not files:
        die("no SQL file to apply")
    for path in files:
        if not os.path.isfile(path):
            die(f"not a file: {path}")
    outroot = args.log_dir
    state = load_state(outroot)
    lines = [f"{TOOL} apply  {'EXECUTE' if args.execute else 'DRY RUN'}  {len(files)} file(s)"]
    print(lines[0], flush=True)

    # what the log directory says was applied before
    plan = []
    blocked = []
    for path in files:
        entry = state.get(os.path.abspath(path))
        stem = os.path.basename(path)
        stem = stem[:-4] if stem.endswith(".sql") else stem
        if entry is None or args.restart:
            plan.append((path, stem, None))
            continue
        changed = {k: entry.get(k) for k in ("size", "mtime_ns")} != file_id(path)
        what = "applied" if entry["status"] == "done" else f"partly applied, up to line {entry['done_line']}"
        note = f"{path}: {what} on {entry.get('updated', '?')} (in {os.path.join(outroot, STATE_FILE)})"
        if not args.resume:
            blocked.append(note)
            plan.append((path, stem, "blocked"))
        elif changed:
            blocked.append(note + ": the file has changed since then")
            plan.append((path, stem, "blocked"))
        elif entry["status"] == "done":
            plan.append((path, stem, "done"))
        else:
            plan.append((path, stem, entry))
    if blocked:
        print("these files were applied before:", flush=True)
        for note in blocked:
            print("  " + note, flush=True)
        if args.execute:
            print(
                "STOP: nothing was run. Use --resume to skip what is done and continue the rest, or --restart to "
                "apply these files again from the start (their old logs are kept)."
            )
            return 2

    throttle = Throttle(args)
    if args.max_lag is not None and not throttle.replicas:
        die("--max-lag needs at least one --replica HOST[:PORT]")
    if throttle.active():
        print(f"throttle: {throttle.describe()}", flush=True)
        try:
            why = throttle.reasons()
            print("  now: " + ("; ".join(why) if why else "all within limits"), flush=True)
        except (RuntimeError, IndexError, ValueError) as err:
            print(f"STOP: the throttle checks cannot read a server: {err}")
            return 2

    totals = Counter()
    all_ok = True
    for path, stem, entry in plan:
        if entry == "done":
            report = [f"== {os.path.basename(path)}: already applied ({STATE_FILE}): skipped"]
            print("\n".join(report), flush=True)
            lines += report
            continue
        if entry == "blocked":  # dry run only
            entry = None
        outdir = os.path.join(outroot, stem)
        if args.execute and args.restart and os.path.isdir(outdir):
            os.rename(outdir, f"{outdir}.old-{datetime.now(timezone.utc):%Y%m%d-%H%M%S}")
        report, ok, stats, new_entry = apply_one(path, outdir, args, mysql, entry, throttle)
        all_ok = all_ok and ok
        totals.update(stats)
        print("\n".join(report), flush=True)
        lines += report
        if new_entry is not None:
            state[os.path.abspath(path)] = new_entry
            save_state(outroot, state)
            if new_entry["status"] != "done":
                break  # the files after it may depend on it
    if args.execute:
        lines.append(
            f"TOTAL: {totals['blocks']} blocks, {totals['failed']} failed, "
            f"{totals['outside']} errors outside row blocks, {totals['unfinished']} file(s) not finished"
        )
        shown = 1
        if totals["binlog_blocks"]:
            lines.append("A failed BINLOG block changes none of its rows: the whole statement is rolled back.")
            shown = 2
        print("\n".join(lines[-shown:]))
        os.makedirs(outroot, exist_ok=True)
        with open(os.path.join(outroot, "summary.txt"), "a", encoding="utf-8") as handle:
            handle.write("\n".join(lines) + "\n\n")
        print(f"summary: {os.path.join(outroot, 'summary.txt')}")
    if not all_ok:
        return 2
    if args.execute and totals["unfinished"]:
        return 3
    if args.execute and (totals["failed"] or totals["outside"]):
        return 1
    return 0


# ---------------------------------------------------------------------------------------
# verify: does the target hold the rows the binlogs describe? (read-only)
# ---------------------------------------------------------------------------------------
VALUE_RE = re.compile(r"^###\s+@(\d+)=(.*)$")
UNSIGNED_RE = re.compile(r"^(-?[0-9.eE+-]+) \((\d+)\)")
NUMBER_RE = re.compile(r"^-?\d+(\.\d+)?([eE][+-]?\d+)?$")
STRING_ESCAPES = {"n": b"\n", "t": b"\t", "r": b"\r", "0": b"\0", "b": b"\b", "Z": b"\x1a"}
INT_TYPES = {"tinyint", "smallint", "mediumint", "int", "integer", "bigint"}
TEXT_TYPES = {"char", "varchar", "tinytext", "text", "mediumtext", "longtext"}
BINARY_TYPES = {"binary", "varbinary", "tinyblob", "blob", "mediumblob", "longblob"}


def parse_value(text):
    """A value as mysqlbinlog -vv prints it (text is latin-1, one character per byte).

    Give None for NULL, ("s", bytes) for a quoted string, ("b", "0101") for b'...', or
    ("n", token, unsigned value or None) for a number.
    """
    if text.startswith("NULL"):
        return None
    if text.startswith("'"):
        out = bytearray()
        i = 1
        while i < len(text):
            ch = text[i]
            if ch == "\\" and i + 1 < len(text):
                nxt = text[i + 1]
                if nxt == "x" and re.match(r"[0-9a-fA-F]{2}", text[i + 2 : i + 4]):
                    out.append(int(text[i + 2 : i + 4], 16))
                    i += 4
                    continue
                out += STRING_ESCAPES.get(nxt, nxt.encode("latin-1"))
                i += 2
                continue
            if ch == "'":
                return ("s", bytes(out))
            out.append(ord(ch))
            i += 1
        raise ValueError("unterminated string")
    if text.startswith("b'"):
        return ("b", text[2 : text.index("'", 2)])
    match = UNSIGNED_RE.match(text)
    if match:
        return ("n", match.group(1), match.group(2))
    return ("n", text.split()[0], None)


def decoded_row_events(lines, transactions=False):
    """(kind I/U/D, db.table, before {ordinal: value}, after {ordinal: value}) from mysqlbinlog -vv output.

    With TRANSACTIONS, also ("B", None, None, None) and ("C", None, None, None) where transactions
    begin and commit.
    """
    event = None
    section = None
    for line in lines:
        line = line.rstrip("\n")
        match = ROW_LINE_RE.match(line) if line.startswith("### ") else None
        if match or not line.startswith("###"):
            if event is not None:
                yield event
                event = None
            if transactions and not match:
                text = line.strip()
                if text == "BEGIN":
                    yield ("B", None, None, None)
                elif text.startswith("COMMIT/*!*/;") or text == "COMMIT":
                    yield ("C", None, None, None)
            if match:
                kind = match.group(1).split()[0][0]
                event = (kind, match.group(2).replace("`", ""), {}, {})
                section = event[3] if kind == "I" else event[2]
            continue
        if event is None:
            continue
        body = line[3:].strip()
        if body == "WHERE":
            section = event[2]
        elif body == "SET":
            section = event[3]
        else:
            value = VALUE_RE.match(line)
            if value:
                section[int(value.group(1))] = parse_value(value.group(2))
    if event is not None:
        yield event


def quote_name(name):
    return "`" + name.replace("`", "``") + "`"


class TableSchema:
    """Columns and key of a target table, from information_schema"""

    def __init__(self, table, columns, key):
        self.table = table
        self.columns = columns  # ordinal -> (name, data_type, unsigned, charset, octet_length)
        self.key = key  # ordinals of the primary key (or a unique NOT NULL key)
        self.sql = ".".join(quote_name(p) for p in table.split(".", 1))


def enum_members(hex_column_type):
    """The members of enum('a','b') or set(...), from COLUMN_TYPE in hex (it can hold any byte)"""
    if not hex_column_type:
        return ()
    text = bytes.fromhex(hex_column_type).decode("utf-8", "replace")
    return tuple(m.replace("''", "'") for m in re.findall(r"'((?:[^']|'')*)'", text))


def readable_text(raw, charset):
    """A quoted literal when the bytes are plain text that needs no escapes; None otherwise.

    No backslash and no control characters, so the literal means the same with or without
    NO_BACKSLASH_ESCAPES and stays on one line.
    """
    if b"\\" in raw or any(b < 0x20 or b == 0x7F for b in raw):
        return None
    if raw.isascii():
        text = raw.decode("ascii")
    elif charset.startswith("utf8"):
        try:
            text = raw.decode("utf-8")
        except UnicodeDecodeError:
            return None
    else:
        return None
    return "'" + text.replace("'", "''") + "'"


def target_schema(mysql_args, table):
    db, name = table.split(".", 1)
    lit = lambda v: "X'" + v.encode("utf-8").hex() + "'"  # noqa: E731
    rows = mysql_query(
        mysql_args,
        "SELECT ORDINAL_POSITION, COLUMN_NAME, DATA_TYPE, COLUMN_TYPE LIKE '%unsigned%', "
        "IFNULL(CHARACTER_SET_NAME, 'binary'), IFNULL(CHARACTER_OCTET_LENGTH, 0), IS_NULLABLE, "
        "IF(DATA_TYPE IN ('enum', 'set'), HEX(COLUMN_TYPE), '') "
        f"FROM information_schema.COLUMNS WHERE TABLE_SCHEMA = {lit(db)} AND TABLE_NAME = {lit(name)} "
        "ORDER BY ORDINAL_POSITION",
    )
    if not rows:
        return None
    columns = {
        int(r[0]): (r[1], r[2].lower(), r[3] == "1", r[4], int(r[5] or 0), enum_members(r[7])) for r in rows
    }
    nullable = {r[1]: r[6] == "YES" for r in rows}
    by_name = {v[0]: k for k, v in columns.items()}
    keys = mysql_query(
        mysql_args,
        "SELECT INDEX_NAME, COLUMN_NAME FROM information_schema.STATISTICS "
        f"WHERE TABLE_SCHEMA = {lit(db)} AND TABLE_NAME = {lit(name)} AND NON_UNIQUE = 0 "
        "ORDER BY INDEX_NAME = 'PRIMARY' DESC, INDEX_NAME, SEQ_IN_INDEX",
    )
    indexes = OrderedDict()
    for index_name, column in keys:
        indexes.setdefault(index_name, []).append(column)
    key = None
    for index_name, cols in indexes.items():
        if index_name == "PRIMARY" or all(not nullable.get(c, True) for c in cols):
            if all(c in by_name for c in cols):
                key = [by_name[c] for c in cols]
                break
    return TableSchema(table, columns, key)


def number(value, unsigned):
    token = value[2] if unsigned and value[2] is not None else value[1]
    if not NUMBER_RE.match(token):
        raise ValueError(f"not a number: {token}")
    return token


def sql_text(value):
    return "'" + value[1].decode("latin-1").replace("\\", "\\\\").replace("'", "''") + "'"


def match_condition(column, value):
    """A SQL condition: true when the column holds the value as the binlog printed it. None: cannot compare"""
    name, data_type, unsigned, charset, octets = column[:5]
    col = quote_name(name)
    if value is None:
        return f"{col} IS NULL"
    kind = value[0]
    if data_type in INT_TYPES or data_type in ("decimal", "year"):
        return f"{col} <=> {number(value, unsigned and data_type in INT_TYPES)}" if kind == "n" else None
    if data_type in ("float", "double"):
        if kind != "n":
            return None
        token = number(value, False)
        tol = "1e-5" if data_type == "float" else "1e-12"
        return f"({col} IS NOT NULL AND ABS({col} - {token}) <= {tol} * GREATEST(1, ABS({token})))"
    if data_type == "timestamp":
        return f"{col} <=> FROM_UNIXTIME({number(value, False)})" if kind == "n" else None
    if data_type == "date" and kind == "s":
        return f"{col} <=> {sql_text(('s', value[1].replace(b':', b'-')))}"
    if data_type in ("datetime", "time") and kind == "s":
        return f"{col} <=> {sql_text(value)}"
    if data_type == "enum" and kind == "n":
        return f"{col} + 0 <=> {number(value, False)}"
    if data_type == "set" and kind == "b":
        return f"{col} + 0 <=> b'{value[1]}' + 0"
    if data_type == "bit" and kind == "b":
        return f"{col} <=> b'{value[1]}'"
    if data_type == "json" and kind == "s":
        return f"{col} <=> CAST(CONVERT(X'{value[1].hex()}' USING utf8mb4) AS JSON)"
    if kind == "s":
        if data_type == "binary":  # stored padded with 0x00, logged without the padding
            return f"TRIM(TRAILING 0x00 FROM CAST({col} AS BINARY)) <=> TRIM(TRAILING 0x00 FROM X'{value[1].hex()}')"
        return f"CAST({col} AS BINARY) <=> X'{value[1].hex()}'"
    return None


def key_condition(column, value):
    """Like match_condition, written so that the index on the column can be used"""
    name, data_type, unsigned, charset, octets = column[:5]
    if value is not None and value[0] == "s" and (data_type in TEXT_TYPES or data_type in BINARY_TYPES):
        raw = value[1]
        if data_type == "binary" and octets:
            raw = raw.ljust(octets, b"\0")
        introducer = "_binary" if charset == "binary" else "_" + charset
        return f"{quote_name(name)} = {introducer} X'{raw.hex()}'"
    condition = match_condition(column, value)
    if value is not None and condition is not None:
        condition = condition.replace(" <=> ", " = ", 1)  # key columns are NOT NULL
    return condition


def show_value(value):
    if value is None:
        return "NULL"
    if value[0] == "s":
        return "'" + value[1].decode("utf-8", "replace") + "'"
    if value[0] == "b":
        return f"b'{value[1]}'"
    return value[2] or value[1]


def mysql_rows_stdin(mysql_args, sql):
    """Run SQL from stdin (it can be large); give the rows"""
    mysql = need("mysql")
    proc = subprocess.run(
        client_command(mysql, mysql_args, "-N", "-B"),
        input=sql.encode("utf-8", "surrogateescape"),
        stdout=subprocess.PIPE,
        stderr=subprocess.PIPE,
        check=False,
    )
    if proc.returncode != 0:
        raise RuntimeError(proc.stderr.decode("utf-8", "replace").strip())
    return [line.split("\t") for line in proc.stdout.decode("utf-8", "replace").splitlines()]


def expected_rows(args, initial=False):
    """The final state of every row the range touched: {table: {key: None (deleted) or {ordinal: value}}}.

    With INITIAL, the state each row must have on the target before the changes are replayed,
    from its first change: {table: {key: (what, values)}}, what being "present" (the before image
    of an update or delete), "absent" (the new key of an update that changes the key) or "insert"
    (the row must not exist; values are the inserted ones).
    """
    matcher = TableMatcher(read_table_list(args.include), read_table_list(args.exclude))
    schemas = {}
    expected = defaultdict(OrderedDict)
    notes = OrderedDict()
    events = 0
    for kind, table, before, after in decoded_row_events(decoded_lines(args, args.tmp_dir, "latin-1")):
        if not matcher(table) or table in notes:
            continue
        if table not in schemas:
            try:
                schemas[table] = target_schema(args.mysql_args, table)
            except RuntimeError as err:
                die(f"cannot read the target's schema: {err}")
            schema = schemas[table]
            if schema is None:
                notes[table] = "not on the target"
                continue
            if schema.key is None:
                notes[table] = "no primary key or unique NOT NULL key: not verified"
                continue
        schema = schemas[table]
        image = after if kind == "I" else before
        width = max(list(before) + list(after) or [0])
        if width > len(schema.columns):
            notes[table] = f"the binlog has {width} columns, the target {len(schema.columns)}: not verified"
            expected.pop(table, None)
            continue
        try:
            key = tuple(image[o] for o in schema.key)
        except KeyError:
            notes[table] = "the row images lack key columns: not verified"
            expected.pop(table, None)
            continue
        events += 1
        rows = expected[table]
        if initial:
            if kind == "I":
                rows.setdefault(key, ("insert", dict(after)))
            else:
                rows.setdefault(key, ("present", dict(before)))
                if kind == "U":
                    new = dict(before)
                    new.update(after)
                    new_key = tuple(new[o] for o in schema.key)
                    if new_key != key:
                        rows.setdefault(new_key, ("absent", None))
            continue
        if kind == "I":
            rows[key] = dict(after)
        elif kind == "D":
            rows[key] = None
        else:
            new = dict(rows.get(key) or {})
            new.update(before)
            new.update(after)
            new_key = tuple(new[o] for o in schema.key)
            if new_key != key:
                rows[key] = None
                rows.pop(new_key, None)  # keep the order of the last change
            rows[new_key] = new
    return expected, schemas, notes, events


def verify_batches(schema, rows, batch_rows, batch_bytes):
    """SELECTs of up to batch_rows rows: each gives (n, '=' or '=ordinals,...', 'MISSING', 'EXTRA')"""
    parts, keys = [], []
    size = 0
    for key, values in rows.items():
        n = len(parts)  # the row's number within its batch
        where = " AND ".join(key_condition(schema.columns[o], v) for o, v in zip(schema.key, key))  # noqa: B905
        if values is None:
            part = f"SELECT {n}, IF(EXISTS(SELECT 1 FROM {schema.sql} WHERE {where}), 'EXTRA', '=')"
        else:
            checks = []
            for ordinal, value in sorted(values.items()):
                cond = match_condition(schema.columns[ordinal], value)
                if cond is not None:
                    checks.append(f"IF({cond}, NULL, '{ordinal}')")
            diff = f"CONCAT_WS(',', {', '.join(checks)})" if checks else "''"
            found = f"(SELECT CONCAT('=', {diff}) FROM {schema.sql} WHERE {where} LIMIT 1)"
            part = f"SELECT {n}, IFNULL({found}, 'MISSING')"
        parts.append(part)
        keys.append(key)
        size += len(part)
        if len(parts) >= batch_rows or size >= batch_bytes:
            yield keys, " UNION ALL\n".join(parts)
            parts, keys, size = [], [], 0
    if parts:
        yield keys, " UNION ALL\n".join(parts)


def run_verify(args):
    try:
        target = mysql_query(args.mysql_args, "SELECT @@hostname, @@port, @@server_id, @@version")[0]
    except (RuntimeError, IndexError) as err:
        die(f"cannot connect to the target: {err}")
    stderr("reading the row changes (mysqlbinlog -vv)")
    expected, schemas, notes, events = expected_rows(args)
    started = time.time()
    session = "SET SESSION TRANSACTION READ ONLY; SET SESSION time_zone = '+00:00';\n"
    totals = Counter()
    per_table = OrderedDict()
    details = []
    for table in sorted(expected):
        schema, rows = schemas[table], expected[table]
        count = Counter(rows=len(rows))
        for keys, sql in verify_batches(schema, rows, args.batch_rows, 4 << 20):
            try:
                result = mysql_rows_stdin(args.mysql_args, session + sql + ";\n")
            except RuntimeError as err:
                die(f"{table}: the check query failed: {err}")
            for n, outcome in result:
                key = keys[int(n)]
                shown = ", ".join(f"{schema.columns[o][0]}={show_value(v)}" for o, v in zip(schema.key, key))  # noqa: B905
                if outcome == "=":
                    count["ok"] += 1
                elif outcome == "MISSING":
                    count["missing"] += 1
                    details.append(f"MISSING    {table}  {shown}  (the binlogs leave it in place; the target lacks it)")
                elif outcome == "EXTRA":
                    count["extra"] += 1
                    details.append(f"EXTRA      {table}  {shown}  (the binlogs delete it; the target still has it)")
                elif outcome.startswith("="):
                    count["different"] += 1
                    cols = [schema.columns[int(o)][0] for o in outcome[1:].split(",")]
                    details.append(f"DIFFERENT  {table}  {shown}  columns: {', '.join(cols)}")
        per_table[table] = count
        totals.update(count)

    host, port, server_id, version = target
    lines = [
        f"{TOOL} verify  {datetime.now(timezone.utc):%Y-%m-%d %H:%M:%S} UTC  (read-only)",
        f"target: {host}:{port}  server_id {server_id}  version {version}",
        f"row changes read: {events}; rows checked: {totals['rows']}; time {time.time() - started:.0f}s",
        "",
        f"{'TABLE':55} {'ROWS':>9} {'OK':>9} {'MISSING':>9} {'EXTRA':>9} {'DIFFERENT':>9}",
    ]
    for table, c in per_table.items():
        lines.append(
            f"{table:55} {c['rows']:9} {c['ok']:9} {c['missing']:9} {c['extra']:9} {c['different']:9}"
        )
    lines.append(
        f"{'TOTAL':55} {totals['rows']:9} {totals['ok']:9} {totals['missing']:9} {totals['extra']:9} "
        f"{totals['different']:9}"
    )
    for table, note in notes.items():
        lines.append(f"{table:55} {note}")
    bad = totals["missing"] + totals["extra"] + totals["different"]
    lines.append("")
    if bad:
        lines.append(f"{bad} rows differ from the final state in the binlogs:")
        lines += ["  " + d for d in details[: args.show]]
        if len(details) > args.show:
            lines.append(f"  ... {len(details) - args.show} more")
        lines.append(
            "Rows changed on the target after the replay (by the application) differ too: check those before "
            "fixing anything."
        )
    elif totals["rows"]:
        lines.append("every row the binlogs touched matches its final state in the binlogs")
    else:
        lines.append("no row to check: no row change of the chosen tables in the range")
    if notes:
        lines.append(f"WARNING: {len(notes)} tables were not verified (see above)")
    text = "\n".join(lines)
    print(text)
    if args.output:
        with open(args.output, "w", encoding="utf-8") as handle:
            handle.write(text + "\n")
            if len(details) > args.show:
                handle.write("\nall differences:\n" + "\n".join("  " + d for d in details) + "\n")
    if bad:
        return 1
    return 3 if notes else 0


# ---------------------------------------------------------------------------------------
# conflicts: is the target in the state the changes expect? (read-only, before applying)
# ---------------------------------------------------------------------------------------
def run_conflicts(args):
    try:
        target = mysql_query(args.mysql_args, "SELECT @@hostname, @@port, @@server_id, @@version")[0]
    except (RuntimeError, IndexError) as err:
        die(f"cannot connect to the target: {err}")
    stderr("reading the row changes (mysqlbinlog -vv)")
    initial, schemas, notes, events = expected_rows(args, initial=True)
    started = time.time()
    session = "SET SESSION TRANSACTION READ ONLY; SET SESSION time_zone = '+00:00';\n"
    totals = Counter()
    per_table = OrderedDict()
    details = []
    for table in sorted(initial):
        schema, rows = schemas[table], initial[table]
        count = Counter(rows=len(rows))
        checks = OrderedDict((key, values) for key, (_, values) in rows.items())
        for keys, sql in verify_batches(schema, checks, args.batch_rows, 4 << 20):
            try:
                result = mysql_rows_stdin(args.mysql_args, session + sql + ";\n")
            except RuntimeError as err:
                die(f"{table}: the check query failed: {err}")
            for n, outcome in result:
                key = keys[int(n)]
                what = rows[key][0]
                shown = ", ".join(f"{schema.columns[o][0]}={show_value(v)}" for o, v in zip(schema.key, key))  # noqa: B905
                if what == "insert":
                    if outcome == "MISSING":
                        count["ok"] += 1
                    elif outcome == "=":
                        count["same"] += 1
                        details.append(f"SAME       {table}  {shown}  (to insert; already there with the same values)")
                    else:
                        count["exists"] += 1
                        cols = [schema.columns[int(o)][0] for o in outcome[1:].split(",") if o]
                        details.append(
                            f"EXISTS     {table}  {shown}  (to insert; already there, different: {', '.join(cols)})"
                        )
                elif what == "absent":
                    if outcome == "=":
                        count["ok"] += 1
                    else:
                        count["exists"] += 1
                        details.append(f"EXISTS     {table}  {shown}  (an update moves a row to this key; it is taken)")
                elif outcome == "=":
                    count["ok"] += 1
                elif outcome == "MISSING":
                    count["missing"] += 1
                    details.append(f"MISSING    {table}  {shown}  (to update or delete; not on the target: 1032)")
                else:
                    count["changed"] += 1
                    cols = [schema.columns[int(o)][0] for o in outcome[1:].split(",") if o]
                    details.append(
                        f"CHANGED    {table}  {shown}  (changed on the target; replaying overwrites: {', '.join(cols)})"
                    )
        per_table[table] = count
        totals.update(count)

    host, port, server_id, version = target
    lines = [
        f"{TOOL} conflicts  {datetime.now(timezone.utc):%Y-%m-%d %H:%M:%S} UTC  (read-only)",
        f"target: {host}:{port}  server_id {server_id}  version {version}",
        f"row changes read: {events}; rows checked: {totals['rows']}; time {time.time() - started:.0f}s",
        "",
        f"{'TABLE':55} {'ROWS':>9} {'OK':>9} {'CHANGED':>9} {'MISSING':>9} {'EXISTS':>9} {'SAME':>9}",
    ]
    for table, c in per_table.items():
        lines.append(
            f"{table:55} {c['rows']:9} {c['ok']:9} {c['changed']:9} {c['missing']:9} {c['exists']:9} {c['same']:9}"
        )
    lines.append(
        f"{'TOTAL':55} {totals['rows']:9} {totals['ok']:9} {totals['changed']:9} {totals['missing']:9} "
        f"{totals['exists']:9} {totals['same']:9}"
    )
    for table, note in notes.items():
        lines.append(f"{table:55} {note}")
    bad = totals["changed"] + totals["missing"] + totals["exists"]
    lines += [
        "",
        "OK       the target row is as the first change expects it",
        "CHANGED  the row to update or delete differs from its state before the change: it was changed on the",
        "         target, and replaying overwrites or deletes that change",
        "MISSING  the row to update or delete is not on the target: the change fails with 1032",
        "EXISTS   the key of a row to insert is taken by a different row: the insert fails with 1062",
        "SAME     the row to insert is already there with the same values: it was applied before",
    ]
    if details:
        lines.append("")
        lines += ["  " + d for d in details[: args.show]]
        if len(details) > args.show:
            lines.append(f"  ... {len(details) - args.show} more")
    if not bad:
        lines.append("no conflict: the target is in the state the changes expect" if totals["rows"] else
                     "no row to check: no row change of the chosen tables")
    text = "\n".join(lines)
    print(text)
    if args.output:
        with open(args.output, "w", encoding="utf-8") as handle:
            handle.write(text + "\n")
            if len(details) > args.show:
                handle.write("\nall rows:\n" + "\n".join("  " + d for d in details) + "\n")
    if bad:
        return 1
    return 3 if notes else 0


# ---------------------------------------------------------------------------------------
# to-sql: row changes as plain INSERT, UPDATE and DELETE statements
# ---------------------------------------------------------------------------------------
def value_literal(column, value):
    """A SQL literal for a value as mysqlbinlog -vv printed it, for a column of the target"""
    name, data_type, unsigned, charset, octets = column[:5]
    if value is None:
        return "NULL"
    kind = value[0]
    if kind == "n":
        if data_type in INT_TYPES:
            return number(value, unsigned)
        if data_type == "enum":
            index = int(number(value, False))
            members = column[5] if len(column) > 5 else ()
            literal = None
            if 0 < index <= len(members):
                literal = readable_text(members[index - 1].encode("utf-8"), "utf8mb4")
            return literal or str(index)
        if data_type in ("decimal", "year", "float", "double"):
            return number(value, False)
        if data_type == "timestamp":
            token = number(value, False)
            whole, _, fraction = token.partition(".")
            if int(whole) == 0 and not fraction.strip("0"):
                return "'0000-00-00 00:00:00'"
            when = datetime.fromtimestamp(int(whole), timezone.utc).strftime("%Y-%m-%d %H:%M:%S")
            return f"'{when}.{fraction}'" if fraction else f"'{when}'"  # the file sets time_zone to UTC
    if kind == "b":
        if data_type == "set":
            mask = int(value[1], 2)
            members = column[5] if len(column) > 5 else ()
            chosen = [m for i, m in enumerate(members) if mask >> i & 1]
            if members and mask < (1 << len(members)):
                literal = readable_text(",".join(chosen).encode("utf-8"), "utf8mb4")
                if literal is not None:
                    return literal
            return str(mask)
        if data_type == "bit":
            return f"b'{value[1]}'"
    if kind == "s":
        if data_type == "date":
            return sql_text(("s", value[1].replace(b":", b"-")))
        if data_type in ("datetime", "time"):
            return sql_text(value)
        if data_type == "json":
            literal = readable_text(value[1], "utf8mb4")
            if literal is not None:
                return f"CAST({literal} AS JSON)"
            return f"CAST(CONVERT(X'{value[1].hex()}' USING utf8mb4) AS JSON)"
        if data_type in TEXT_TYPES:
            return readable_text(value[1], charset) or f"_{charset} X'{value[1].hex()}'"
        return f"X'{value[1].hex()}'"
    raise ValueError(f"cannot write a {data_type} value from {value!r}")


def row_where(schema, before, full):
    if schema.key is not None and not full:
        parts = [key_condition(schema.columns[o], before[o]) for o in schema.key]
    else:
        parts = []
        if schema.key is not None:
            parts = [key_condition(schema.columns[o], before[o]) for o in schema.key]
        for ordinal, value in sorted(before.items()):
            if schema.key is not None and ordinal in schema.key:
                continue
            cond = match_condition(schema.columns[ordinal], value)
            if cond is not None:
                parts.append(cond)
    return " AND ".join(parts)


def row_statement(schema, kind, before, after, args):
    """One plain statement for one row change, or None when there is nothing to change"""
    cols = schema.columns
    if kind == "I":
        names = ", ".join(quote_name(cols[o][0]) for o in sorted(after))
        values = ", ".join(value_literal(cols[o], after[o]) for o in sorted(after))
        sql = f"INSERT INTO {schema.sql} ({names}) VALUES ({values})"
        if args.idempotent:
            others = [o for o in sorted(after) if schema.key is None or o not in schema.key] or sorted(after)[:1]
            sql += " ON DUPLICATE KEY UPDATE " + ", ".join(
                f"{quote_name(cols[o][0])} = VALUES({quote_name(cols[o][0])})" for o in others
            )
        return sql
    if kind == "D":
        return f"DELETE FROM {schema.sql} WHERE {row_where(schema, before, args.where == 'full')} LIMIT 1"
    changed = [o for o in sorted(after) if o not in before or before[o] != after[o]]
    if not changed:
        return None
    sets = ", ".join(f"{quote_name(cols[o][0])} = {value_literal(cols[o], after[o])}" for o in changed)
    return f"UPDATE {schema.sql} SET {sets} WHERE {row_where(schema, before, args.where == 'full')} LIMIT 1"


def run_to_sql(args):
    matcher = TableMatcher(read_table_list(args.include), read_table_list(args.exclude))
    try:
        mysql_query(args.mysql_args, "SELECT 1")
    except RuntimeError as err:
        die(f"cannot connect to the server that gives the column names: {err}")
    schemas = {}
    rows = Counter()
    no_key = set()
    open_txn = False
    in_txn = False
    statements = 0
    out = open(args.output, "w", encoding="utf-8", errors="surrogateescape", newline="\n")
    try:
        out.write(f"-- {TOOL} {__version__} to-sql  {datetime.now(timezone.utc):%Y-%m-%d %H:%M:%S} UTC\n")
        out.write(f"-- from: {' '.join(args.files)}\n")
        out.write(f"-- run with: {TOOL} apply {args.output} --execute -- -h TARGET   (or: mysql < {args.output})\n")
        if args.target_binlog == "off":
            out.write(SQL_LOG_BIN_OFF + "\n")
        out.write(
            "DELIMITER /*!*/;\n# at 1\n/*!\\C utf8mb4 *//*!*/;\n"
            "SET @@session.character_set_client = utf8mb4, @@session.collation_connection = utf8mb4_bin/*!*/;\n"
            "SET @@session.time_zone = '+00:00'/*!*/;\n"
        )
        events = decoded_row_events(decoded_lines(args, args.tmp_dir, "latin-1"), transactions=True)
        for kind, table, before, after in events:
            if kind == "B":
                in_txn = True
                continue
            if kind == "C":
                if open_txn:
                    out.write("COMMIT/*!*/;\n")
                open_txn = in_txn = False
                continue
            if not matcher(table):
                continue
            if table not in schemas:
                try:
                    schemas[table] = target_schema(args.mysql_args, table)
                except RuntimeError as err:
                    die(f"cannot read the schema of {table}: {err}")
                if schemas[table] is None:
                    die(f"{table} is not on the server given: it is needed for the column names")
            schema = schemas[table]
            width = max(list(before) + list(after) or [0])
            if width > len(schema.columns):
                die(f"{table}: the binlog has {width} columns, the server {len(schema.columns)}")
            if schema.key is None:
                no_key.add(table)
            elif any(o not in (after if kind == "I" else before) for o in schema.key):
                die(f"{table}: the row images lack key columns (binlog_row_image?)")
            sql = row_statement(schema, kind, before, after, args)
            if sql is None:
                continue
            if not open_txn:
                out.write("BEGIN\n/*!*/;\n")
                open_txn = True
            out.write(sql + "\n/*!*/;\n")
            statements += 1
            rows[(table, kind)] += 1
            if not in_txn:  # a row change outside a transaction: commit it on its own
                out.write("COMMIT/*!*/;\n")
                open_txn = False
        if open_txn:
            out.write("COMMIT/*!*/;\n")
        out.write("DELIMITER ;\n")
        if args.target_binlog == "off":
            out.write(SQL_LOG_BIN_RESTORE + "\n")
    finally:
        out.close()
    lines = [f"{TOOL} to-sql: {statements} statements in {args.output}",
             f"  {'TABLE':55} {'INSERT':>8} {'UPDATE':>8} {'DELETE':>8}"]
    for table in sorted({t for t, _ in rows}):
        lines.append(f"  {table:55} " + " ".join(f"{rows.get((table, k), 0):8}" for k in "IUD"))
    for table in sorted(no_key):
        lines.append(f"  WARNING: {table} has no primary key: its UPDATEs and DELETEs match on every column, LIMIT 1")
    lines.append("  note: an UPDATE or DELETE of a row that is not there changes nothing and gives no error; run "
                 f"'{TOOL} conflicts' first to see those rows")
    print("\n".join(lines))
    return 0


# ---------------------------------------------------------------------------------------
# Command line
# ---------------------------------------------------------------------------------------
def split_mysql_args(argv):
    """Everything after -- goes to mysql/mysqlbinlog (for example -h HOST -P 3306)"""
    if "--" in argv:
        i = argv.index("--")
        return argv[:i], argv[i + 1 :]
    return argv, []


def build_parser():
    parser = argparse.ArgumentParser(
        prog=TOOL,
        description="Replay chosen row changes from MySQL binary logs onto another server.",
        epilog="Run 'pt-binlog-backfill COMMAND --help' for the options of a command. "
        "Connection options for mysql/mysqlbinlog go after --, for example: -- -h target.example.com. "
        "Without them, ~/.my.cnf is used. Times are UTC.",
    )
    parser.add_argument("--version", action="version", version=f"{TOOL} {__version__}")
    sub = parser.add_subparsers(dest="command", metavar="COMMAND")
    sub.required = True

    p = sub.add_parser("download", help="Copy binary logs from a server (read-only)")
    p.add_argument("--from-file", required=True, help="First binlog to copy, such as mysql-bin-changelog.000123")
    p.add_argument("--to-file", help="Last binlog to copy (default: up to the current one)")
    p.add_argument("--dir", default=".", help="Where to write them")
    p.add_argument("--overwrite", action="store_true", help="Copy again files that are already there")
    p.set_defaults(func=run_download)

    p = sub.add_parser("locate", help="Find the file and position of a GTID or a UTC time")
    p.add_argument("files", nargs="+", help="Binary log files")
    p.add_argument("--gtid", help="uuid:N, the transaction to find")
    p.add_argument("--datetime", help="'YYYY-MM-DD HH:MM:SS' UTC: the first transaction at or after it")
    p.set_defaults(func=run_locate)

    p = sub.add_parser("extract", help="Binlog files to a replayable SQL file, for a range")
    add_range_arguments(p)
    p.add_argument("-o", "--output", required=True, help="SQL file to write")
    p.add_argument(
        "--keep-gtids",
        action="store_true",
        help="Keep the source GTIDs (default: --skip-gtids, the target gives new GTIDs)",
    )
    p.add_argument(
        "--target-binlog",
        choices=["on", "off"],
        default="on",
        help="on: the target writes the changes to its binary log (its replicas get them); off: SQL_LOG_BIN=0",
    )
    p.set_defaults(func=run_extract)

    p = sub.add_parser("counts", help="Rows inserted, updated and deleted per table")
    add_range_arguments(p)
    p.add_argument("--include", action="append", help="Tables to count: file or comma list of db.table or db.*")
    p.add_argument("--exclude", action="append", help="Tables to leave out")
    p.add_argument("--all-tables", action="store_true", help="Count system tables too")
    p.add_argument("-o", "--output", help="Also write the counts to this file")
    p.add_argument("--tmp-dir", default=".", help="Where to write a temporary binlog for a SQL file")
    p.set_defaults(func=run_counts)

    p = sub.add_parser("filter", help="Keep chosen change types and tables")
    p.add_argument("input", help="SQL file from extract (or from mysqlbinlog)")
    p.add_argument("-o", "--output", required=True, help="SQL file to write, or a directory with --split")
    p.add_argument(
        "--mode",
        choices=sorted(MODES),
        default="all",
        help="Change types to keep; insupd keeps inserts and updates in their original order",
    )
    p.add_argument(
        "--include", action="append", help="Tables to keep: file or comma list of db.table or db.* (repeatable)"
    )
    p.add_argument("--exclude", action="append", help="Tables to drop (repeatable)")
    p.add_argument(
        "--split",
        action="store_true",
        help="One file per table in the --output directory (loses the order across tables)",
    )
    p.add_argument(
        "--target-binlog",
        choices=["on", "off"],
        default="on",
        help="on: remove SQL_LOG_BIN=0 so the target logs the changes; off: keep binary logging off",
    )
    p.set_defaults(func=run_filter)

    p = sub.add_parser(
        "prepare",
        help="Extract and filter in one pass: delete files and an insert/update file, plus row counts",
        description="Read the binlogs once and write the replay files. Only what is asked is written: "
        "without --deletes, no delete file; without --insupd, no insert/update file; with neither, "
        "only the row counts per table.",
    )
    add_range_arguments(p)
    p.add_argument("-o", "--output", required=True, help="Directory to write (must be empty, or --overwrite)")
    p.add_argument(
        "--deletes",
        action="append",
        help="Tables whose DELETEs to replay: file or comma list of db.table or db.*, or 'all'",
    )
    p.add_argument(
        "--insupd",
        action="append",
        help="Tables whose INSERTs and UPDATEs to replay (together, in original order), or 'all'",
    )
    p.add_argument(
        "--insupd-separate",
        action="append",
        help="Large tables whose INSERTs and UPDATEs go to one file each (insupd_separate/)",
    )
    p.add_argument(
        "--deletes-layout",
        choices=["per-table", "single"],
        default="per-table",
        help="Delete files: one per table (deletes/) or one file (deletes.sql)",
    )
    p.add_argument(
        "--insupd-layout",
        choices=["single", "per-table"],
        default="single",
        help="Insert/update files: one file in original order (insupd.sql) or one per table (insupd/)",
    )
    p.add_argument("--keep-all", action="store_true", help="Also write all.sql, every change of the range")
    p.add_argument("--no-counts", action="store_true", help="Do not count rows (that reads the binlogs a second time)")
    p.add_argument("--keep-gtids", action="store_true", help="Keep the source GTIDs (default: --skip-gtids)")
    p.add_argument(
        "--target-binlog",
        choices=["on", "off"],
        default="on",
        help="on: the target logs the replayed changes; off: SQL_LOG_BIN=0",
    )
    p.add_argument("--overwrite", action="store_true", help="Write into a directory that is not empty")
    p.set_defaults(func=run_prepare)

    p = sub.add_parser("apply", help="Run SQL files on the target (dry run unless --execute)")
    p.add_argument("files", nargs="+", help="SQL files or directories of .sql files, run in name order")
    p.add_argument("--execute", action="store_true", help="Really run them. Without it: checks and a dry run only")
    p.add_argument("--log-dir", default="apply_logs", help="Logs, summary and failed files, one folder per file")
    p.add_argument("--stop-on-error", action="store_true", help="Stop at the first error (default: --force)")
    p.add_argument(
        "--idempotent",
        action="store_true",
        help="SET rbr_exec_mode=IDEMPOTENT: skip missing rows and duplicate keys silently "
        "(a multi-row delete then deletes the rows that exist); those errors are not reported",
    )
    p.add_argument("--include-failed", action="store_true", help="Also run *.failed.sql files found in directories")
    group = p.add_argument_group("throttling (between transactions)")
    group.add_argument("--sleep", type=float, default=0, help="Seconds to sleep every --sleep-every transactions")
    group.add_argument("--sleep-every", type=int, default=1, help="Transactions between sleeps (default 1)")
    group.add_argument("--max-lag", type=int, help="Pause while a --replica is more seconds than this behind")
    group.add_argument(
        "--replica",
        action="append",
        help="HOST[:PORT] of a replica to watch for --max-lag (repeatable); the target's user and options are used",
    )
    group.add_argument("--max-threads-running", type=int, help="Pause while the target has more Threads_running")
    group.add_argument("--check-interval", type=float, default=1.0, help="Seconds between checks (default 1)")
    p.add_argument(
        "--schema-check",
        choices=["stop", "warn", "off"],
        default="stop",
        help="Compare the binlog's column count and types with the target's tables: stop (default), warn or off",
    )
    p.add_argument(
        "--resume",
        action="store_true",
        help="Continue after an interruption: skip the files the log directory says are done, and run the rest of "
        "a partly applied file from its last committed transaction",
    )
    p.add_argument(
        "--restart",
        action="store_true",
        help="Apply files again from the start although the log directory says they were applied (old logs kept)",
    )
    p.set_defaults(func=run_apply)

    p = sub.add_parser(
        "verify",
        help="Check that the target holds the final state of every row the binlogs changed (read-only)",
        description="Read the row changes of the range (binlogs, or one SQL file such as all.sql or a replay "
        "file), work out the final state of every row they touched, and compare it with the target by key: "
        "rows that should exist and are MISSING, rows that should be deleted and are still there (EXTRA), and "
        "rows with DIFFERENT values. Only SELECTs are run, in a read-only session.",
    )
    add_range_arguments(p)
    p.add_argument("--include", action="append", help="Tables to verify: file or comma list of db.table or db.*")
    p.add_argument("--exclude", action="append", help="Tables to leave out")
    p.add_argument("--show", type=int, default=20, help="Differences to show on the screen (default 20)")
    p.add_argument("--batch-rows", type=int, default=200, help="Rows per check query (default 200)")
    p.add_argument("-o", "--output", help="Also write the report, with every difference, to this file")
    p.add_argument("--tmp-dir", default=".", help="Where to write a temporary binlog for a SQL file")
    p.set_defaults(func=run_verify)

    p = sub.add_parser(
        "conflicts",
        help="Before applying: find rows on the target that differ from what the changes expect (read-only)",
        description="Read the row changes (replay files or directories, or binlogs with a range) and check, for "
        "the first change of every row, that the target is in the state it expects: the row to update or delete "
        "is there with the values it had before the change, and the row to insert is not there yet. Only "
        "SELECTs are run, in a read-only session.",
    )
    add_range_arguments(p)
    p.add_argument("--include", action="append", help="Tables to check: file or comma list of db.table or db.*")
    p.add_argument("--exclude", action="append", help="Tables to leave out")
    p.add_argument("--show", type=int, default=20, help="Rows to show on the screen (default 20)")
    p.add_argument("--batch-rows", type=int, default=200, help="Rows per check query (default 200)")
    p.add_argument("-o", "--output", help="Also write the report, with every row, to this file")
    p.add_argument("--tmp-dir", default=".", help="Where to write temporary binlogs for SQL files")
    p.set_defaults(func=run_conflicts)

    p = sub.add_parser(
        "to-sql",
        help="Write the row changes as plain INSERT, UPDATE and DELETE statements",
        description="Turn the row changes of replay files (or binlogs with a range) into plain SQL that is easy "
        "to read and edit and needs no REPLICATION_APPLIER. The column names come from the server given after "
        "-- (read-only). Transactions are kept. apply runs the file like a replay file: errors per table, "
        "failed files, --resume.",
    )
    add_range_arguments(p)
    p.add_argument("-o", "--output", required=True, help="SQL file to write")
    p.add_argument("--include", action="append", help="Only these tables")
    p.add_argument("--exclude", action="append", help="Not these tables")
    p.add_argument(
        "--where",
        choices=["key", "full"],
        default="key",
        help="UPDATE/DELETE find the row by its key (default), or by the key and every other column of the "
        "before image (full: a row changed on the target is then left alone)",
    )
    p.add_argument(
        "--idempotent",
        action="store_true",
        help="INSERT ... ON DUPLICATE KEY UPDATE: an existing row is overwritten instead of failing with 1062",
    )
    p.add_argument(
        "--target-binlog",
        choices=["on", "off"],
        default="on",
        help="on: the target logs the changes; off: SQL_LOG_BIN=0",
    )
    p.add_argument("--tmp-dir", default=".", help="Where to write temporary binlogs for SQL files")
    p.set_defaults(func=run_to_sql)

    p = sub.add_parser("decode", help="Show the rows of a SQL file in readable form")
    p.add_argument("input", help="SQL file with BINLOG blocks (extract, filter or a .failed.sql file)")
    p.add_argument("--include", action="append", help="Only these tables")
    p.add_argument("--exclude", action="append", help="Not these tables")
    p.add_argument("--types", action="store_true", help="Keep the column type comments")
    p.add_argument("-o", "--output", help="Write to this file (default: the screen)")
    p.add_argument("--tmp-dir", default=".", help="Where to write the temporary binlog")
    p.set_defaults(func=run_decode)
    return parser


def main(argv=None):
    argv = sys.argv[1:] if argv is None else argv
    argv, mysql_args = split_mysql_args(argv)
    args = build_parser().parse_args(argv)
    args.mysql_args = mysql_args
    return args.func(args)


if __name__ == "__main__":
    sys.exit(main())
