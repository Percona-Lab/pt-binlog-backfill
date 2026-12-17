"""Unit tests for pt-binlog-backfill. Run: python3 -m unittest discover -s tests

tests/data/sample.sql is real mysqlbinlog --skip-gtids output of these changes on a test server:

  DELETE app.a 1; INSERT app.a 7; UPDATE app.a 2; DELETE app.a 7; DELETE app.a 3,4 (one statement);
  INSERT app.parent 3; INSERT app.child (1,3); UPDATE app.parent 3;
  UPDATE app.t1 1 (a trigger inserts into app.audit in the same statement);
  INSERT other.skip 3; CREATE TABLE app.newt; INSERT app.newt 1; DELETE app.a 5;
  BEGIN; DELETE app.a 6; INSERT app.parent 4; COMMIT
"""

import importlib.util
import io
import os
import shutil
import tempfile
import unittest
from argparse import Namespace
from contextlib import redirect_stdout
from pathlib import Path

HERE = Path(__file__).resolve().parent
SAMPLE = HERE / "data" / "sample.sql"
spec = importlib.util.spec_from_file_location("bbf", HERE.parent / "pt-binlog-backfill.py")
bbf = importlib.util.module_from_spec(spec)
spec.loader.exec_module(bbf)


def statements(path=SAMPLE):
    with open(path, encoding="latin-1", newline="") as handle:
        return list(bbf.read_statements(handle))


def run_filter(output, mode="all", include=None, exclude=None, split=False, target_binlog="on", source=SAMPLE):
    args = Namespace(
        input=str(source),
        output=output,
        mode=mode,
        include=include,
        exclude=exclude,
        split=split,
        target_binlog=target_binlog,
    )
    out = io.StringIO()
    with redirect_stdout(out):
        bbf.run_filter(args)
    return out.getvalue()


def blocks_of(path):
    """(tables, kinds) of each data block of a SQL file"""
    result = []
    for statement in statements(path):
        if statement.kind == "block":
            info = bbf.block_info(statement.lines)
            if not info.fde:
                result.append((tuple(info.tables), tuple(sorted({k for _, k in info.pairs}))))
    return result


class TestClassify(unittest.TestCase):
    def test_kinds(self):
        cases = {
            "BINLOG '": ("block", None),
            "BEGIN": ("begin", None),
            "COMMIT/*!*/;": ("commit", None),
            "ROLLBACK /* added by mysqlbinlog */ /*!*/;": ("commit", None),
            "SET TIMESTAMP=1797409638/*!*/;": ("txn", None),
            "SET @@session.sql_mode=1168113696/*!*/;": ("persistent", "set @@session.sql_mode"),
            "/*!\\C utf8mb4 *//*!*/;": ("persistent", "charset"),
            "use `app`/*!*/;": ("persistent", "use"),
            "CREATE TABLE app.newt (id INT PRIMARY KEY)": ("other", None),
            "INSERT INTO t VALUES (1)": ("other", None),
        }
        for text, expected in cases.items():
            self.assertEqual(bbf.classify(text), expected, text)

    def test_version_comments_and_gtid_next(self):
        """mysqlbinlog --skip-gtids writes GTID_NEXT='AUTOMATIC' once: it is session state"""
        self.assertEqual(
            bbf.classify("/*!50616 SET @@SESSION.GTID_NEXT='AUTOMATIC'*//*!*/;"), ("persistent", "gtid_next")
        )
        self.assertEqual(bbf.classify("SET @@SESSION.GTID_NEXT= 'abc:12'/*!*/;"), ("txn", None))
        self.assertEqual(
            bbf.classify("/*!80001 SET @@session.original_commit_timestamp=1797409638732526*//*!*/;"), ("txn", None)
        )
        self.assertEqual(
            bbf.classify("/*!80011 SET @@session.default_collation_for_utf8mb4=255*//*!*/;"),
            ("persistent", "set @@session.default_collation_for_utf8mb4"),
        )


class TestReadAndDecode(unittest.TestCase):
    def test_statements(self):
        found = statements()
        self.assertEqual(found[0].kind, "header")
        self.assertEqual(found[-1].kind, "trailer")
        self.assertTrue(found[-1].lines[0].startswith("DELIMITER ;"))
        kinds = [s.kind for s in found]
        self.assertEqual(kinds.count("other"), 1)  # CREATE TABLE app.newt
        for statement in found[1:-1]:
            self.assertTrue(statement.lines[-1].rstrip().endswith("/*!*/;"))

    def test_blocks(self):
        data = blocks_of(SAMPLE)
        self.assertIn((("app.a",), ("D",)), data)
        self.assertIn((("app.t1", "app.audit"), ("I", "U")), data)  # the trigger statement
        self.assertIn((("other.skip",), ("I",)), data)
        self.assertEqual(sum(1 for t, k in data if t == ("app.a",) and k == ("D",)), 5)
        fdes = [bbf.block_info(s.lines) for s in statements() if s.kind == "block"]
        self.assertEqual({i.server_id for i in fdes if i.fde}, {101})


class TestMatcher(unittest.TestCase):
    def test_patterns(self):
        matcher = bbf.TableMatcher(["app.*", "Other.Skip"], ["app.audit"])
        self.assertTrue(matcher("app.a"))
        self.assertTrue(matcher("other.skip"))
        self.assertFalse(matcher("app.audit"))
        self.assertFalse(matcher("mysql.user"))
        self.assertFalse(matcher("x.y"))
        self.assertTrue(bbf.TableMatcher()("x.y"))
        self.assertFalse(bbf.TableMatcher()("mysql.rds_heartbeat2"))

    def test_table_list_file(self):
        with tempfile.NamedTemporaryFile("w", suffix=".txt", delete=False) as handle:
            handle.write("`App`.`A`\n\n# comment\napp.child  # trailing\n")
        try:
            self.assertEqual(bbf.read_table_list([handle.name, "x.y,z.*"]), ["app.a", "app.child", "x.y", "z.*"])
        finally:
            os.unlink(handle.name)


class TestFilter(unittest.TestCase):
    def setUp(self):
        self.tmp = tempfile.mkdtemp()

    def tearDown(self):
        shutil.rmtree(self.tmp)

    def test_deletes_of_app(self):
        out = os.path.join(self.tmp, "deletes.sql")
        report = run_filter(out, mode="delete", include=["app.*"])
        self.assertIn("row blocks kept: 5", report)
        self.assertEqual(blocks_of(out), [(("app.a",), ("D",))] * 5)
        text = Path(out).read_text(encoding="latin-1")
        self.assertNotIn("SQL_LOG_BIN", text)
        self.assertNotIn("CREATE TABLE", text)
        self.assertIn("GTID_NEXT='AUTOMATIC'", text)  # session state kept
        self.assertTrue(text.rstrip().endswith("PSEUDO_SLAVE_MODE=0*/;"))
        self.assertTrue(os.path.exists(out + ".skipped_statements.sql"))
        self.assertIn("CREATE TABLE app.newt", Path(out + ".skipped_statements.sql").read_text())

    def test_insupd_keeps_order_and_reports_mixed(self):
        out = os.path.join(self.tmp, "insupd.sql")
        report = run_filter(out, mode="insupd", include=["app.a,app.parent,app.child,app.t1"])
        self.assertIn("mixed row blocks skipped: 1", report)
        tables = [t[0] for t, _ in blocks_of(out)]
        self.assertEqual(tables, ["app.a", "app.a", "app.parent", "app.child", "app.parent", "app.parent"])
        self.assertLess(tables.index("app.parent"), tables.index("app.child"))
        mixed = Path(out + ".mixed_blocks.sql").read_text(encoding="latin-1")
        self.assertIn("# MIXED: insert app.audit, update app.t1", mixed)

    def test_transaction_with_dropped_block(self):
        """BEGIN; DELETE app.a 6; INSERT app.parent 4; COMMIT: insert-only keeps the insert in a transaction"""
        out = os.path.join(self.tmp, "parent.sql")
        run_filter(out, mode="insert", include=["app.parent"])
        self.assertEqual(blocks_of(out), [(("app.parent",), ("I",))] * 2)
        text = Path(out).read_text(encoding="latin-1")
        self.assertEqual(text.count("BEGIN\n/*!*/;"), 2)
        self.assertEqual(text.count("COMMIT/*!*/;"), 2)

    def test_split(self):
        out = os.path.join(self.tmp, "split")
        run_filter(out, mode="all", exclude=["app.t1", "app.audit"], split=True)
        names = sorted(os.listdir(out))
        self.assertEqual(
            names,
            [
                "_filter_summary.txt",
                "_skipped_statements.sql",
                "app.a.sql",
                "app.child.sql",
                "app.newt.sql",
                "app.parent.sql",
                "other.skip.sql",
            ],
        )
        self.assertEqual(len(blocks_of(os.path.join(out, "app.a.sql"))), 7)  # 5 deletes, 1 insert, 1 update
        for name in names:
            if name.endswith(".sql") and not name.startswith("_"):
                text = Path(out, name).read_text(encoding="latin-1")
                self.assertIn("BINLOG '", text.split("BEGIN", 1)[0])  # format description first
                self.assertIn("GTID_NEXT='AUTOMATIC'", text)

    def test_target_binlog_off(self):
        out = os.path.join(self.tmp, "off.sql")
        run_filter(out, mode="delete", target_binlog="off")
        lines = Path(out).read_text(encoding="latin-1").splitlines()
        self.assertEqual(lines[0], bbf.SQL_LOG_BIN_OFF)
        self.assertEqual(lines[-1], bbf.SQL_LOG_BIN_RESTORE)

    def test_file_from_disable_log_bin_is_turned_on(self):
        source = os.path.join(self.tmp, "src.sql")
        shutil.copy(SAMPLE, source)
        bbf.fix_sql_log_bin(source, "off")
        out = os.path.join(self.tmp, "on.sql")
        run_filter(out, mode="delete", source=source)
        self.assertNotIn("SQL_LOG_BIN", Path(out).read_text(encoding="latin-1"))


class TestApplyHelpers(unittest.TestCase):
    def setUp(self):
        self.tmp = tempfile.mkdtemp()
        self.file = os.path.join(self.tmp, "deletes.sql")
        run_filter(self.file, mode="delete", include=["app.*"])

    def tearDown(self):
        shutil.rmtree(self.tmp)

    def test_index_and_failed_file(self):
        index = bbf.FileIndex(self.file)
        self.assertEqual(len(index), 5)
        self.assertEqual(index.server_ids, {101})
        self.assertEqual(index.per_key, {"app.a": 5})
        # mysql reports the line of a statement: every line of a block maps to it
        self.assertEqual(index.block_at(index.starts[2]), 2)
        self.assertEqual(index.block_at(index.ends[2]), 2)
        self.assertIsNone(index.block_at(1))
        failed = {1: ("1032", "58", "Can't find record in 'a'"), 3: ("1032", "75", "Can't find record in 'a'")}
        files = bbf.write_failed(self.file, index, failed, self.tmp)
        path, count = files["app.a"]
        self.assertEqual(count, 2)
        text = Path(path).read_text(encoding="latin-1")
        self.assertIn("# ERROR 1032 at line 58 of deletes.sql", text)
        self.assertIn("GTID_NEXT='AUTOMATIC'", text)
        self.assertEqual(len(bbf.FileIndex(path)), 2)

    def test_error_line(self):
        match = bbf.MYSQL_ERROR_RE.match("ERROR 1032 (HY000) at line 58: Could not execute Delete_rows event")
        self.assertEqual(match.group(1), "1032")
        self.assertEqual(match.group(3), "58")

    def test_client_command_puts_defaults_first(self):
        command = bbf.client_command("mysql", ["-h", "x", "--defaults-file=/a.cnf"], "--force")
        self.assertEqual(command, ["mysql", "--defaults-file=/a.cnf", "--force", "-h", "x"])

    def test_dry_run_is_default(self):
        args = bbf.build_parser().parse_args(["apply", self.file])
        self.assertFalse(args.execute)

    def test_gtid_in(self):
        self.assertTrue(bbf.gtid_in("ABC:5", "abc:1-10"))
        self.assertTrue(bbf.gtid_in("abc:5", "abc:5"))
        self.assertFalse(bbf.gtid_in("abc:11", "abc:1-10"))
        self.assertFalse(bbf.gtid_in("def:5", "abc:1-10"))


class TestResume(unittest.TestCase):
    def setUp(self):
        self.tmp = tempfile.mkdtemp()
        self.file = os.path.join(self.tmp, "deletes.sql")
        run_filter(self.file, mode="delete", include=["app.*"])

    def tearDown(self):
        shutil.rmtree(self.tmp)

    def test_markers_follow_every_commit(self):
        lines = Path(self.file).read_bytes().splitlines()
        commits = [n for n, line in enumerate(lines, 1) if line == b"COMMIT/*!*/;"]

        class Sink:
            def __init__(self):
                self.stdin = io.BytesIO()
                self.stdin.close = lambda: None

        sink = Sink()
        markers = bbf.feed(sink, self.file, "x", offset=100)
        fed = sink.stdin.getvalue().splitlines()
        self.assertEqual(len(markers), len(commits))
        self.assertEqual(list(markers), list(bbf.commit_input_lines(self.file)))
        for k, (marker, commit) in enumerate(zip(markers, commits)):  # noqa: B905
            self.assertEqual(fed[marker - 1], f"SELECT '{bbf.DONE_MARK} {commit + 100}' AS progress/*!*/;".encode())
            self.assertEqual(marker, commit + k + 1)  # the input line numbers shift by one per marker

    def test_resume_file_keeps_header_and_session_state(self):
        lines = Path(self.file).read_text(encoding="latin-1").splitlines()
        commits = [n for n, line in enumerate(lines, 1) if line == "COMMIT/*!*/;"]
        cut = commits[1]
        out = os.path.join(self.tmp, "rest.sql")
        prefix = bbf.write_resume_file(self.file, cut, out)
        rest = Path(out).read_text(encoding="latin-1").splitlines()
        self.assertEqual(rest[prefix:], lines[cut:])
        self.assertTrue(rest[0].startswith(lines[0][:10]))
        head = "\n".join(rest[:prefix])
        self.assertIn("DELIMITER /*!*/;", head)
        self.assertIn("GTID_NEXT='AUTOMATIC'", head)
        self.assertEqual(len(bbf.FileIndex(out)), len(bbf.FileIndex(self.file)) - 2)
        self.assertEqual(bbf.FileIndex(out).server_ids, {101})

    def test_resume_and_restart_options(self):
        args = bbf.build_parser().parse_args(["apply", self.file, "--resume"])
        self.assertTrue(args.resume)
        self.assertFalse(args.restart)

    def test_state_file(self):
        state = {"/x.sql": {"status": "partial", "done_line": 7}}
        bbf.save_state(self.tmp, state)
        self.assertEqual(bbf.load_state(self.tmp), state)
        self.assertEqual(bbf.load_state(os.path.join(self.tmp, "none")), {})


class TestVerifyHelpers(unittest.TestCase):
    def test_parse_value(self):
        f = bbf.parse_value
        self.assertIsNone(f("NULL /* INT meta=0 nullable=1 is_null=1 */"))
        self.assertEqual(f("-1 (255) /* TINYINT */"), ("n", "-1", "255"))
        self.assertEqual(f("1.1                  /* FLOAT */"), ("n", "1.1", None))
        self.assertEqual(f("b'00000101' /* SET */"), ("b", "00000101"))
        text = "'quote\\' back\\\\ nl\\nTab\\tx: \\\\x41 \\x00\xe9' /* VARSTRING(200) */"
        self.assertEqual(f(text), ("s", b"quote' back\\ nl\nTab\tx: \\x41 \x00\xe9"))
        self.assertEqual(f("'a /* b */ c' /* VARSTRING */"), ("s", b"a /* b */ c"))

    def test_row_events(self):
        out = [
            "### INSERT INTO `app`.`t`\n", "### SET\n", "###   @1=1 /* INT */\n", "###   @2='a' /* VARSTRING */\n",
            "### UPDATE `app`.`t`\n", "### WHERE\n", "###   @1=1 /* INT */\n", "### SET\n", "###   @2='b' /* x */\n",
            "# at 500\n",
            "### DELETE FROM `app`.`t`\n", "### WHERE\n", "###   @1=1 /* INT */\n",
        ]
        events = list(bbf.decoded_row_events(out))
        self.assertEqual([e[0] for e in events], ["I", "U", "D"])
        self.assertEqual(events[0][3], {1: ("n", "1", None), 2: ("s", b"a")})
        self.assertEqual(events[1][2], {1: ("n", "1", None)})
        self.assertEqual(events[1][3], {2: ("s", b"b")})
        self.assertEqual(events[2][1], "app.t")

    def test_conditions(self):
        col = lambda t, unsigned=False, cs="utf8mb4", octets=0: ("c", t, unsigned, cs, octets, ())  # noqa: E731
        self.assertEqual(bbf.match_condition(col("int", True), ("n", "-1", "4294967295")), "`c` <=> 4294967295")
        self.assertEqual(bbf.match_condition(col("int"), ("n", "-1", "4294967295")), "`c` <=> -1")
        self.assertEqual(bbf.match_condition(col("date"), ("s", b"2026:01:02")), "`c` <=> '2026-01-02'")
        self.assertEqual(bbf.match_condition(col("timestamp"), ("n", "17.5", None)), "`c` <=> FROM_UNIXTIME(17.5)")
        self.assertEqual(bbf.match_condition(col("varchar"), ("s", b"a'")), "CAST(`c` AS BINARY) <=> X'6127'")
        self.assertEqual(bbf.match_condition(col("int"), None), "`c` IS NULL")
        self.assertEqual(bbf.key_condition(col("int"), ("n", "5", None)), "`c` = 5")
        self.assertEqual(bbf.key_condition(col("varchar"), ("s", b"ab")), "`c` = _utf8mb4 X'6162'")
        binary = col("binary", cs="binary", octets=3)
        self.assertEqual(bbf.key_condition(binary, ("s", b"A")), "`c` = _binary X'410000'")
        with self.assertRaises(ValueError):
            bbf.match_condition(col("int"), ("n", "1);DROP", None))


class TestSchemaAndVersion(unittest.TestCase):
    def test_table_map_columns(self):
        columns = {}
        for statement in statements():
            if statement.kind == "block":
                columns.update(bbf.block_info(statement.lines).columns)
        self.assertEqual(columns["app.a"], [3, 15])  # INT, VARCHAR
        self.assertEqual(columns["app.child"], [3, 3])

    def test_table_map_enum_and_set_come_from_the_metadata(self):
        # 3 columns: CHAR(10) (254, real type 0xfe), ENUM (254, real 0xf7), SET (254, real 0xf8)
        body = bytes(8) + b"\x02db\x00\x01t\x00" + b"\x03" + bytes([254, 254, 254]) + b"\x06"
        body += bytes([0xFE, 40, 0xF7, 1, 0xF8, 1])
        self.assertEqual(bbf.table_map_columns(body, 8 + 4 + 3), [254, 247, 248])

    def test_versions(self):
        self.assertEqual(bbf.version_tuple("8.0.mysql_aurora.3.05.2"), (8, 0, 0))
        self.assertEqual(bbf.version_tuple("8.0.36-28"), (8, 0, 36))
        self.assertEqual(bbf.binlog_server_version(str(HERE / "data" / "mysql-bin.000002")), "9.7.1")


class TestThrottleHelpers(unittest.TestCase):
    def test_replica_args(self):
        args = ["--defaults-file=/a.cnf", "-h", "target", "-P3306", "--socket=/s", "-u", "x"]
        self.assertEqual(
            bbf.replica_args(args, "r1:3307"), ["--defaults-file=/a.cnf", "-u", "x", "-h", "r1", "-P", "3307"]
        )
        self.assertEqual(bbf.replica_args(["--host=t"], "r2"), ["-h", "r2"])

    def test_sleep_every(self):
        args = Namespace(sleep=0.001, sleep_every=3, max_lag=None, max_threads_running=None, check_interval=1,
                         mysql_args=[], replica=None)
        throttle = bbf.Throttle(args)
        self.assertTrue(throttle.active())
        slept = []
        original = bbf.time.sleep
        bbf.time.sleep = slept.append
        try:
            for _ in range(7):
                throttle.at_commit()
        finally:
            bbf.time.sleep = original
        self.assertEqual(slept, [0.001, 0.001])


class TestPlainSql(unittest.TestCase):
    def test_literals(self):
        col = lambda t, cs="utf8mb4", members=(): ("c", t, False, cs, 0, members)  # noqa: E731
        self.assertEqual(bbf.value_literal(col("varchar"), ("s", "it's é".encode())), "'it''s é'")
        self.assertEqual(bbf.value_literal(col("varchar"), ("s", b"a\\b")), "_utf8mb4 X'615c62'")
        self.assertEqual(bbf.value_literal(col("varchar"), ("s", b"a\nb")), "_utf8mb4 X'610a62'")
        self.assertEqual(bbf.value_literal(col("varchar", "latin1"), ("s", b"\xe9")), "_latin1 X'e9'")
        self.assertEqual(bbf.value_literal(col("enum", members=("x", "y")), ("n", "2", None)), "'y'")
        self.assertEqual(bbf.value_literal(col("set", members=("a", "b", "c")), ("b", "00000101")), "'a,c'")
        self.assertEqual(bbf.value_literal(col("timestamp"), ("n", "1767323045.12", None)), "'2026-01-02 03:04:05.12'")
        self.assertEqual(bbf.value_literal(col("date"), ("s", b"2026:01:02")), "'2026-01-02'")
        self.assertEqual(bbf.value_literal(col("json"), ("s", b'{"a": 1}')), "CAST('{\"a\": 1}' AS JSON)")
        self.assertEqual(bbf.value_literal(col("varbinary", "binary"), ("s", b"A")), "X'41'")
        self.assertEqual(bbf.enum_members("enum('a','b''c')".encode().hex()), ("a", "b'c"))

    def test_statements(self):
        schema = bbf.TableSchema("db.t", {1: ("id", "int", False, "binary", 0, ()),
                                          2: ("v", "varchar", False, "utf8mb4", 0, ())}, [1])
        args = Namespace(idempotent=False, where="key")
        one, two = ("n", "1", None), ("n", "2", None)
        self.assertEqual(bbf.row_statement(schema, "I", {}, {1: one, 2: ("s", b"a")}, args),
                         "INSERT INTO `db`.`t` (`id`, `v`) VALUES (1, 'a')")
        self.assertEqual(bbf.row_statement(schema, "U", {1: one, 2: ("s", b"a")}, {1: one, 2: ("s", b"b")}, args),
                         "UPDATE `db`.`t` SET `v` = 'b' WHERE `id` = 1 LIMIT 1")
        self.assertIsNone(bbf.row_statement(schema, "U", {1: one}, {1: one}, args))
        self.assertEqual(bbf.row_statement(schema, "D", {1: two, 2: None}, {}, Namespace(where="full")),
                         "DELETE FROM `db`.`t` WHERE `id` = 2 AND `v` IS NULL LIMIT 1")
        args.idempotent = True
        self.assertTrue(bbf.row_statement(schema, "I", {}, {1: one, 2: None}, args).endswith(
            "ON DUPLICATE KEY UPDATE `v` = VALUES(`v`)"))

    def test_apply_indexes_plain_statements(self):
        tmp = tempfile.mkdtemp()
        try:
            path = os.path.join(tmp, "plain.sql")
            Path(path).write_text(
                "DELIMITER /*!*/;\n# at 1\nSET @@session.time_zone = '+00:00'/*!*/;\n"
                "BEGIN\n/*!*/;\nINSERT INTO `db`.`t` (`id`) VALUES (1)\n/*!*/;\n"
                "DELETE FROM `db`.`u` WHERE `id` = 2 LIMIT 1\n/*!*/;\nCOMMIT/*!*/;\nDELIMITER ;\n"
            )
            index = bbf.FileIndex(path)
            self.assertEqual(len(index), 2)
            self.assertEqual(index.binlog_blocks, 0)
            self.assertEqual(dict(index.per_key), {"db.t": 1, "db.u": 1})
            files = bbf.write_failed(path, index, {1: ("1451", "7", "fk")}, tmp)
            text = Path(files["db.u"][0]).read_text()
            self.assertIn("time_zone = '+00:00'", text)
            self.assertIn("DELETE FROM `db`.`u`", text)
            self.assertNotIn("INSERT", text)
        finally:
            shutil.rmtree(tmp)


@unittest.skipUnless(shutil.which("mysqlbinlog"), "mysqlbinlog is not installed")
class TestWithMysqlbinlog(unittest.TestCase):
    def test_sql_file_keeps_its_transactions(self):
        args = Namespace(files=[str(SAMPLE)])
        kinds = [e[0] for e in bbf.decoded_row_events(bbf.decoded_lines(args, tempfile.gettempdir()), True)]
        self.assertEqual(kinds[0], "B")
        self.assertEqual(kinds[-1], "C")
        self.assertEqual(kinds.count("B"), kinds.count("C"))
        # the last transaction of sample.sql: DELETE app.a 6 and INSERT app.parent 4 together
        self.assertEqual(kinds[-4:], ["B", "D", "I", "C"])

    def test_rebuild_and_counts(self):
        with tempfile.TemporaryDirectory() as tmp:
            args = Namespace(
                files=[str(SAMPLE)], include=None, exclude=None, all_tables=False, output=None, tmp_dir=tmp
            )
            out = io.StringIO()
            with redirect_stdout(out):
                bbf.run_counts(args)
        rows = {line.split()[0]: line.split()[1:] for line in out.getvalue().splitlines()[1:]}
        self.assertEqual(rows["app.a"], ["1", "1", "6"])
        self.assertEqual(rows["app.parent"], ["2", "1", "0"])
        self.assertEqual(rows["TOTAL"], ["7", "3", "6"])


@unittest.skipUnless(shutil.which("mysqlbinlog"), "mysqlbinlog is not installed")
class TestPrepare(unittest.TestCase):
    """prepare: tests/data/mysql-bin.000002 is the binary binlog behind sample.sql"""

    BINLOG = str(HERE / "data" / "mysql-bin.000002")

    def setUp(self):
        self.tmp = tempfile.mkdtemp()

    def tearDown(self):
        shutil.rmtree(self.tmp)

    def prepare(self, *argv):
        out = io.StringIO()
        with redirect_stdout(out):
            code = bbf.main(["prepare", self.BINLOG, "--start-position", "198", *argv])
        return code, out.getvalue()

    def test_survey_without_tables(self):
        out = os.path.join(self.tmp, "survey")
        code, report = self.prepare("-o", out)
        self.assertEqual(code, 0)
        self.assertEqual(sorted(os.listdir(out)), ["expected_rows.txt", "skipped_statements.sql", "summary.txt"])
        self.assertIn("deletes: not requested (no --deletes): none written", report)
        rows = Path(out, "expected_rows.txt").read_text()
        self.assertRegex(rows, r"app\.a\s+1\s+1\s+6\s+-")

    def test_deletes_and_insupd_match_filter(self):
        out = os.path.join(self.tmp, "job")
        code, report = self.prepare(
            "--deletes", "app.*", "--insupd", "app.a,app.parent,app.child", "--keep-all", "-o", out
        )
        self.assertEqual(code, 0)
        self.assertEqual(
            sorted(os.listdir(out)),
            ["all.sql", "deletes", "expected_rows.txt", "insupd.sql", "skipped_statements.sql", "summary.txt"],
        )
        self.assertEqual(os.listdir(os.path.join(out, "deletes")), ["app.a.sql"])
        # the same files as extract (all.sql) + filter
        cmp = os.path.join(self.tmp, "cmp.sql")
        run_filter(cmp, mode="insupd", include=["app.a,app.parent,app.child"], source=os.path.join(out, "all.sql"))
        self.assertEqual(Path(cmp).read_text(encoding="latin-1"), Path(out, "insupd.sql").read_text(encoding="latin-1"))
        rows = Path(out, "expected_rows.txt").read_text()
        self.assertRegex(rows, r"app\.a\s+1\s+1\s+6\s+deletes, ins/upd")
        self.assertRegex(rows, r"app\.t1\s+0\s+1\s+0\s+-")  # in the delete list, but no deletes

    def test_layouts_and_separate(self):
        out = os.path.join(self.tmp, "job")
        code, _ = self.prepare(
            "--deletes",
            "all",
            "--deletes-layout",
            "single",
            "--insupd",
            "app.a,app.child",
            "--insupd-separate",
            "app.parent",
            "--no-counts",
            "-o",
            out,
        )
        self.assertEqual(code, 0)
        self.assertEqual(
            sorted(os.listdir(out)),
            ["deletes.sql", "insupd.sql", "insupd_separate", "skipped_statements.sql", "summary.txt"],
        )
        self.assertEqual(os.listdir(os.path.join(out, "insupd_separate")), ["app.parent.sql"])
        self.assertNotIn("app`.`parent", Path(out, "insupd.sql").read_text(encoding="latin-1"))

    def test_refuses_a_directory_that_is_not_empty(self):
        Path(self.tmp, "x").write_text("x")
        with self.assertRaises(SystemExit):
            self.prepare("--deletes", "all", "-o", self.tmp)


class TestStatementDml(unittest.TestCase):
    def test_statement_dml(self):
        f = bbf.statement_dml
        self.assertEqual(f("INSERT INTO t1 VALUES (1)", "app"), ("INSERT", "app.t1"))
        self.assertEqual(f("insert ignore into `db``x`.`t` set a=1", None), ("INSERT", "db`x.t"))
        self.assertEqual(f("/* app=web */ UPDATE LOW_PRIORITY other.t2 SET a=1", "app"), ("UPDATE", "other.t2"))
        self.assertEqual(f("DELETE QUICK FROM `t3` WHERE 1", "app"), ("DELETE", "app.t3"))
        self.assertEqual(f("REPLACE t4 VALUES (1)", "x"), ("REPLACE", "x.t4"))
        self.assertEqual(f("LOAD DATA INFILE '/tmp/f' INTO TABLE t5", "x"), ("LOAD DATA", "x.t5"))
        self.assertIsNone(f("CREATE TABLE t (a int)", "x"))
        self.assertIsNone(f("ALTER TABLE t ADD COLUMN insert_at int", "x"))

    def test_statement_dml_is_an_error_in_the_report(self):
        text = (HERE / "data" / "sample.sql").read_text(encoding="latin-1")
        marker = "# at "
        cut = text.index(marker, text.index("BINLOG '") )
        extra = (
            "# at 1\nuse `app`/*!*/;\nBEGIN\n/*!*/;\n# at 2\nDELETE FROM t1 WHERE id > 5\n/*!*/;\n"
            "# at 3\nCOMMIT/*!*/;\n"
        )
        tmp = tempfile.mkdtemp()
        try:
            src = os.path.join(tmp, "in.sql")
            Path(src).write_text(text[:cut] + extra + text[cut:], encoding="latin-1")
            out = io.StringIO()
            with redirect_stdout(out):
                code = bbf.main(["filter", src, "-o", os.path.join(tmp, "o.sql"), "--mode", "delete"])
            self.assertEqual(code, 1)
            self.assertIn("ERROR: 1 INSERT/UPDATE/DELETE statements were logged in STATEMENT format", out.getvalue())
            self.assertRegex(out.getvalue(), r"DELETE\s+app\.t1\s+1")
        finally:
            shutil.rmtree(tmp)


class TestTableChoice(unittest.TestCase):
    def test_choice(self):
        self.assertEqual(bbf.table_choice(None), (False, []))
        self.assertEqual(bbf.table_choice(["all"]), (True, []))
        self.assertEqual(bbf.table_choice(["App.A,b.*"]), (True, ["app.a", "b.*"]))


if __name__ == "__main__":
    unittest.main()
