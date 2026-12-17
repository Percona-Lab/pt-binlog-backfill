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


@unittest.skipUnless(shutil.which("mysqlbinlog"), "mysqlbinlog is not installed")
class TestWithMysqlbinlog(unittest.TestCase):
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
        self.assertEqual(sorted(os.listdir(out)), ["expected_rows.txt", "summary.txt"])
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


class TestTableChoice(unittest.TestCase):
    def test_choice(self):
        self.assertEqual(bbf.table_choice(None), (False, []))
        self.assertEqual(bbf.table_choice(["all"]), (True, []))
        self.assertEqual(bbf.table_choice(["App.A,b.*"]), (True, ["app.a", "b.*"]))


if __name__ == "__main__":
    unittest.main()
