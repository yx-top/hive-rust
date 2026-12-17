"""Offline checks for the Rust qfile probe and conservative output comparison."""
import importlib.util
import io
from pathlib import Path
import re
import tarfile
import tempfile
import unittest

SPEC = importlib.util.spec_from_file_location(
    "probe", Path(__file__).resolve().parents[1] / "tools/upstream-qtest.py")
probe = importlib.util.module_from_spec(SPEC)
SPEC.loader.exec_module(probe)


def hooks(sql, rows):
    return (b"PREHOOK: query: " + sql + b"\nPREHOOK: type: QUERY\n"
            b"PREHOOK: Input: default@src\n" + probe.MASK + b"\n"
            b"POSTHOOK: query: " + sql + b"\nPOSTHOOK: type: QUERY\n"
            b"POSTHOOK: Input: default@src\n" + probe.MASK + b"\n" + rows)


class QfileTests(unittest.TestCase):
    path = "ql/src/test/queries/clientpositive/a.q"
    ref = "ql/src/test/results/clientpositive/llap/a.q.out"

    def jobs(self, sql, golden, mode="files"):
        return list(probe.list_jobs({self.path: sql}, {self.ref: golden}, mode, re.compile(".*")))

    def test_official_sql_unchanged_in_tar(self):
        script = b"--! qt:dataset:src\nselect key\nfrom src;\n"
        jobs = self.jobs(script, hooks(b"select key\nfrom src", b"2\n2\n1\n"))
        self.assertEqual(jobs[0][2], b"2\n2\n1\n")
        stream = io.BytesIO()
        probe.package(stream, jobs, {"kv1.txt": b"input"})
        with tarfile.open(fileobj=stream) as tar:
            self.assertEqual(tar.extractfile("000000.q").read(), script)
            self.assertIn(b"/tmp/kv1.txt", tar.extractfile("000000.init").read())

    def test_many_queries_require_all_blocks_in_order(self):
        golden = hooks(b"select 1", b"1\n") + hooks(b"select 2", b"2\n")
        self.assertEqual(self.jobs(b"select 1;select 2;", golden)[0][2], b"1\n2\n")
        for script in (b"select 2;select 1;", b"select 1;", b"select 1;select 2;drop table z;"):
            self.assertIsNone(self.jobs(script, golden)[0][2])

    def test_unsupported_setup_does_not_match(self):
        for prefix in (b"set x=y;\n", b"--! qt:dataset:srcpart\n", b"--! qt:authorizer\n",
                       b"-- SORT_QUERY_RESULTS\n", b"explain select 1;\n"):
            self.assertIsNone(self.jobs(prefix + b"select 1;", hooks(b"select 1", b"1\n"))[0][2])

    def test_ambiguous_profile_or_other_module_is_not_a_reference(self):
        sql = b"select 1;"
        for refs in ([self.ref, self.ref.replace("llap", "tez")], [self.ref.replace("ql/", "hbase/")]):
            job, = probe.list_jobs({self.path: sql}, dict.fromkeys(refs, hooks(b"select 1", b"1\n")),
                                   "files", re.compile(".*"))
            self.assertIsNone(job[2])

    def test_masked_output_and_inconsistent_hooks(self):
        golden = hooks(b"select 1", b"1\n")
        for g in (golden + b"#### Omitted\n", golden.replace(b"select 1", b"select 2", 1),
                  b"something\n" + golden, golden.replace(b"POSTHOOK: type: QUERY", b"")):
            self.assertIsNone(self.jobs(b"select 1;", g)[0][2])

    def test_only_identifiable_nonempty_fragments(self):
        sql = b"set x=y;\nselect 1;\nselect 2;\n"
        golden = hooks(b"select 1", b"") + hooks(b"select 2", b"2\n") + hooks(b"select 3", b"3\n")
        job, = self.jobs(sql, golden, "statements")
        self.assertEqual((job[0]["block"], job[1], job[2]), (2, b"select 2;\n", b"2\n"))

    def test_empty_and_error_are_not_success(self):
        negative = {"negative": True}
        positive = {"negative": False}
        h = probe.sha(b"")
        self.assertEqual(probe.verdict(positive, b"", 0, h, b""), "empty_output_unverified")
        self.assertEqual(probe.verdict(negative, None, 1, h, b"Error: bad"), "negative_error_unverified")
        self.assertEqual(probe.verdict(negative, None, 0, h, b""), "negative_unexpected_success")
        self.assertEqual(probe.verdict(negative, None, 124, h, b""), "timeout")
        self.assertEqual(probe.verdict(negative, None, 101, h, b""), "process_failure")

    def test_arbitrary_archive_refused_before_execution(self):
        with tempfile.TemporaryDirectory() as d:
            path = Path(d) / "tampered"
            path.write_bytes(b"external")
            with self.assertRaisesRegex(ValueError, "SHA-256"):
                probe.read_source(path)

    def test_worker_response_integrity(self):
        meta = {"negative": False}
        line = b"000001 0 " + probe.sha(b"2\n").encode() + b"  Mgo=\n"
        with self.assertRaises(ValueError):
            probe.classify(meta, b"select 1", b"1\n", line, 0)
        self.assertEqual(probe.classify(meta, b"select 1", b"1\n", line, 1)["status"], "stdout_difference")
