import gzip
import importlib.util
import json
from pathlib import Path
import tempfile
import unittest


spec = importlib.util.spec_from_file_location("verify", Path(__file__).resolve().parents[1] / "tools/upstream-check.py")
verify = importlib.util.module_from_spec(spec)
spec.loader.exec_module(verify)
qtest = verify.qtest


class ProbeChecks(unittest.TestCase):
    def setUp(self):
        tmp = tempfile.TemporaryDirectory()
        self.addCleanup(tmp.cleanup)
        self.dir = Path(tmp.name)
        self.job = ({"negative": False, "path": "test.q"}, b"select 1", b"1\n")
        self.record = dict(self.job[0], status="stdout_match", return_code=0,
                           sql_sha256=qtest.sha(self.job[1]), stdout_sha256=qtest.sha(self.job[2]),
                           expected_sha256=qtest.sha(self.job[2]))

    def save(self, record):
        data = (json.dumps(record) + "\n").encode()
        (self.dir / "results.jsonl.gz").write_bytes(gzip.compress(data))
        summary = {"mode": "files", "commit": qtest.REVISION, "archive_sha256": qtest.ARCHIVE_HASH,
                   "total_qfiles": qtest.TOTAL, "pattern": ".*", "status": "observations_only",
                   "official_java_qtest_executed": False, "selected": 1, "processed": 1,
                   "results_sha256": qtest.sha(data), "cli_sha256": "0" * 64, "outcomes": {"stdout_match": 1}}
        (self.dir / "summary.json").write_text(json.dumps(summary))

    def test_complete_gzip_and_missing_case(self):
        self.save(self.record)
        self.assertEqual(verify.load(self.dir, "files", [self.job])[1], {("test.q", None): "stdout_match"})
        with self.assertRaises(ValueError):
            verify.load(self.dir, "files", [self.job, self.job])

    def test_missing_partial_or_changed_results_rejected(self):
        for change in ({"stdout_sha256": "2" * 64}, {"path": "other.q"}, {"return_code": 124}):
            self.save(dict(self.record, **change))
            with self.assertRaises(ValueError):
                verify.load(self.dir, "files", [self.job])

    def test_changed_identity_cannot_pass(self):
        with self.assertRaises(ValueError):
            verify.compare({("a", None): "stdout_match"}, {("b", None): "stdout_match"})

    def test_new_matches_cannot_cancel_prior_regressions(self):
        before = {("x", 1): "stdout_match", ("y", 1): "positive_execution_error",
                  ("z", None): "negative_error_unverified"}
        after = {("x", 1): "stdout_difference", ("y", 1): "stdout_match",
                 ("z", None): "negative_unexpected_success"}
        delta = verify.compare(before, after)
        self.assertEqual(len(delta["new_stdout_matches"]), 1)
        self.assertEqual(len(delta["regressions"]), 2)
