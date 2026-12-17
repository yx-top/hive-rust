"""Offline fixtures: python -m unittest discover -s tests -p test_upstream_inventory.py -v"""
import contextlib
import hashlib
import importlib.util
import io
import json
from pathlib import Path
import sys
import tarfile
import tempfile
import unittest
from unittest import mock

SCRIPT = Path(__file__).resolve().parents[1] / "tools/upstream-inventory.py"
SPEC = importlib.util.spec_from_file_location("upstream_inventory", SCRIPT)
inventory = importlib.util.module_from_spec(SPEC)
SPEC.loader.exec_module(inventory)


class UpstreamInventoryTests(unittest.TestCase):
    def setUp(self):
        self.temporary = tempfile.TemporaryDirectory()
        self.addCleanup(self.temporary.cleanup)
        self.root = Path(self.temporary.name)
        self.archive = self.root / "hive.tar.gz"

    def make(self, entries):
        with tarfile.open(self.archive, "w:gz") as archive:
            for path, content in entries:
                info = tarfile.TarInfo(inventory.PREFIX + "/" + path)
                if isinstance(content, tuple):
                    info.type, info.linkname = content
                    archive.addfile(info)
                else:
                    content = content.encode() if isinstance(content, str) else content
                    info.size = len(content)
                    archive.addfile(info, io.BytesIO(content))
        return hashlib.sha256(self.archive.read_bytes()).hexdigest()

    def scan(self, entries):
        return inventory.inventory(self.archive, self.make(entries))

    def test_all_modules_non_ql_queries_variants_and_configs_are_included(self):
        summary, detail = self.scan([
            ("pom.xml", "<project><modules><module>service</module></modules></project>"),
            ("service/pom.xml", "<project/>"),
            ("service/src/test/queries/client.q", "select 1;"),
            ("service/results/client.q.out", "1"),
            ("standalone-metastore/results/client.q.out.tez", "1"),
            ("ql/queries/client.q.disabled", "select 2;"),
            ("ql/results/client.q.disabled.out", "2"),
            ("storage/tests/Foo.java", "class Foo {}"),
            ("storage/src/main/java/TestHelper.java", "class TestHelper {}"),
            ("storage/src/main/java/Real.java", "class Real {}"),
            ("other/conf/nonstandard.txt", "configuration"),
            ("other/settings.properties", "x=y"),
        ])
        self.assertEqual(summary["totals"]["files"], 12)
        self.assertEqual(summary["totals"]["query_q"], 1)
        self.assertEqual(summary["totals"]["query_expected_output"], 2)
        self.assertEqual(summary["totals"]["query_variant"], 2)
        self.assertEqual(summary["totals"]["query_expected_output_variant"], 1)
        self.assertEqual(summary["totals"]["java_test_source_candidate"], 2)
        self.assertEqual(summary["totals"]["java_source"], 3)
        self.assertEqual(summary["top_level_groups"]["service"]["query_q"], 1)
        self.assertEqual(summary["nearest_pom_groups"]["service/pom.xml"]["query_q"], 1)
        self.assertEqual(summary["declared_module_paths"], [{"path": "service", "declared_by": ["pom.xml"], "pom_present": True}])
        rows = [json.loads(line) for line in detail.splitlines()]
        self.assertEqual([row["path"] for row in rows], sorted(row["path"] for row in rows))
        query = next(row for row in rows if row["path"].endswith("client.q"))
        self.assertEqual(query["sha256"], hashlib.sha256(b"select 1;").hexdigest())
        self.assertEqual(summary["details"]["sha256"], hashlib.sha256(detail).hexdigest())
        self.assertIn("not test cases", summary["counting_note"])

    def test_profile_modules_missing_poms_and_invalid_fixture_poms_are_visible(self):
        summary, _ = self.scan([
            ("pom.xml", '<project xmlns="http://maven.apache.org/POM/4.0.0"><profiles><profile><modules><module>optional</module></modules></profile></profiles></project>'),
            ("fixtures/pom.xml", "not xml"),
        ])
        self.assertEqual(summary["declared_module_paths"][0]["path"], "optional")
        self.assertFalse(summary["declared_module_paths"][0]["pom_present"])
        self.assertEqual(summary["unparseable_poms"], ["fixtures/pom.xml"])

    def test_links_are_recorded_without_following_or_extracting(self):
        summary, detail = self.scan([
            ("external", (tarfile.SYMTYPE, "../../outside")),
            ("fixture.q", "select 1"),
            ("alias.q", (tarfile.LNKTYPE, inventory.PREFIX + "/fixture.q")),
        ])
        self.assertEqual(summary["totals"]["files"], 1)
        self.assertEqual(summary["totals"]["query_q"], 1)
        rows = {row["path"]: row for row in map(json.loads, detail.splitlines())}
        self.assertEqual(rows["external"]["link_target"], "../../outside")
        self.assertIsNone(rows["external"]["sha256"])
        self.assertFalse((self.root / "external").exists())

    def test_digest_mismatch_duplicate_and_traversal_paths_rejected(self):
        expected = self.make([("x", "one")])
        with self.assertRaisesRegex(ValueError, "SHA256"):
            inventory.inventory(self.archive, "0" * 64)
        for entries in [[("x", "one"), ("x", "two")], [("../escape", "no")], [("a\\b", "no")]]:
            with self.subTest(entries=entries), self.assertRaises(ValueError):
                inventory.inventory(self.archive, self.make(entries))
        self.assertEqual(len(expected), 64)

    def test_wrong_revision_root_rejected(self):
        with tarfile.open(self.archive, "w:gz") as archive:
            archive.addfile(tarfile.TarInfo("hive-other-revision"))
        with self.assertRaisesRegex(ValueError, "revision"):
            inventory.inventory(self.archive, hashlib.sha256(self.archive.read_bytes()).hexdigest())

    def test_corrupt_gzip_trailer_rejected_even_with_matching_archive_digest(self):
        self.make([("test.q", "select 1")])
        content = bytearray(self.archive.read_bytes())
        content[-8] ^= 0xFF
        self.archive.write_bytes(content)
        with self.assertRaises((OSError, EOFError, tarfile.TarError)):
            inventory.inventory(self.archive, hashlib.sha256(content).hexdigest())

    def test_repeated_inventory_deterministic_and_check_detects_detail_tampering(self):
        expected = self.make([("x/test.q", "select 1")])
        first = inventory.inventory(self.archive, expected)
        self.assertEqual(first, inventory.inventory(self.archive, expected))
        summary, details = self.root / "summary.json", self.root / "details.jsonl"
        args = [str(SCRIPT), "--archive", str(self.archive), "--summary", str(summary), "--details", str(details)]
        with mock.patch.object(inventory, "inventory", return_value=first), mock.patch.object(sys, "argv", args), contextlib.redirect_stdout(io.StringIO()):
            inventory.main()
        with mock.patch.object(inventory, "inventory", return_value=first), mock.patch.object(sys, "argv", args + ["--check"]), contextlib.redirect_stdout(io.StringIO()):
            inventory.main()
            original = summary.read_bytes()
            details.write_bytes(details.read_bytes() + b"tamper")
            with self.assertRaisesRegex(ValueError, "differs"):
                inventory.main()
            self.assertEqual(summary.read_bytes(), original)


if __name__ == "__main__":
    unittest.main()
