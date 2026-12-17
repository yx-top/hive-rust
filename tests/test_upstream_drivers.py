"""Offline routing tests: python -m unittest discover -s tests -p test_upstream_drivers.py -v"""
import hashlib
import importlib.util
import json
from pathlib import Path
import tempfile
import unittest

ROOT = Path(__file__).resolve().parents[1]
SPEC = importlib.util.spec_from_file_location("upstream_drivers", ROOT / "tools/upstream-drivers.py")
drivers = importlib.util.module_from_spec(SPEC)
SPEC.loader.exec_module(drivers)


def config(body, name="Sample"):
    return "public static class " + name + " extends AbstractCliConfig { public " + name + "() {" + body + "} }"


BASE = 'super(CoreCliDriver.class); setQueryDir("module/queries"); setResultsDir("module/results"); '


class DriverTests(unittest.TestCase):
    def test_java_properties_continuation_duplicates_unicode_and_escaped_separators(self):
        parsed = drivers.properties(b"# comment\nitems = one.q,\\\n  two.q, three.q\nkey\\:part:value\\ space\nescaped=\\u0061\\tX\nold=first\nold:last\nempty=\n")
        self.assertEqual(drivers.property_files(parsed, ["items"]), {"one.q", "two.q", "three.q"})
        self.assertEqual(parsed["key:part"], "value space")
        self.assertEqual(parsed["escaped"], "a\tX")
        self.assertEqual(parsed["old"], "last")
        self.assertEqual(parsed["empty"], "")

    def test_includes_union_exclusions_and_no_directory_recursion(self):
        source = config(BASE + 'includesFrom(testConfigProps,"a"); includesFrom(testConfigProps,"b"); excludesFrom(testConfigProps,"x");')
        parsed = drivers.parse_configs(source, {"a": "one.q,two.q", "b": "three.q", "x": "two.q"})["Sample"]
        self.assertEqual(parsed["status"], "resolved")
        selected = drivers.default_files(parsed, ["module/queries/one.q", "module/queries/two.q", "module/queries/three.q", "module/queries/other.q", "module/queries/sub/one.q", "else/one.q"])
        self.assertEqual(selected, ["module/queries/one.q", "module/queries/three.q"])

    def test_empty_or_missing_include_property_leaves_java_filter_null(self):
        for props in [{}, {"unknown": ""}]:
            parsed = drivers.parse_configs(config(BASE + 'includesFrom(testConfigProps,"unknown");'), props)["Sample"]
            self.assertFalse(parsed["include_filter_active"])
            self.assertEqual(drivers.default_files(parsed, ["module/queries/a.q"]), ["module/queries/a.q"])
        self.assertEqual(parsed["missing_property_keys"], [])

    def test_finite_tpcds_include_loop_and_comments_not_guessed(self):
        source = config(BASE + '''
          // includesFrom(testConfigProps,"ignored"); }
          /* setQueryDir("wrong"); */
          for (int i = 1; i < 4; i++) { includeQuery("cbo_query" + i + ".q"); }
        ''')
        parsed = drivers.parse_configs(source, {})["Sample"]
        self.assertEqual(parsed["status"], "resolved")
        self.assertEqual(parsed["include_names"], ["cbo_query1.q", "cbo_query2.q", "cbo_query3.q"])

    def test_unknown_dynamic_or_conditional_membership_fails_closed(self):
        for body in ['if (flag) { includeQuery("one.q"); }', 'includeQuery(getName());', 'includesFrom(otherURL,"a");', 'while (flag) { includeQuery("a.q"); }']:
            with self.subTest(body=body):
                parsed = drivers.parse_configs(config(BASE + body), {"a": "one.q"})["Sample"]
                self.assertEqual(parsed["status"], "unresolved")
                self.assertEqual(drivers.default_files(parsed, ["module/queries/one.q"]), [])

    def test_overloaded_conf_helper_is_flagged_without_inventing_directory(self):
        parsed = drivers.parse_configs(config(BASE + 'setHiveConfDir(getClusterType()); setClusterType(MiniClusterType.MR);'), {})["Sample"]
        self.assertTrue(parsed["dynamic_hive_conf"])
        self.assertIsNone(parsed["hive_conf_directory"])
        self.assertEqual(parsed["cluster_type"], "MR")

    def mapping(self):
        def driver(ident, clazz):
            return {"id": ident, "class": "org.example." + clazz, "module": "itests/qtest", "profiles": ["itests"],
                    "configuration": {"results_directory": "results", "cluster_type": "LLAP_LOCAL", "hive_conf_directory": "conf", "metastore_type": None},
                    "maven_argv_template": ["mvn", "-Pitests", "-pl", "itests/qtest", "-Dtest=org.example." + clazz, "-Dqfile=<basename.q>", "clean", "install"]}
        return {"assignments": {"a/shared.q": ["one", "two"], "b/shared.q": ["one"]},
                "unassigned_queries": [{"path": "missing/unowned.q"}],
                "drivers": [driver("one", "TestOne"), driver("two", "TestTwo")]}

    def test_selection_preserves_all_engines_and_outputs_argv(self):
        result = drivers.select(self.mapping(), "a/shared.q")
        self.assertEqual(len(result["commands"]), 2)
        self.assertIn("-Dqfile=shared.q", result["commands"][0]["argv"])
        self.assertIn("clean", result["commands"][0]["argv"])
        self.assertNotIn("-Pqsplits", result["commands"][0]["argv"])
        self.assertEqual(len(drivers.select(self.mapping(), "a/shared.q", "TestTwo")["commands"]), 1)

    def test_unassigned_ambiguous_nonexistent_and_forced_wrong_driver_rejected(self):
        for query, driver in [("shared.q", None), ("missing/unowned.q", None), ("notfound.q", None), ("b/shared.q", "TestTwo")]:
            with self.subTest(query=query, driver=driver), self.assertRaises(ValueError):
                drivers.select(self.mapping(), query, driver)

    def test_inventory_tampering_and_archive_mismatch_rejected_before_parsing(self):
        with tempfile.TemporaryDirectory() as directory:
            root = Path(directory)
            manifest, details, archive = root / "inventory.json", root / "details.jsonl", root / "archive.gz"
            details.write_bytes(b'{"path":"fixture"}\n')
            archive.write_bytes(b"not the pinned archive")
            summary = {"source": {"revision": drivers.upstream.REVISION, "archive_sha256": drivers.upstream.ARCHIVE_SHA256},
                       "details": {"sha256": "0" * 64, "records": 1}}
            manifest.write_text(json.dumps(summary))
            with self.assertRaisesRegex(ValueError, "JSONL checksum"):
                drivers.source_files(archive, manifest, details)
            summary["details"]["sha256"] = hashlib.sha256(details.read_bytes()).hexdigest()
            manifest.write_text(json.dumps(summary))
            with self.assertRaisesRegex(ValueError, "archive SHA256"):
                drivers.source_files(archive, manifest, details)


if __name__ == "__main__":
    unittest.main()
