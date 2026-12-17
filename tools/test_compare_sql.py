"""Regression tests for strict comparison and saved-reference replay guards."""
import copy
import importlib.util
import json
from pathlib import Path
import sys
import unittest

ROOT = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(ROOT / "tools"))
spec = importlib.util.spec_from_file_location("compare_sql", ROOT / "tools/compare-sql.py")
compare = importlib.util.module_from_spec(spec)
spec.loader.exec_module(compare)

class StrictComparison(unittest.TestCase):
    def setUp(self):
        self.reference = json.loads((ROOT / "compat/4.2.1/sql-comparison.json").read_text())

    def test_historical_type_differences_fail(self):
        report = {}
        compare.offline_review(self.reference, report)
        self.assertEqual(report["summary"], {"total": 33, "passed": 26, "type_differences": 4})
        self.assertEqual(report["status"], "differences")
        self.assertEqual(self.reference["status"], "passed")

    def test_negative_categories_do_not_waive_sqlstate_mismatch(self):
        for entry in self.reference["cases"][-3:]:
            compare.assess(entry)
            self.assertFalse(entry["passed"])
            self.assertTrue(entry["comparison"]["error_categories_equal"])
            self.assertFalse(entry["comparison"]["sqlstates_equal"])

    def test_matching_sqlstate_and_categories_pass(self):
        for entry in self.reference["cases"][-3:]:
            entry["endpoints"]["rust"]["error"]["message"] = entry["endpoints"]["rust"]["error"]["message"].replace("HY000", "42000")
            self.assertTrue(compare.assess(entry)["passed"])

    def test_missing_sqlstate_cannot_pass(self):
        entry = self.reference["cases"][-3]
        for outcome in entry["endpoints"].values():
            outcome["error"]["message"] = outcome["error"]["message"].replace("sqlState", "missingState")
        self.assertFalse(compare.assess(entry)["passed"])

    def test_unrelated_sql_error_fails(self):
        entry = self.reference["cases"][-1]
        entry["endpoints"]["rust"]["error"]["message"] = "permission denied"
        self.assertFalse(compare.assess(entry)["passed"])

    def test_transport_or_timeout_never_expected(self):
        for message in ("SQL parse error: connection refused", "SQL parse error timeout", "SQL parse error: broken pipe"):
            entry = copy.deepcopy(self.reference["cases"][-3])
            entry["endpoints"]["rust"]["error"]["message"] = message
            self.assertFalse(compare.assess(entry)["passed"])

    def test_transport_exception_class_never_expected(self):
        entry = self.reference["cases"][-3]
        entry["endpoints"]["rust"]["error"]["type"] = "TTransportException"
        self.assertFalse(compare.assess(entry)["passed"])

    def test_wrong_negative_category_fails(self):
        entry = self.reference["cases"][-2]
        entry["endpoints"]["rust"]["error"]["message"] = "SQL parse error"
        self.assertFalse(compare.assess(entry)["passed"])

    def test_missing_type_metadata_fails(self):
        entry = self.reference["cases"][0]
        entry["endpoints"]["rust"]["column_types"] = []
        self.assertFalse(compare.assess(entry)["passed"])

    def test_multiset_multiplicity_and_order(self):
        a = {"status":"success", "rows":["a","a","b"], "column_types":["INT"]}
        b = {"status":"success", "rows":["b","a","a"], "column_types":["INT"]}
        self.assertTrue(compare.compare_outcomes(a,b,False)["values_equal"])
        self.assertFalse(compare.compare_outcomes(a,b,True)["values_equal"])
        b["rows"] = ["a","b","b"]
        self.assertFalse(compare.compare_outcomes(a,b,False)["values_equal"])

    def test_reference_sql_tampering_rejected(self):
        self.reference["cases"][0]["sql"] = "DROP DATABASE default CASCADE"
        with self.assertRaises(ValueError):
            compare.validate_reference(self.reference)

    def test_reference_prefix_tampering_rejected(self):
        self.reference["setup"]["hive"]["tables"][0] = "existing_business_table"
        with self.assertRaises(ValueError):
            compare.validate_reference(self.reference)

    def test_evidence_relocation_and_hashes(self):
        original = {"files":[{"path":"/private/fact/part-00000.tsv","sha256":"a","bytes":2},
                             {"path":"/private/dimension/part-00000.tsv","sha256":"b","bytes":3}]}
        local = copy.deepcopy(original)
        for item in local["files"]:
            item["path"] = item["path"].replace("/private", "/local")
        self.assertEqual(compare.file_evidence(original), compare.file_evidence(local))
        local["files"][0]["sha256"] = "changed"
        self.assertNotEqual(compare.file_evidence(original), compare.file_evidence(local))

if __name__ == "__main__":
    unittest.main()
