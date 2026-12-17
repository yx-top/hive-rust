#!/usr/bin/env python3
"""Compare SQL semantics through independent PyHive NOSASL clients, without timings.

Reuse a tools/perf.py dataset visible at the same absolute path to both servers:
  python tools/compare-sql.py --dataset manifest.json --output comparison.json \
      --hive-port 10000 --rust-port 10001
Offline strict review (no client dependencies or network):
  python tools/compare-sql.py --review saved.json --output strict-review.json
Local Rust replay, retaining saved Hive outcomes and validating relocated bytes:
  python tools/compare-sql.py --reference saved.json --dataset manifest.json \
      --dataset-proof pilot.json --rust-port 10001 --output replay.json
Only randomly named EXTERNAL tables are created/dropped; data is never removed.
An exit code of 1 means differences, unexpected outcomes, or an incomplete run.
"""
import argparse
import copy
import ipaddress
from collections import Counter
from datetime import datetime, timezone
import importlib.metadata
import json
import math
from pathlib import Path
import re
import socket
import sys
import time
import uuid

import perf


MAX_ROWS = 128
MAX_ERROR = 1200


def error_details(error, redactions=()):
    message = str(error)
    for value in sorted((str(value) for value in redactions if value), key=len, reverse=True):
        message = message.replace(value, "<redacted>")
    message = re.sub(r"(?i)(password|passwd|secret|token|authorization)(\s*[=:]\s*)[^\s,;)}]+",
                     r"\1\2<redacted>", message)
    message = re.sub(r"\b[a-zA-Z][a-zA-Z0-9+.-]*://[^\s'\"<>]+", "<uri>", message)
    message = re.sub(r"[A-Za-z]:[\\/][^\s'\"<>]+|(?<![\w/])/(?:[\w.-]+/)+[\w.-]*", "<path>", message)
    message = re.sub(r"\b(?:\d{1,3}\.){3}\d{1,3}(?::\d+)?\b", "<address>", message)
    message = re.sub(r"[\x00-\x08\x0b-\x1f\x7f]", "?", message)
    return {"type": type(error).__name__, "message": message[:MAX_ERROR],
            "truncated": len(message) > MAX_ERROR,
            "timeout": isinstance(error, (TimeoutError, socket.timeout)) or "timeout" in message.lower()
            or "timed out" in message.lower()}


def cases(fact, dimension):
    values = [
        ("constants", "SELECT 1, -2, 'hello'"),
        ("null", "SELECT NULL, CAST(NULL AS INT), CAST(NULL AS STRING)"),
        ("booleans", "SELECT TRUE, FALSE, NOT TRUE"),
        ("precedence", "SELECT 2 + 3 * 4, (2 + 3) * 4"),
        ("division", "SELECT 7 / 2, 1.0 / 0.0"),
        ("modulo", "SELECT 7 % 3, -7 % 3"),
        ("unary", "SELECT -(-3), +4"),
        ("cast_integer", "SELECT CAST('42' AS INT), CAST(3.9 AS BIGINT)"),
        ("cast_invalid", "SELECT CAST('invalid' AS INT), CAST('' AS DOUBLE)"),
        ("cast_double", "SELECT CAST('2.5' AS DOUBLE), CAST(3 AS FLOAT)"),
        ("cast_string", "SELECT CAST(42 AS STRING), CAST(TRUE AS STRING)"),
        ("cast_boolean", "SELECT CAST(0 AS BOOLEAN), CAST(2 AS BOOLEAN)"),
        ("case_conversion", "SELECT LOWER('AbC'), UPPER('xYz')"),
        ("string_length_concat", "SELECT LENGTH('abc'), CONCAT('a', 'b')"),
        ("substring", "SELECT SUBSTR('abcdef', 2, 3)"),
        ("trim", "SELECT TRIM('  a  ')"),
        ("coalesce", "SELECT COALESCE(NULL, 4), COALESCE(NULL, NULL)"),
        ("numeric_functions", "SELECT ABS(-5), ROUND(2.25, 1)"),
        ("null_arithmetic", "SELECT 1 + CAST(NULL AS INT), CONCAT('a', CAST(NULL AS STRING))"),
        ("three_valued_logic", "SELECT TRUE AND CAST(NULL AS BOOLEAN), FALSE AND CAST(NULL AS BOOLEAN), TRUE OR CAST(NULL AS BOOLEAN)"),
        ("distinct", f"SELECT DISTINCT bucket_id FROM {fact} WHERE item_id < 64"),
        ("where", f"SELECT item_id, amount FROM {fact} WHERE item_id < 8 AND (bucket_id = 1 OR amount < 0) ORDER BY item_id"),
        ("group_count", f"SELECT bucket_id, COUNT(*), SUM(amount) FROM {fact} WHERE item_id < 128 GROUP BY bucket_id"),
        ("count_distinct", f"SELECT COUNT(DISTINCT bucket_id), COUNT(amount) FROM {fact}"),
        ("having", f"SELECT bucket_id, COUNT(*) AS n FROM {fact} WHERE item_id < 128 GROUP BY bucket_id HAVING COUNT(*) > 1"),
        ("join", f"SELECT f.item_id, d.bucket_label FROM {fact} f JOIN {dimension} d ON f.bucket_id = d.bucket_id WHERE f.item_id < 8 ORDER BY f.item_id"),
        ("left_join", f"SELECT f.item_id, d.bucket_label FROM {fact} f LEFT JOIN {dimension} d ON f.item_id = d.bucket_id WHERE f.item_id < 68 AND f.item_id >= 62 ORDER BY f.item_id"),
        ("subquery", f"SELECT q.item_id, q.amount FROM (SELECT item_id, amount FROM {fact} WHERE item_id < 5) q ORDER BY q.item_id"),
        ("empty_aggregate", f"SELECT COUNT(*), SUM(amount), MIN(amount), MAX(amount), AVG(amount) FROM {fact} WHERE item_id < 0"),
        ("ordering_limit", f"SELECT item_id, amount FROM {fact} ORDER BY amount DESC, item_id ASC LIMIT 5"),
    ]
    result = [{"name": name, "sql": sql, "expected": "success", "ordered": "ORDER BY" in sql or "FROM" not in sql}
              for name, sql in values]
    for name, sql in [
        ("invalid_syntax", "SELECT 1 +"),
        ("unknown_column", f"SELECT definitely_missing_column FROM {fact}"),
        ("unknown_function", "SELECT definitely_missing_function(1)"),
    ]:
        result.append({"name": name, "sql": sql, "expected": "error", "ordered": False})
    return result


class Endpoint:
    def __init__(self, name, host, port, timeout, dependencies, initialization):
        self.name, self.host, self.port = name, host, port
        self.timeout, self.dependencies, self.initialization = timeout, dependencies, initialization
        self.connection = self.socket = None
        self.created = []

    def disconnect(self):
        if self.socket is not None:
            self.socket.close()
        self.connection = self.socket = None

    def connect(self):
        if self.connection is not None:
            return
        hive, transport, socket_type = self.dependencies
        self.socket = socket_type(self.host, self.port, self.timeout)
        self.socket.deadline = time.monotonic() + self.timeout
        try:
            self.connection = hive.Connection(thrift_transport=transport.TBufferedTransport(self.socket),
                                              username="hive-sql-compare", database="default")
            for statement in self.initialization:
                self.query(statement, fetch=False)
        except Exception:
            self.disconnect()
            raise

    def query(self, sql, fetch=True):
        self.connect()
        self.socket.deadline = time.monotonic() + self.timeout
        cursor = None
        try:
            cursor = self.connection.cursor()
            cursor.execute(sql)
            if not fetch:
                return [], []
            rows = cursor.fetchmany(MAX_ROWS + 1)
            if len(rows) > MAX_ROWS:
                raise ValueError("comparison result exceeds bounded row limit")
            for row in rows:
                for value in row:
                    if isinstance(value, (str, bytes)) and len(value) > 4096:
                        raise ValueError("comparison cell exceeds bounded size limit")
            types = [str(column[1])[:128] for column in (cursor.description or [])]
            return rows, types
        except Exception:
            self.disconnect()
            raise
        finally:
            if self.connection is not None:
                try:
                    if cursor is not None:
                        cursor.close()
                except Exception:
                    self.disconnect()
                if self.socket is not None:
                    self.socket.deadline = None
                    self.socket.setTimeout(int(self.timeout * 1000))


SQL_ERROR_TYPES = {"OperationalError", "ProgrammingError", "DataError", "NotSupportedError"}
ERROR_PATTERNS = {
    "invalid_syntax": {"hive": r"ParseException", "rust": r"SQL parse error"},
    "unknown_column": {"hive": r"Invalid table alias or column reference|Invalid column reference", "rust": r"unknown column"},
    "unknown_function": {"hive": r"Invalid function", "rust": r"unsupported scalar function|unknown function"},
}


def sql_error_category(detail, endpoint, name):
    message = detail.get("message", "")
    if detail.get("timeout") or re.search(r"(?i)timed? ?out|timeout|connection refused|connection reset|broken pipe|could not connect|transport exception|end of file", message):
        return None
    if detail.get("type") not in SQL_ERROR_TYPES:
        return None
    pattern = ERROR_PATTERNS.get(name, {}).get(endpoint)
    return name if pattern and re.search(pattern, message, re.I) else None


def assess(entry):
    for endpoint, outcome in entry["endpoints"].items():
        category = sql_error_category(outcome.get("error", {}), endpoint, entry["name"])
        outcome["error_category"] = category
        outcome["expected_match"] = (outcome["status"] == "success" if entry["expected"] == "success"
                                     else outcome["status"] == "error" and category == entry["name"])
    pair = compare_outcomes(entry["endpoints"]["hive"], entry["endpoints"]["rust"], entry["ordered"])
    entry["comparison"] = pair
    entry["passed"] = all(v["expected_match"] for v in entry["endpoints"].values()) and pair["same_outcome"] and (
        pair["values_equal"] is True and pair["types_equal"] is True if entry["expected"] == "success"
        else pair["error_categories_equal"] is True and pair["sqlstates_equal"] is True)
    return entry


def summarize(report):
    report["summary"] = {"total": len(report["cases"]), "passed": sum(c["passed"] for c in report["cases"]),
                         "type_differences": sum(c["comparison"]["types_equal"] is False for c in report["cases"])}
    cleanup_ok = all(item["status"] == "dropped" for items in report.get("cleanup", {}).values() for item in items)
    setup_ok = all(value.get("status") == "success" for value in report.get("setup", {}).values())
    report["status"] = "passed" if report["cases"] and all(c["passed"] for c in report["cases"]) and cleanup_ok and setup_ok else "differences"
    report["sqlstate_limitation"] = "SQL error categories are checked independently for each endpoint. The three negative cases require identical, present SQLState values as well as matching endpoint-specific SQL error categories; HY000 and 42000 are incompatible."


def validate_reference(reference):
    tables = reference["setup"]["hive"]["tables"]
    if len(tables) != 2 or not all(re.fullmatch(r"hcmp_[a-f0-9]{32}_(fact|dim)", t) for t in tables):
        raise ValueError("invalid saved reference table identities")
    if reference["setup"]["hive"].get("status") != "success":
        raise ValueError("reference Hive setup did not succeed")
    expected = cases(*tables)
    if len(reference["cases"]) != len(expected):
        raise ValueError("saved reference case count differs")
    for actual, wanted in zip(reference["cases"], expected):
        if any(actual.get(k) != wanted[k] for k in ("name", "sql", "expected", "ordered")):
            raise ValueError("saved reference SQL differs from the supported suite")


def file_evidence(dataset):
    result = []
    for item in dataset["files"]:
        path = Path(item["path"])
        role = path.parent.name
        if role not in ("fact", "dimension") or path.name != "part-00000.tsv":
            raise ValueError("unexpected dataset evidence file")
        result.append({"role": role, "bytes": item["bytes"], "sha256": item["sha256"]})
    if len(result) != 2 or len({r["role"] for r in result}) != 2:
        raise ValueError("incomplete dataset evidence")
    return sorted(result, key=lambda item: item["role"])


def offline_review(reference, report):
    validate_reference(reference)
    for key in ("cases", "setup", "cleanup", "dataset", "external_files_preserved"):
        report[key] = copy.deepcopy(reference.get(key))
    for entry in report["cases"]:
        assess(entry)
    summarize(report)
    report["mode"] = "offline_strict_review"
    report["verification_scope"] = "Rejudges saved evidence only; no SQL executed and no files rehashed."


def error_state(outcome):
    match = re.search(r"sqlState=['\"]([A-Z0-9]{5})['\"]", outcome.get("error", {}).get("message", ""))
    return match.group(1) if match else None


def compare_outcomes(hive, rust, ordered):
    if hive["status"] != "success" or rust["status"] != "success":
        return {"same_outcome": hive["status"] == rust["status"], "values_equal": None,
                "types_equal": None, "error_categories_equal": bool(hive.get("error_category")) and hive.get("error_category") == rust.get("error_category"),
                "sqlstates_equal": error_state(hive) == error_state(rust) if error_state(hive) and error_state(rust) else None,
                "note": "Endpoint-specific SQL error categories and identical present SQLState values required."}
    left, right = hive["rows"], rust["rows"]
    a, b = Counter(left), Counter(right)
    return {"same_outcome": True, "values_equal": left == right if ordered else a == b,
            "types_equal": bool(hive.get("column_types")) and hive.get("column_types") == rust.get("column_types"),
            "only_hive": list((a - b).elements())[:8], "only_rust": list((b - a).elements())[:8],
            "first_order_difference": next((index for index, pair in enumerate(zip(left, right))
                                             if pair[0] != pair[1]), None) if ordered else None}


def run(args, report, dataset, save):
    dependencies = perf.client_dependencies()
    initialization = perf.split_sql(args.hive_init.read_text(encoding="utf-8-sig")) if args.hive_init else []
    endpoints = [Endpoint("hive", args.hive_host or args.host, args.hive_port, args.timeout, dependencies, initialization),
                 Endpoint("rust", args.rust_host or args.host, args.rust_port, args.timeout, dependencies, [])]
    reference = getattr(args, "reference_data", None)
    if reference:
        endpoints = endpoints[1:]
    prefix = "hcmp_" + uuid.uuid4().hex
    fact, dimension = prefix + "_fact", prefix + "_dim"
    report.update(cases=[], setup={}, cleanup={})
    redactions = [dataset["directory"], args.host, args.hive_host, args.rust_host]
    ready = set()
    try:
        for endpoint in endpoints:
            try:
                # This helper only creates EXTERNAL tables with purge=false.
                endpoint.created = [fact, dimension]  # cleanup even if CREATE response is lost
                perf.prepare(endpoint, dataset, fact, dimension)
                endpoint.created = list(dict.fromkeys(endpoint.created))
                ready.add(endpoint.name)
                report["setup"][endpoint.name] = {"status": "success", "tables": endpoint.created.copy()}
            except Exception as error:
                report["setup"][endpoint.name] = {"status": "error", "error": error_details(error, redactions)}
            save()
        for index, case in enumerate(cases(fact, dimension)):
            entry = dict(case, endpoints={})
            if reference:
                entry["endpoints"]["hive"] = copy.deepcopy(reference["cases"][index]["endpoints"]["hive"])
                entry["reference_sql"] = reference["cases"][index]["sql"]
            for endpoint in endpoints:
                if endpoint.name not in ready:
                    outcome = {"status": "skipped", "expected_match": False, "reason": "endpoint setup failed"}
                else:
                    try:
                        rows, types = endpoint.query(case["sql"])
                        outcome = {"status": "success", "expected_match": case["expected"] == "success",
                                   "row_count": len(rows), "rows": perf.canonical_rows(rows), "column_types": types}
                    except Exception as error:
                        detail = error_details(error, redactions)
                        # Transport failures/timeouts are never expected SQL errors.
                        sql_error = type(error).__name__ in ("OperationalError", "ProgrammingError", "DataError", "NotSupportedError") and not detail["timeout"]
                        outcome = {"status": "error" if sql_error else "client_error",
                                   "expected_match": case["expected"] == "error" and sql_error, "error": detail}
                entry["endpoints"][endpoint.name] = outcome
            assess(entry)
            report["cases"].append(entry)
            save()
    finally:
        for endpoint in endpoints:
            cleanup = []
            for table in reversed(endpoint.created):
                try:
                    endpoint.query(f"DROP TABLE IF EXISTS {table}", fetch=False)
                    cleanup.append({"table": table, "status": "dropped"})
                except Exception as error:
                    cleanup.append({"table": table, "status": "error", "error": error_details(error, redactions)})
            if endpoint.connection is not None:
                try:
                    endpoint.connection.close()
                except Exception as error:
                    cleanup.append({"status": "session_close_error", "error": error_details(error, redactions)})
            endpoint.disconnect()
            report["cleanup"][endpoint.name] = cleanup
            save()
    # Re-read hashes after DROP to verify the external files survived untouched.
    after_path, after_dataset = perf.load_dataset(args.dataset)
    if perf.file_hash(after_path) != report["dataset"]["manifest_sha256"] or file_evidence(after_dataset) != report["dataset"]["files"]:
        raise ValueError("dataset or manifest changed during comparison")
    report["external_files_preserved"] = True
    summarize(report)
    if len(ready) != len(endpoints):
        report["status"] = "differences"
    if reference and not report["dataset"]["reference_content_verified"] and report["status"] == "passed":
        report["status"] = "unverified_dataset"


def main():
    parser = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    parser.add_argument("--dataset", type=Path)
    mode = parser.add_mutually_exclusive_group()
    mode.add_argument("--review", type=Path, help="offline strict review of a saved report")
    mode.add_argument("--reference", type=Path, help="replay known suite on local Rust only, using saved Hive results")
    parser.add_argument("--dataset-proof", type=Path, help="saved perf report binding original manifest hash to file hashes")
    parser.add_argument("--allow-relocated-dataset", action="store_true", help="permit a different manifest hash; cannot certify original dataset provenance")
    parser.add_argument("--output", required=True, type=Path, help="new JSON report; existing files rejected")
    parser.add_argument("--host", default="127.0.0.1")
    parser.add_argument("--hive-host")
    parser.add_argument("--rust-host")
    parser.add_argument("--hive-port", type=int, default=10000)
    parser.add_argument("--rust-port", type=int, default=10001)
    parser.add_argument("--timeout", type=float, default=60)
    parser.add_argument("--hive-init", type=Path, help="reference-only initialization SQL, reapplied on reconnect")
    args = parser.parse_args()
    if not math.isfinite(args.timeout) or args.timeout <= 0 or not all(0 < port <= 65535 for port in (args.hive_port, args.rust_port)):
        parser.error("timeout must be finite/positive and ports must be 1..65535")
    if not args.review and not args.dataset:
        parser.error("--dataset required except for --review")
    if args.reference:
        try:
            local = ipaddress.ip_address(args.rust_host or args.host).is_loopback
        except ValueError:
            local = False
        if not local:
            parser.error("reference replay is limited to numeric loopback addresses")
    report = {"format_version": 2, "mode": "sql_semantic_comparison", "target_hive_version": "4.2.1",
              "status": "running", "started_utc": datetime.now(timezone.utc).isoformat(),
              "row_encoding": "Each row is JSON text of [type,value] cells; numeric values are exact normalized decimal strings.",
              "type_comparison": "Exact PyHive column type equality is required; value equality normalizes numeric widths.",
              "statement_timeout_seconds": args.timeout}
    with args.output.open("x", encoding="utf-8") as stream:
        def save():
            stream.seek(0)
            json.dump(report, stream, ensure_ascii=False, indent=2)
            stream.write("\n")
            stream.truncate()
            stream.flush()
        try:
            save()
            if args.review:
                report["source_report_sha256"] = perf.file_hash(args.review)
                offline_review(json.loads(args.review.read_text(encoding="utf-8-sig")), report)
            else:
                path, dataset = perf.load_dataset(args.dataset)
                report["dataset"] = {"manifest_sha256": perf.file_hash(path), "rows": dataset["rows"], "files": file_evidence(dataset)}
                if args.reference:
                    args.reference_data = json.loads(args.reference.read_text(encoding="utf-8-sig"))
                    validate_reference(args.reference_data)
                    report["source_report_sha256"] = perf.file_hash(args.reference)
                    same = perf.file_hash(path) == args.reference_data["dataset"]["manifest_sha256"]
                    if args.dataset_proof:
                        proof = json.loads(args.dataset_proof.read_text(encoding="utf-8-sig"))
                        if proof["dataset"]["manifest_sha256"] != args.reference_data["dataset"]["manifest_sha256"] or file_evidence(proof["dataset"]) != file_evidence(dataset):
                            raise ValueError("dataset proof does not bind reference manifest and local file hashes")
                        same = True
                        report["dataset_proof"] = {"sha256": perf.file_hash(args.dataset_proof), "files": file_evidence(proof["dataset"]), "reference_manifest_sha256": proof["dataset"]["manifest_sha256"]}
                    if dataset["rows"] != args.reference_data["dataset"]["rows"] or (not same and not args.allow_relocated_dataset):
                        raise ValueError("reference dataset mismatch; relocation requires explicit acknowledgement")
                    report["dataset"]["reference_content_verified"] = same
                    report["dataset"]["reference_manifest_identical"] = perf.file_hash(path) == args.reference_data["dataset"]["manifest_sha256"]
                    report["mode"] = "local_rust_saved_hive_replay"
                    report["dataset_limitation"] = "Local files and manifest are hashed before/after execution. Matching reference manifest or explicit dataset proof binds original content; relocation alone cannot establish original reference file hashes."
                run(args, report, dataset, save)
            if not args.review:
                report["client_versions"] = {name: importlib.metadata.version(name) for name in ("PyHive", "thrift")}
        except Exception as error:
            report.update(status="failed", error=error_details(error, [args.dataset, args.host, args.hive_host, args.rust_host]))
        finally:
            report["finished_utc"] = datetime.now(timezone.utc).isoformat()
            save()
    print(json.dumps({"status": report["status"], "report": str(args.output.resolve()), "summary": report.get("summary")}, ensure_ascii=False))
    return 0 if report["status"] == "passed" else 1


if __name__ == "__main__":
    sys.exit(main())
