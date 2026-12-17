"""Time and compare identical SQL through HiveServer2 NOSASL endpoints.

Generate fixed TEXTFILE data with --data-dir EXISTING_DIR --generate-only.
Both servers must see the generated data at the same absolute local path.
Use --dataset MANIFEST to reuse it, or --data-dir to generate a fresh dataset.
The target reference setup is Apache Hive 4.2.1 with local MapReduce. Optional
--hive-init SQL runs only on the Hive connection before benchmark statements.
Elapsed time includes ExecuteStatement and fetching the complete result.
"""
import argparse
from collections import Counter
from datetime import datetime, timezone
from decimal import Decimal
import hashlib
import heapq
import importlib.metadata
import json
import math
import os
from pathlib import Path
import socket
import statistics
import sys
import tempfile
import time
import uuid


ROOT = Path(__file__).resolve().parents[1]
BUCKETS = 64
TOP_ROWS = 25


def require(condition, message):
    if not condition:
        raise ValueError(message)


def file_hash(path):
    digest = hashlib.sha256()
    with path.open("rb") as stream:
        for chunk in iter(lambda: stream.read(1024 * 1024), b""):
            digest.update(chunk)
    return digest.hexdigest()


def error_details(error):
    return {"type": type(error).__name__, "message": str(error),
            "timeout": isinstance(error, (TimeoutError, socket.timeout)) or
                       "timed out" in str(error).lower() or
                       "timeout" in str(error).lower() or
                       isinstance(getattr(error, "inner", None), (TimeoutError, socket.timeout))}


def expected_results(rows):
    total = 0
    filtered_count = 0
    filtered_sum = 0
    groups = {}
    top = []
    for item in range(rows):
        bucket = item % BUCKETS
        amount = (item * 37) % 1000 - 250
        total += amount
        if amount >= 500 and bucket < 16:
            filtered_count += 1
            filtered_sum += amount
        count, subtotal = groups.get(bucket, (0, 0))
        groups[bucket] = (count + 1, subtotal + amount)
        candidate = (amount, -item)
        if len(top) < TOP_ROWS:
            heapq.heappush(top, candidate)
        elif candidate > top[0]:
            heapq.heapreplace(top, candidate)
    return {
        "scan": [[rows, total]],
        "filter": [[filtered_count, filtered_sum if filtered_count else None]],
        "group": [[bucket, count, subtotal] for bucket, (count, subtotal) in sorted(groups.items())],
        "join": [[item, f"bucket_{item % BUCKETS:02d}"] for item in range(min(rows, 64))],
        "sort_limit": [[-negative_item, amount] for amount, negative_item in
                       sorted(top, key=lambda pair: (-pair[0], -pair[1]))],
    }


def generate_dataset(parent, rows):
    parent = parent.resolve(strict=True)
    require(parent.is_dir(), "--data-dir must name an existing directory")
    require(rows > 0, "--rows must be positive")
    directory = Path(tempfile.mkdtemp(prefix="hive-perf-", dir=parent))
    fact = directory / "fact"
    dimension = directory / "dimension"
    fact.mkdir()
    dimension.mkdir()
    with (fact / "part-00000.tsv").open("x", encoding="utf-8", newline="\n") as stream:
        for item in range(rows):
            stream.write(f"{item}\t{item % BUCKETS}\t{(item * 37) % 1000 - 250}\trow_{item}\n")
    with (dimension / "part-00000.tsv").open("x", encoding="utf-8", newline="\n") as stream:
        for bucket in range(BUCKETS):
            stream.write(f"{bucket}\tbucket_{bucket:02d}\n")
    manifest = {
        "format_version": 1, "generator": "hive-rust/tools/perf.py:v1",
        "rows": rows, "buckets": BUCKETS, "directory": str(directory),
        "files": [{"path": str(path), "bytes": path.stat().st_size, "sha256": file_hash(path)}
                  for path in (fact / "part-00000.tsv", dimension / "part-00000.tsv")],
        "expected": expected_results(rows),
    }
    path = directory / "manifest.json"
    with path.open("x", encoding="utf-8") as stream:
        json.dump(manifest, stream, ensure_ascii=False, indent=2)
        stream.write("\n")
    return path, manifest


def load_dataset(path):
    path = path.resolve(strict=True)
    manifest = json.loads(path.read_text(encoding="utf-8"))
    require(manifest.get("format_version") == 1, "unsupported dataset manifest")
    require(manifest.get("generator") == "hive-rust/tools/perf.py:v1", "unknown dataset generator")
    directory = Path(manifest["directory"])
    require(directory.is_absolute() and directory.resolve() == path.parent,
            "dataset directory must match the manifest's absolute location")
    require(manifest["buckets"] == BUCKETS, "unexpected dataset bucket count")
    require(type(manifest["rows"]) is int and manifest["rows"] > 0, "invalid dataset row count")
    expected_paths = {directory / "fact/part-00000.tsv", directory / "dimension/part-00000.tsv"}
    require({Path(item["path"]) for item in manifest["files"]} == expected_paths,
            "unexpected dataset files")
    for item in manifest["files"]:
        file = Path(item["path"])
        require(file.stat().st_size == item["bytes"] and file_hash(file) == item["sha256"],
                f"dataset size or hash mismatch for {file}")
    require(manifest["expected"] == expected_results(manifest["rows"]), "dataset expectation mismatch")
    return path, manifest


def sql_literal(value):
    return "'" + value.replace("\\", "\\\\").replace("'", "\\'") + "'"


def scenarios(fact, dimension):
    return [
        {"name": "scan", "ordered": False,
         "sql": f"SELECT COUNT(*), SUM(amount) FROM {fact}"},
        {"name": "filter", "ordered": False,
         "sql": f"SELECT COUNT(*), SUM(amount) FROM {fact} WHERE amount >= 500 AND bucket_id < 16"},
        {"name": "group", "ordered": False,
         "sql": f"SELECT bucket_id, COUNT(*), SUM(amount) FROM {fact} GROUP BY bucket_id"},
        {"name": "join", "ordered": False,
         "sql": f"SELECT f.item_id, d.bucket_label FROM {fact} f JOIN {dimension} d "
                "ON f.bucket_id = d.bucket_id WHERE f.item_id < 64"},
        {"name": "sort_limit", "ordered": True,
         "sql": f"SELECT item_id, amount FROM {fact} ORDER BY amount DESC, item_id ASC LIMIT {TOP_ROWS}"},
    ]


def split_sql(script):
    """Split initialization SQL while respecting quotes, escapes and comments."""
    statements = []
    current = []
    quote = None
    index = 0
    while index < len(script):
        character = script[index]
        if quote:
            current.append(character)
            if character == "\\" and index + 1 < len(script):
                index += 1
                current.append(script[index])
            elif character == quote:
                if index + 1 < len(script) and script[index + 1] == quote:
                    index += 1
                    current.append(script[index])
                else:
                    quote = None
        elif script.startswith("--", index):
            newline = script.find("\n", index + 2)
            index = len(script) if newline == -1 else newline
            current.append(" ")
            continue
        elif script.startswith("/*", index):
            end = script.find("*/", index + 2)
            require(end != -1, "unterminated comment in --hive-init")
            index = end + 2
            current.append(" ")
            continue
        elif character in "'\"`":
            quote = character
            current.append(character)
        elif character == ";":
            statement = "".join(current).strip()
            if statement:
                statements.append(statement)
            current = []
        else:
            current.append(character)
        index += 1
    require(quote is None, "unterminated quote in --hive-init")
    if "".join(current).strip():
        statements.append("".join(current).strip())
    return statements


def canonical_cell(value):
    if value is None:
        return ["null"]
    if isinstance(value, bool):
        return ["boolean", value]
    if isinstance(value, (int, float, Decimal)):
        if isinstance(value, float):
            require(math.isfinite(value), "non-finite numeric result")
        number = Decimal(str(value))
        require(number.is_finite(), "non-finite numeric result")
        # Avoid Decimal.normalize(): its active precision may round large ints.
        normalized = format(number, "f")
        if "." in normalized:
            normalized = normalized.rstrip("0").rstrip(".")
        return ["number", "0" if number == 0 else normalized]
    if isinstance(value, str):
        return ["string", value]
    if isinstance(value, bytes):
        return ["binary", value.hex()]
    raise ValueError(f"unsupported result type {type(value).__name__}")


def canonical_rows(rows):
    return [json.dumps([canonical_cell(value) for value in row], ensure_ascii=True,
                       separators=(",", ":")) for row in rows]


def compare(actual, expected, ordered):
    actual_rows = canonical_rows(actual)
    expected_rows = canonical_rows(expected)
    equal = actual_rows == expected_rows if ordered else Counter(actual_rows) == Counter(expected_rows)
    return equal, actual_rows


def checksum(rows, ordered):
    values = rows if ordered else sorted(rows)
    return hashlib.sha256(json.dumps(values, separators=(",", ":")).encode()).hexdigest()


def client_dependencies():
    local = ROOT / "target/clients"
    if local.is_dir():
        sys.path.insert(0, str(local))
    from pyhive import hive
    from thrift.transport import TSocket, TTransport

    class DeadlineSocket(TSocket.TSocket):
        def __init__(self, host, port, timeout):
            super().__init__(host, port)
            self.deadline = None
            self.setTimeout(int(timeout * 1000))

        def remaining(self):
            if self.deadline is not None:
                remaining = self.deadline - time.monotonic()
                if remaining <= 0:
                    raise TimeoutError("benchmark statement deadline exceeded")
                if self.handle is not None:
                    self.handle.settimeout(remaining)

        def read(self, size):
            self.remaining()
            return super().read(size)

        def write(self, buffer):
            self.remaining()
            return super().write(buffer)

    return hive, TTransport, DeadlineSocket


class Endpoint:
    def __init__(self, name, host, port, timeout, initialization, dependencies):
        self.name = name
        self.host = host
        self.port = port
        self.timeout = timeout
        self.initialization = initialization
        self.dependencies = dependencies
        self.connection = None
        self.socket = None
        self.created = []

    def connect(self):
        if self.connection is not None:
            return
        hive, transport, socket_type = self.dependencies
        self.socket = socket_type(self.host, self.port, self.timeout)
        buffered = transport.TBufferedTransport(self.socket)
        try:
            self.connection = hive.Connection(thrift_transport=buffered, username="hive-perf", database="default")
            for statement in self.initialization:
                self.query(statement, fetch=False)
        except Exception:
            self.disconnect()
            raise

    def disconnect(self):
        if self.socket is not None:
            self.socket.close()
        self.connection = None
        self.socket = None

    def query(self, sql, fetch=True):
        self.connect()
        self.socket.deadline = time.monotonic() + self.timeout
        cursor = self.connection.cursor()
        cursor.arraysize = 1000
        try:
            started = time.perf_counter_ns()
            cursor.execute(sql)
            rows = cursor.fetchall() if fetch else []
            elapsed = (time.perf_counter_ns() - started) / 1_000_000_000
            cursor.close()
            return rows, elapsed
        except Exception:
            self.disconnect()
            raise
        finally:
            if self.socket is not None:
                self.socket.deadline = None
                self.socket.setTimeout(int(self.timeout * 1000))

    def cleanup(self):
        result = []
        for table in reversed(self.created):
            try:
                self.query(f"DROP TABLE {table}", fetch=False)
                result.append({"table": table, "status": "dropped"})
            except Exception as error:
                result.append({"table": table, "status": "error", "error": error_details(error)})
        if self.connection is not None:
            try:
                self.connection.close()
            except Exception as error:
                result.append({"status": "session_close_error", "error": error_details(error)})
        self.disconnect()
        return result


def prepare(endpoint, dataset, fact_name, dimension_name):
    directory = Path(dataset["directory"])
    for name, columns, subdirectory in [
        (fact_name, "item_id BIGINT, bucket_id INT, amount BIGINT, payload STRING", "fact"),
        (dimension_name, "bucket_id INT, bucket_label STRING", "dimension"),
    ]:
        local = directory / subdirectory
        # Windows Rust self-tests use native absolute paths. On the reference
        # Linux host, file: URLs select the shared local filesystem explicitly.
        location = local.as_posix() if os.name == "nt" else local.as_uri()
        sql = (f"CREATE EXTERNAL TABLE {name} ({columns}) "
               "ROW FORMAT DELIMITED FIELDS TERMINATED BY '\\t' STORED AS TEXTFILE "
               f"LOCATION {sql_literal(location)} "
               "TBLPROPERTIES ('external.table.purge'='false', 'transactional'='false')")
        endpoint.query(sql, fetch=False)
        endpoint.created.append(name)


def percentile(values, proportion):
    ordered = sorted(values)
    position = (len(ordered) - 1) * proportion
    lower = math.floor(position)
    upper = math.ceil(position)
    return ordered[lower] + (ordered[upper] - ordered[lower]) * (position - lower)


def summarize(report, endpoint_names, cases, rounds):
    summaries = {}
    for case in cases:
        name = case["name"]
        summaries[name] = {}
        for endpoint in endpoint_names:
            trials = [trial for trial in report["trials"] if trial["case"] == name and
                      trial["endpoint"] == endpoint and trial["phase"] == "measured"]
            durations = [trial["seconds"] for trial in trials if trial["status"] == "ok"]
            summary = {"valid_rounds": len(durations), "requested_rounds": rounds}
            if durations:
                summary.update(min_seconds=min(durations), median_seconds=statistics.median(durations),
                               mean_seconds=statistics.mean(durations), p95_seconds=percentile(durations, 0.95),
                               max_seconds=max(durations))
            summaries[name][endpoint] = summary
        relevant = [trial for trial in report["trials"] if trial["case"] == name]
        paired = [pair for pair in report["comparisons"] if pair["case"] == name]
        complete = all(summaries[name][endpoint]["valid_rounds"] == rounds for endpoint in endpoint_names)
        if len(endpoint_names) == 2 and complete and all(trial["status"] == "ok" for trial in relevant) and all(
                pair["equal"] for pair in paired):
            rust_seconds = summaries[name]["rust"]["median_seconds"]
            if rust_seconds > 0:
                summaries[name]["hive_over_rust_median_ratio"] = summaries[name]["hive"]["median_seconds"] / rust_seconds
    return summaries


def run_benchmark(args, dataset, report, save):
    dependencies = client_dependencies()
    initialization = []
    if args.hive_init:
        initialization = split_sql(args.hive_init.read_text(encoding="utf-8-sig"))
        report["hive_initialization"] = {"path": str(args.hive_init.resolve()),
                                          "sha256": file_hash(args.hive_init), "statements": len(initialization)}
    endpoints = []
    if not args.rust_only:
        endpoints.append(Endpoint("hive", args.hive_host or args.host, args.hive_port,
                                  args.timeout, initialization, dependencies))
    endpoints.append(Endpoint("rust", args.rust_host or args.host, args.rust_port,
                              args.timeout, [], dependencies))
    prefix = "hperf_" + uuid.uuid4().hex
    fact, dimension = prefix + "_fact", prefix + "_dim"
    cases = scenarios(fact, dimension)
    report.update(cases=cases, endpoints=[{"name": endpoint.name, "host": endpoint.host,
                   "port": endpoint.port} for endpoint in endpoints], setup=[], trials=[], comparisons=[], cleanup={})
    available = []
    try:
        for endpoint in endpoints:
            try:
                prepare(endpoint, dataset, fact, dimension)
                available.append(endpoint)
                report["setup"].append({"endpoint": endpoint.name, "status": "ok",
                                         "tables": endpoint.created.copy()})
            except Exception as error:
                report["setup"].append({"endpoint": endpoint.name, "status": "error", "error": error_details(error)})
            save()
        for phase, repetitions, offset in [("warmup", args.warmups, 0), ("measured", args.rounds, args.warmups)]:
            for iteration in range(repetitions):
                case_order = cases if iteration % 2 == 0 else list(reversed(cases))
                for case_index, case in enumerate(case_order):
                    ordered_endpoints = available if (iteration + offset + case_index) % 2 == 0 else list(reversed(available))
                    results = {}
                    for endpoint in ordered_endpoints:
                        trial = {"case": case["name"], "phase": phase, "round": iteration + 1,
                                 "endpoint": endpoint.name, "execution_order": len(report["trials"]) + 1}
                        started = time.perf_counter()
                        try:
                            rows, elapsed = endpoint.query(case["sql"])
                            equal, normalized = compare(rows, dataset["expected"][case["name"]], case["ordered"])
                            trial.update(status="ok" if equal else "mismatch", seconds=elapsed,
                                         row_count=len(rows), result_sha256=checksum(normalized, case["ordered"]),
                                         expected_match=equal)
                            if not equal:
                                trial["actual_sample"] = [list(row) for row in rows[:10]]
                                trial["expected_sample"] = dataset["expected"][case["name"]][:10]
                            results[endpoint.name] = normalized
                        except Exception as error:
                            trial.update(status="error", elapsed_before_error_seconds=time.perf_counter() - started,
                                         error=error_details(error))
                        report["trials"].append(trial)
                        save()
                    if "hive" in results and "rust" in results:
                        equal = results["hive"] == results["rust"] if case["ordered"] else Counter(results["hive"]) == Counter(results["rust"])
                        report["comparisons"].append({"case": case["name"], "phase": phase,
                                                       "round": iteration + 1, "equal": equal})
                        save()
    finally:
        for endpoint in endpoints:
            report["cleanup"][endpoint.name] = endpoint.cleanup()
            save()
    report["statistics"] = summarize(report, [endpoint.name for endpoint in endpoints], cases, args.rounds)
    cleanup_ok = all(item["status"] == "dropped" for entries in report["cleanup"].values() for item in entries)
    report["status"] = "passed" if len(available) == len(endpoints) and cleanup_ok and all(
        trial["status"] == "ok" for trial in report["trials"]) and all(
        pair["equal"] for pair in report["comparisons"]) else "failed"


def main():
    parser = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    inputs = parser.add_mutually_exclusive_group(required=True)
    inputs.add_argument("--data-dir", type=Path, help="existing directory in which to create a fresh owned dataset")
    inputs.add_argument("--dataset", type=Path, help="reuse an existing generated manifest after verifying its hashes")
    parser.add_argument("--generate-only", action="store_true")
    parser.add_argument("--rows", type=int, default=10000, help="fact rows when generating a dataset (default 10000)")
    parser.add_argument("--host", default="127.0.0.1", help="default host for both NOSASL endpoints")
    parser.add_argument("--hive-host", help="override the reference Hive endpoint host")
    parser.add_argument("--rust-host", help="override the Rust endpoint host")
    parser.add_argument("--hive-port", type=int, default=10000)
    parser.add_argument("--rust-port", type=int, default=10001)
    parser.add_argument("--rounds", type=int, default=3)
    parser.add_argument("--warmups", type=int, default=2)
    parser.add_argument("--timeout", type=float, default=60, help="end-to-end statement deadline in seconds")
    parser.add_argument("--output", type=Path, help="new report file, existing files are rejected")
    parser.add_argument("--hive-init", type=Path, help="SQL file applied only to reference Hive connections")
    parser.add_argument("--rust-only", action="store_true", help="self-check Rust against expected results without a reference timing ratio")
    args = parser.parse_args()
    require(args.rounds > 0 and args.warmups >= 0, "rounds must be positive and warmups nonnegative")
    require(math.isfinite(args.timeout) and args.timeout > 0, "timeout must be finite and positive")
    require(0 < args.hive_port <= 65535 and 0 < args.rust_port <= 65535, "ports must be 1..65535")
    if args.output:
        # Reserve an explicitly requested new report before creating dataset files.
        stream = args.output.open("x", encoding="utf-8")
        output = args.output.resolve()
    else:
        descriptor, path = tempfile.mkstemp(prefix="hive-perf-report-", suffix=".json")
        stream = os.fdopen(descriptor, "w", encoding="utf-8")
        output = Path(path)
    report = {"format_version": 1, "status": "running", "target_hive_version": "4.2.1",
              "mode": "rust_only" if args.rust_only else "paired_hs2", "time_scope": "execute_and_fetch_all",
              "started_utc": datetime.now(timezone.utc).isoformat(), "rounds": args.rounds,
              "warmups": args.warmups, "statement_timeout_seconds": args.timeout,
              "reference_setup": "operator-provided HiveServer2 endpoint",
              "hive_init_provided": args.hive_init is not None}

    def save():
        stream.seek(0)
        json.dump(report, stream, ensure_ascii=False, indent=2, default=str)
        stream.write("\n")
        stream.truncate()
        stream.flush()

    exit_code = 1
    try:
        save()
        manifest_path, dataset = load_dataset(args.dataset) if args.dataset else generate_dataset(args.data_dir, args.rows)
        report["dataset"] = {"manifest": str(manifest_path), "manifest_sha256": file_hash(manifest_path),
                             "rows": dataset["rows"], "files": dataset["files"]}
        save()
        if args.generate_only:
            report["mode"] = "dataset_generation"
            report["status"] = "generated"
        else:
            run_benchmark(args, dataset, report, save)
            report["client_versions"] = {name: importlib.metadata.version(name) for name in ("PyHive", "thrift")}
        exit_code = 0 if report["status"] in ("passed", "generated") else 1
    except Exception as error:
        report.update(status="failed", error=error_details(error))
    finally:
        report["finished_utc"] = datetime.now(timezone.utc).isoformat()
        save()
        stream.close()
    print(json.dumps({"status": report["status"], "report": str(output),
                      "dataset": report.get("dataset", {}).get("manifest")}, ensure_ascii=False))
    return exit_code


if __name__ == "__main__":
    sys.exit(main())
