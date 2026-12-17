"""Independent standard-library Rust HS2 performance recheck on Linux/non-root.

Requires adjacent linux-e2e.py and perf.py, plus the historical report at
../compat/4.2.1/perf-1000000.json (override with --history). No packages, secrets,
remote endpoints or Apache Hive processes are used. JSON is written to stdout.
This independent client rechecks a later Rust build, not the original paired
PyHive benchmark. Historical Apache measurements were made in another run.
"""
import argparse
from datetime import datetime, timezone
import hashlib
import importlib.util
import json
import math
import os
from pathlib import Path
import re
import shutil
import statistics
import subprocess
import sys
import tempfile
import time


HERE = Path(__file__).resolve().parent


def module(name, filename):
    spec = importlib.util.spec_from_file_location(name, HERE / filename)
    result = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(result)
    return result


wire = module("linux_perf_wire", "linux-e2e.py")
perf = module("linux_perf_cases", "perf.py")


def historical_result_hash(rows, ordered):
    return perf.checksum(perf.canonical_rows(rows), ordered)


class TimedClient(wire.Client):
    def hs(self, method, request):
        if method == "CloseOperation" and getattr(self, "measuring", False):
            self.finished_ns = time.perf_counter_ns()
            self.measuring = False
        return super().hs(method, request)

    def measured(self, session, statement):
        self.finished_ns = None
        self.measuring = True
        started = time.perf_counter_ns()
        try:
            rows = self.sql(session, statement, True)
            wire.require(self.finished_ns is not None, "operation timing endpoint missing")
            return rows, (self.finished_ns - started) / 1_000_000_000
        finally:
            self.measuring = False


def benchmark(args, run, report):
    history_path = args.history.resolve(strict=True)
    history = json.loads(history_path.read_text(encoding="utf-8"))
    wire.require(history.get("status") == "passed", "historical reference is not a passed report")
    wire.require(history.get("mode") == "paired_hs2", "unexpected historical report mode")
    report["historical_reference"] = {
        "sha256": perf.file_hash(history_path), "rows": history["dataset"]["rows"],
        "recorded_started_utc": history.get("started_utc"), "mode": history["mode"],
        "apache_hive_executed_in_this_run": False, "measurements_are_simultaneous": False,
    }
    _, dataset = perf.generate_dataset(run, args.rows)
    report["dataset"] = {"rows": args.rows, "generator": dataset["generator"],
                         "files": [{"name": Path(item["path"]).parent.name + "/" + Path(item["path"]).name,
                                    "bytes": item["bytes"], "sha256": item["sha256"]}
                                   for item in dataset["files"]]}
    same_rows = args.rows == history["dataset"]["rows"]
    history_files = {(Path(item["path"]).parent.name, Path(item["path"]).name): item
                     for item in history["dataset"]["files"]}
    hash_checks = []
    for item in dataset["files"]:
        path = Path(item["path"])
        previous = history_files[(path.parent.name, path.name)]
        equal = item["bytes"] == previous["bytes"] and item["sha256"] == previous["sha256"]
        comparable = same_rows or path.parent.name == "dimension"
        hash_checks.append({"name": path.parent.name + "/" + path.name,
                            "comparable": comparable, "historical_match": equal if comparable else None})
        wire.require(not comparable or equal, "generated data differs from historical file hash")
    report["historical_data_verification"] = {
        "same_row_count": same_rows, "files": hash_checks,
        "manifest_hash_compared": False,
        "manifest_note": "manifests contain run-specific paths; compare data bytes and SHA-256",
    }
    binary = run / ("hive-service.exe" if os.name == "nt" else "hive-service")
    shutil.copy2(args.binary.resolve(strict=True), binary)
    report["binary_sha256"] = perf.file_hash(binary)
    version = subprocess.run([str(binary), "--version"], capture_output=True, text=True, timeout=10)
    wire.require(version.returncode == 0, "binary version command failed")
    report["binary_version"] = version.stdout.strip()
    server = wire.Server(binary, "hiveserver2", run, 1)
    client = None
    try:
        wire.require(server.http("/readyz").strip() == "ready", "Rust server is not ready")
        client = TimedClient(server.rpc)
        client.socket.settimeout(args.timeout)
        session = client.open()
        fact, dimension = "hperf_linux_fact", "hperf_linux_dim"

        class SetupEndpoint:
            created = []

            def query(self, statement, fetch=False):
                return client.sql(session, statement, fetch), 0
        perf.prepare(SetupEndpoint(), dataset, fact, dimension)
        cases = perf.scenarios(fact, dimension)
        historical_cases = {case["name"]: case for case in history["cases"]}
        for case in cases:
            previous = historical_cases[case["name"]]
            normalized = re.sub(r"hperf_[0-9a-f]+_(fact|dim)\b", r"hperf_linux_\1", previous["sql"])
            wire.require(case["sql"] == normalized and case["ordered"] == previous["ordered"],
                         "scenario SQL differs from historical benchmark")
        report["cases"] = cases
        expected_hashes = {case["name"]: historical_result_hash(dataset["expected"][case["name"]], case["ordered"])
                           for case in cases}
        reference_hashes = {}
        for case in cases:
            recorded = [trial for trial in history["trials"] if trial["case"] == case["name"]]
            wire.require(recorded and all(trial["status"] == "ok" for trial in recorded),
                         "historical trials are incomplete or incorrect")
            hashes = {trial["result_sha256"] for trial in recorded}
            wire.require(len(hashes) == 1, "historical endpoints/rounds disagree on result checksum")
            reference_hashes[case["name"]] = next(iter(hashes))
            if same_rows:
                wire.require(expected_hashes[case["name"]] == reference_hashes[case["name"]],
                             "generated expectations differ from historical result checksum")
        report["historical_results_verification"] = {
            "same_row_count": same_rows, "historical_endpoints_and_rounds_agree": True,
            "expected_hashes_match": True if same_rows else None,
            "checksum_encoding": "perf.py canonical_rows/checksum as used by the pinned historical report",
        }
        report["trials"] = []
        for phase, rounds in (("warmup", 1), ("measured", args.rounds)):
            for iteration in range(rounds):
                for case in cases if iteration % 2 == 0 else reversed(cases):
                    rows, seconds = client.measured(session, case["sql"])
                    equal, normalized = perf.compare(rows, dataset["expected"][case["name"]], case["ordered"])
                    result_hash = historical_result_hash(rows, case["ordered"])
                    trial = {"case": case["name"], "phase": phase, "round": iteration + 1,
                             "seconds": seconds, "row_count": len(rows),
                             "status": "ok" if equal else "mismatch", "expected_match": equal,
                             "result_sha256": perf.checksum(normalized, case["ordered"]),
                             "historical_result_match": result_hash == reference_hashes[case["name"]] if same_rows else None}
                    report["trials"].append(trial)
                    wire.require(equal and (not same_rows or trial["historical_result_match"]),
                                 "query result does not match expected/historical result")
        report["statistics"] = {}
        for case in cases:
            samples = [trial["seconds"] for trial in report["trials"]
                       if trial["case"] == case["name"] and trial["phase"] == "measured"]
            report["statistics"][case["name"]] = {
                "valid_rounds": len(samples), "min_seconds": min(samples),
                "median_seconds": statistics.median(samples), "mean_seconds": statistics.mean(samples),
                "p95_seconds": perf.percentile(samples, 0.95), "max_seconds": max(samples)}
        client.hs("CloseSession", {1: session})
        client.close()
        client = None
        if os.name == "posix":
            # Wait for the closed client to be reaped before Server.stop opens
            # its idle client and asserts exactly one active connection.
            deadline = time.monotonic() + 3
            while server.active() != 0 and time.monotonic() < deadline:
                time.sleep(0.01)
            report["server_shutdown"] = server.stop()
    finally:
        if client is not None:
            client.close()
        server.close()


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--binary", type=Path, required=True)
    parser.add_argument("--rows", type=int, default=1000000)
    parser.add_argument("--rounds", type=int, default=5)
    parser.add_argument("--timeout", type=float, default=120)
    parser.add_argument("--history", type=Path, default=HERE.parent / "compat/4.2.1/perf-1000000.json")
    args = parser.parse_args()
    report = {"format_version": 1, "status": "running", "mode": "independent_rust_standard_library_hs2",
              "client": "linux-e2e.py bounded Python BinaryProtocol client",
              "time_scope": "execute_fetch_all_and_decode_excludes_close_operation",
              "client_difference": "independent client omits PyHive metadata RPCs and fetches at most 100 rows per page",
              "comparison_scope": "later Rust-only run; historical Apache/PyHive timings are not a paired comparison",
              "warmups": 1, "rounds": args.rounds, "python": sys.version.split()[0],
              "started_utc": datetime.now(timezone.utc).isoformat(), "network": "loopback_only"}
    owned = None
    try:
        wire.require(sys.platform.startswith("linux") and os.geteuid() != 0 and os.getuid() != 0,
                     "run this suite on Linux as an actual non-root user")
        report["uid"], report["gid"] = os.geteuid(), os.getegid()
        wire.require(args.rows > 0 and args.rounds > 0, "rows and rounds must be positive")
        wire.require(math.isfinite(args.timeout) and args.timeout > 0, "timeout must be positive and finite")
        with tempfile.TemporaryDirectory(prefix="hive-linux-perf-") as directory:
            owned = directory
            benchmark(args, Path(directory), report)
            report["status"] = "passed"
    except Exception as error:
        message = str(error).replace(owned, "<temporary>") if owned else str(error)
        report.update(status="failed", error=message)
    report["finished_utc"] = datetime.now(timezone.utc).isoformat()
    print(json.dumps(report, indent=2))
    return 0 if report["status"] == "passed" else 1


if __name__ == "__main__":
    sys.exit(main())
