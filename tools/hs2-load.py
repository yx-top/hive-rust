#!/usr/bin/env python3
"""Concurrent HS2 read/write correctness and latency test in an isolated namespace.

By default each concurrency level starts a separate loopback hive-service on a
random port, with a temporary catalog/warehouse. --port uses an explicitly
selected existing service; only randomly named owned test databases are touched.
"""
import argparse
from concurrent.futures import ThreadPoolExecutor, as_completed
from contextlib import contextmanager
from datetime import datetime, timezone
import importlib.util
import json
import math
import os
from pathlib import Path
import socket
import ssl
import subprocess
import sys
import tempfile
import threading
import time
import uuid

ROOT = Path(__file__).resolve().parents[1]
spec = importlib.util.spec_from_file_location("hs2_delegate", ROOT / "tools/hs2-delegate.py")
delegate = importlib.util.module_from_spec(spec)
spec.loader.exec_module(delegate)


@contextmanager
def service(binary, concurrency):
    with tempfile.TemporaryDirectory(prefix="hive-load-") as temporary:
        root = Path(temporary)
        with socket.socket() as reservation:
            reservation.bind(("127.0.0.1", 0))
            port = reservation.getsockname()[1]
        with (root / "service.log").open("w+b") as log:
            process = subprocess.Popen([str(binary.resolve(strict=True)), "hiveserver2", "--listen", f"127.0.0.1:{port}",
                                        "--warehouse", str(root / "warehouse"), "--metastore", str(root / "catalog.json"),
                                        "--max-connections", str(min(512, concurrency + 8)), "--io-timeout-secs", "60", "--query-timeout-secs", "60"],
                                       stdout=log, stderr=subprocess.STDOUT,
                                       creationflags=getattr(subprocess, "CREATE_NO_WINDOW", 0))
            try:
                deadline = time.monotonic() + 20
                while True:
                    if process.poll() is not None:
                        raise ValueError("isolated service exited during startup")
                    try:
                        with socket.create_connection(("127.0.0.1", port), timeout=0.2):
                            break
                    except OSError:
                        if time.monotonic() >= deadline:
                            raise TimeoutError("isolated service startup timed out")
                        time.sleep(0.02)
                yield "127.0.0.1", port, {"mode": "isolated_local", "pid": process.pid, "port": port}
            except BaseException:
                log.flush()
                log.seek(0)
                print(log.read(4096).decode("utf-8", errors="replace"), file=sys.stderr)
                raise
            finally:
                if process.poll() is None:
                    process.terminate()
                try:
                    process.wait(timeout=5)
                except subprocess.TimeoutExpired:
                    process.kill()
                    process.wait(timeout=5)


def percentile(values, fraction):
    ordered = sorted(values)
    position = (len(ordered) - 1) * fraction
    left, right = math.floor(position), math.ceil(position)
    return ordered[left] + (ordered[right] - ordered[left]) * (position - left)


def run_stage(args, concurrency, host, port, endpoint):
    namespace = "hl_" + uuid.uuid4().hex
    other = namespace + "_b"
    writers = min(args.writers, concurrency)
    context = None
    if args.tls:
        context = ssl.create_default_context(cafile=str(args.ca) if args.ca else None)
        if args.client_cert:
            context.load_cert_chain(args.client_cert, args.client_key)
    make_client = lambda database="default": delegate.Client(host, port, args.timeout_secs, args.username, database, context)
    report = {"concurrency": concurrency, "writers": writers, "readers": concurrency - writers, "rounds": args.rounds,
              "endpoint": endpoint, "namespace": namespace, "status": "running", "clients": [], "cleanup": []}
    admin = make_client()
    created = []
    try:
        for database, marker in ((namespace, 111), (other, 999)):
            admin.query("CREATE DATABASE " + database, fetch=False)
            created.append(database)
            admin.query(f"CREATE TABLE {database}.sentinel (id INT)", fetch=False)
            admin.query(f"INSERT INTO {database}.sentinel VALUES ({marker})", fetch=False)
        admin.query(f"CREATE TABLE {namespace}.shared (id BIGINT, writer INT)", fetch=False)
        barrier = threading.Barrier(concurrency)
        def client_work(index):
            client = None
            result = {"client": index, "writer": index < writers, "status": "running", "operations": []}
            last_count = 0
            try:
                database, marker = (namespace, 111) if index % 2 == 0 else (other, 999)
                client = make_client(database)
                barrier.wait(timeout=args.timeout_secs)
                for iteration in range(args.rounds):
                    if index < writers:
                        value = index * args.rounds + iteration + 1
                        _, _, timing = client.query(f"INSERT INTO {namespace}.shared VALUES ({value},{index})", fetch=False)
                        result["operations"].append({"kind": "insert", "seconds": timing["execute_and_fetch_seconds"]})
                    rows, _, timing = client.query(f"SELECT COUNT(*),SUM(id) FROM {namespace}.shared")
                    count, subtotal = rows[0]
                    assert count >= last_count and 0 <= count <= writers * args.rounds, "reader observed a nonmonotonic or invalid count"
                    assert (count == 0 and subtotal is None) or (count > 0 and subtotal >= count), "reader observed an invalid count/sum snapshot"
                    last_count = count
                    result["operations"].append({"kind": "read_snapshot", "seconds": timing["execute_and_fetch_seconds"]})
                    rows, _, timing = client.query("SELECT SUM(id) FROM sentinel")
                    assert rows == [[marker]], "session database state leaked across clients"
                    result["operations"].append({"kind": "session_isolation", "seconds": timing["execute_and_fetch_seconds"]})
                    if index < writers:
                        rows, _, timing = client.query(f"SELECT COUNT(*) FROM {namespace}.shared WHERE writer = {index}")
                        assert rows == [[iteration + 1]], "an acknowledged concurrent insert was lost or duplicated"
                        result["operations"].append({"kind": "read_own_writes", "seconds": timing["execute_and_fetch_seconds"]})
                result.update(status="passed", last_observed_count=last_count)
            except Exception as error:
                barrier.abort()
                result.update(status="failed", error=delegate.redacted_error(error))
            finally:
                if client:
                    try:
                        client.close()
                    except Exception as error:
                        result.update(status="failed", close_error=delegate.redacted_error(error))
            return result
        # Resolve optional imports before concurrently initializing connections.
        delegate.dependencies()
        started = time.perf_counter()
        with ThreadPoolExecutor(max_workers=concurrency) as pool:
            futures = [pool.submit(client_work, index) for index in range(concurrency)]
            for future in as_completed(futures):
                report["clients"].append(future.result())
        report["wall_seconds"] = time.perf_counter() - started
        expected_count = writers * args.rounds
        expected_sum = expected_count * (expected_count + 1) // 2
        final, _, _ = admin.query(f"SELECT COUNT(*),SUM(id),COUNT(DISTINCT id) FROM {namespace}.shared")
        actual_rows, _, _ = admin.query(f"SELECT id,writer FROM {namespace}.shared ORDER BY id")
        expected_rows = [[index * args.rounds + iteration + 1, index] for index in range(writers) for iteration in range(args.rounds)]
        report["expected_final"] = [[expected_count, expected_sum if expected_count else None, expected_count]]
        report["actual_final"] = final
        report["all_written_rows_match"] = actual_rows == expected_rows
        latencies = [operation["seconds"] for client in report["clients"] for operation in client["operations"]]
        report["latency_seconds"] = {"operations": len(latencies), "p50": percentile(latencies, 0.5), "p95": percentile(latencies, 0.95),
                                     "p99": percentile(latencies, 0.99), "max": max(latencies)} if latencies else {"operations": 0}
        report["completed_operations_per_second"] = len(latencies) / report["wall_seconds"]
        report["failed_clients"] = sum(client["status"] != "passed" for client in report["clients"])
        report["status"] = "passed" if not report["failed_clients"] and final == report["expected_final"] and actual_rows == expected_rows else "failed"
    except Exception as error:
        report.update(status="failed", error=delegate.redacted_error(error))
    finally:
        # Only generated tables/databases are dropped, and all client sessions have ended.
        for database in reversed(created):
            try:
                if database == namespace:
                    admin.query(f"DROP TABLE IF EXISTS {database}.shared", fetch=False)
                admin.query(f"DROP TABLE IF EXISTS {database}.sentinel", fetch=False)
                admin.query("DROP DATABASE " + database, fetch=False)
                report["cleanup"].append({"database": database, "status": "dropped"})
            except Exception as error:
                report["cleanup"].append({"database": database, "status": "failed", "error": delegate.redacted_error(error)})
                report["status"] = "failed"
        try:
            admin.close()
        except Exception as error:
            report.update(status="failed", close_error=delegate.redacted_error(error))
    report["clients"].sort(key=lambda item: item["client"])
    return report


def main():
    parser = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    parser.add_argument("--service", type=Path, default=ROOT / "target/debug" / ("hive-service.exe" if os.name == "nt" else "hive-service"))
    parser.add_argument("--concurrency", nargs="+", type=int, default=[32, 64])
    parser.add_argument("--writers", type=int, default=8)
    parser.add_argument("--rounds", type=int, default=3)
    parser.add_argument("--timeout-secs", type=float, default=30)
    parser.add_argument("--host", default="127.0.0.1")
    parser.add_argument("--port", type=int, help="explicit existing HS2 endpoint; generated namespaces are created/dropped there")
    parser.add_argument("--username", default="hive-load")
    parser.add_argument("--tls", action="store_true")
    parser.add_argument("--ca", type=Path)
    parser.add_argument("--client-cert", type=Path)
    parser.add_argument("--client-key", type=Path)
    parser.add_argument("--output", type=Path, required=True)
    args = parser.parse_args()
    if not all(1 <= value <= 256 for value in args.concurrency) or args.writers < 0 or not 1 <= args.rounds <= 100:
        parser.error("concurrency must be 1..256; writers nonnegative; rounds 1..100")
    if any(min(args.writers, value) * args.rounds > delegate.MAX_ROWS for value in args.concurrency):
        parser.error("writer count times rounds must not exceed the 10000-row exact verification limit")
    if not math.isfinite(args.timeout_secs) or args.timeout_secs <= 0 or (args.port is not None and not 0 < args.port <= 65535):
        parser.error("invalid timeout or port")
    if args.port and not args.tls and not delegate.local(args.host):
        parser.error("existing remote endpoints require --tls")
    if args.tls and not args.port:
        parser.error("--tls applies to an explicitly selected existing endpoint")
    if not args.tls and (args.ca or args.client_cert or args.client_key):
        parser.error("certificate options require --tls")
    if bool(args.client_cert) != bool(args.client_key):
        parser.error("client certificate and key must be supplied together")
    report = {"format_version": 1, "status": "running", "mode": "hs2_concurrent_correctness_and_load", "stages": [],
              "started_utc": datetime.now(timezone.utc).isoformat()}
    with args.output.open("x", encoding="utf-8") as stream:
        def save():
            stream.seek(0)
            json.dump(report, stream, ensure_ascii=False, indent=2)
            stream.write("\n")
            stream.truncate()
            stream.flush()
        try:
            save()
            for concurrency in args.concurrency:
                if args.port:
                    result = run_stage(args, concurrency, args.host, args.port, {"mode": "explicit_existing", "host": args.host, "port": args.port})
                else:
                    with service(args.service, concurrency) as (host, port, endpoint):
                        result = run_stage(args, concurrency, host, port, endpoint)
                report["stages"].append(result)
                save()
                print(json.dumps({"concurrency": concurrency, "status": result["status"], "failed_clients": result.get("failed_clients"),
                                  "latency_seconds": result.get("latency_seconds"), "final": result.get("actual_final")}), flush=True)
            report["status"] = "passed" if all(stage["status"] == "passed" for stage in report["stages"]) else "failed"
        except Exception as error:
            report.update(status="failed", error=delegate.redacted_error(error))
        finally:
            report["finished_utc"] = datetime.now(timezone.utc).isoformat()
            save()
    print(json.dumps({"status": report["status"], "report": str(args.output.resolve())}))
    return 0 if report["status"] == "passed" else 1


if __name__ == "__main__":
    sys.exit(main())
