#!/usr/bin/env python3
"""Real native CLI worker processes: aggregate merge, node loss, auth, TLS and deadlines."""
import argparse
import hashlib
import importlib.util
import json
import math
import os
from pathlib import Path
import secrets
import shutil
import ssl
import subprocess
import sys
import tempfile
import time
from urllib.error import HTTPError

ROOT = Path(__file__).resolve().parents[1]
spec = importlib.util.spec_from_file_location("native_cluster", ROOT / "tools/cluster-query.py")
cluster = importlib.util.module_from_spec(spec)
spec.loader.exec_module(cluster)


def equal(actual, expected):
    def key(row):
        return json.dumps(row, ensure_ascii=True, separators=(",", ":"))
    actual, expected = sorted(actual, key=key), sorted(expected, key=key)
    assert len(actual) == len(expected), (actual, expected)
    for left, right in zip(actual, expected):
        assert len(left) == len(right)
        for a, b in zip(left, right):
            if isinstance(a, float) or isinstance(b, float):
                assert a is not None and b is not None and math.isclose(a, b, rel_tol=1e-12, abs_tol=1e-12), (a, b)
            else:
                assert a == b, (a, b)


def fixture(root):
    data = root / "business"
    data.mkdir()
    records = []
    columns = [{"name": "region", "type": "STRING"}, {"name": "amount", "type": "BIGINT"},
               {"name": "active", "type": "BOOLEAN"}, {"name": "ratio", "type": "DOUBLE"}]
    names = ["east", "west", "NULL", None, "汉字", "unicode\u2028separator"]
    for index in range(90):
        records.append([names[index % len(names)], None if index % 7 == 0 else index * 7 - 30,
                        None if index % 11 == 0 else bool(index % 2), None if index % 9 == 0 else index * 0.5])
    sources = []
    for file_index, batch in enumerate((records[:37], records[37:])):
        text = "\n".join("\t".join("\\N" if value is None else str(value).lower() if isinstance(value, bool) else str(value)
                                    for value in row) for row in batch)
        # First file deliberately lacks its final newline; shard boundaries must not join records.
        if file_index:
            text += "\n"
        file = data / f"part-{file_index}.tsv"
        file.write_text(text, encoding="utf-8", newline="")
        sources.append({"path": file.name, "sha256": hashlib.sha256(file.read_bytes()).hexdigest()})
    manifest = root / "events.json"
    manifest.write_text(json.dumps({"format_version": 1, "table": "events", "columns": columns,
                                    "directory": "business", "files": sources}), encoding="utf-8")
    return manifest, records


def global_expected(records):
    amounts = [row[1] for row in records if row[1] is not None]
    labels = [row[0] for row in records if row[0] is not None]
    ratios = [row[3] for row in records if row[3] is not None]
    return [[len(records), len(amounts), sum(amounts), min(amounts), max(amounts), sum(amounts) / len(amounts),
             len(labels), min(labels), max(labels), sum(ratios) / len(ratios)]]


def group_expected(records):
    groups = {}
    for row in records:
        groups.setdefault(row[0], []).append(row)
    output = []
    for label, group in groups.items():
        values = [row[1] for row in group if row[1] is not None]
        output.append([label, len(group), sum(values) if values else None,
                       sum(values) / len(values) if values else None, min(values) if values else None, max(values) if values else None])
    return output


def query(pool, dataset, shards, sql, expected, timeout=30):
    plan = cluster.plan_query(sql, dataset["table"], dataset["columns"])
    report = {"result_published": False}
    rows = cluster.schedule(pool, dataset, shards, plan, 2, timeout, 10, report)
    equal(rows, expected)
    assert report["completed_shards"] == len(shards)
    assert len({item["shard"] for item in report["attempts"] if item["status"] == "ok"}) == len(shards)
    return report


def tls_check(root, cli, dataset, shards, sql, expected, openssl):
    tls = root / "tls"
    tls.mkdir()
    certificate, key = tls / "server.pem", tls / "server.key"
    configuration = tls / "openssl.cnf"
    configuration.write_text("[req]\nprompt=no\ndistinguished_name=dn\nx509_extensions=extensions\n[dn]\nCN=localhost\n"
                             "[extensions]\nsubjectAltName=DNS:localhost\nbasicConstraints=critical,CA:TRUE\n"
                             "keyUsage=critical,digitalSignature,keyEncipherment,keyCertSign\nextendedKeyUsage=serverAuth\n"
                             "subjectKeyIdentifier=hash\nauthorityKeyIdentifier=keyid:always\n", encoding="ascii")
    result = subprocess.run([openssl, "req", "-config", str(configuration), "-x509", "-newkey", "rsa:2048", "-nodes", "-days", "1",
                             "-keyout", str(key), "-out", str(certificate)],
                            stdout=subprocess.DEVNULL, stderr=subprocess.PIPE, timeout=30,
                            creationflags=getattr(subprocess, "CREATE_NO_WINDOW", 0))
    assert result.returncode == 0, result.stderr[:500]
    token = tls / "token"
    token.write_text(secrets.token_urlsafe(32), encoding="ascii")
    ready = tls / "ready.json"
    with (tls / "worker.log").open("wb") as log:
        process = subprocess.Popen([sys.executable, str(ROOT / "tools/cluster-query.py"), "worker", "--listen", "127.0.0.1:0",
                                    "--cli", str(cli), "--work-dir", str(tls), "--token-file", str(token), "--ready-file", str(ready),
                                    "--tls-cert", str(certificate), "--tls-key", str(key)],
                                   stdout=log, stderr=subprocess.STDOUT, start_new_session=os.name != "nt",
                                   creationflags=getattr(subprocess, "CREATE_NO_WINDOW", 0))
        try:
            deadline = time.monotonic() + 15
            while not ready.exists():
                assert process.poll() is None and time.monotonic() < deadline
                time.sleep(0.02)
            port = json.loads(ready.read_bytes())["port"]
            endpoint = cluster.Endpoint("tls", f"https://localhost:{port}", token, certificate)
            assert endpoint.rpc("/health")["pid"] == process.pid
            for url, ca in [(f"https://localhost:{port}", None), (f"https://127.0.0.1:{port}", certificate)]:
                try:
                    cluster.Endpoint("untrusted", url, token, ca).rpc("/health", timeout=2)
                    raise AssertionError("TLS certificate/hostname verification was bypassed")
                except ssl.SSLError:
                    pass
            config = tls / "workers.json"
            config.write_text(json.dumps([{"url": f"https://localhost:{port}", "token_file": str(token), "ca_file": str(certificate)}]), encoding="utf-8")
            pool = cluster.Cluster(cli, 0, config, tls)
            try:
                query(pool, dataset, shards, sql, expected, timeout=60)
            finally:
                pool.close()
            assert process.poll() is None, "coordinator must not stop independently owned remote workers"
            print("PASS independently started TLS worker, verified CA/hostname and real uploaded shard SQL")
        finally:
            cluster.stop_process(process)


def watchdog_check(root):
    child_ready, guard_ready = root / "child.pid", root / "guard.pid"
    child_code = "import os,time;from pathlib import Path;Path(" + repr(str(child_ready)) + ").write_text(str(os.getpid()));time.sleep(60)"
    command = [sys.executable, str(ROOT / "tools/cluster-query.py"), "guard", "--parent-pid", "PARENT", "--deadline", "DEADLINE",
               "--execute-command", sys.executable, "-c", child_code]
    parent_code = ("import os,time,subprocess;from pathlib import Path;command=" + repr(command) + ";"
                   "command[command.index('PARENT')]=str(os.getpid());command[command.index('DEADLINE')]=str(time.monotonic()+30);"
                   "guard=subprocess.Popen(command,stdout=subprocess.DEVNULL,stderr=subprocess.DEVNULL);"
                   "Path(" + repr(str(guard_ready)) + ").write_text(str(guard.pid));time.sleep(60)")
    parent = subprocess.Popen([sys.executable, "-c", parent_code], stdout=subprocess.DEVNULL, stderr=subprocess.DEVNULL,
                              start_new_session=os.name != "nt", creationflags=getattr(subprocess, "CREATE_NO_WINDOW", 0))
    handles = []
    try:
        deadline = time.monotonic() + 10
        while not child_ready.is_file():
            assert parent.poll() is None and time.monotonic() < deadline
            time.sleep(0.01)
        child_pid, guard_pid = int(child_ready.read_text()), int(guard_ready.read_text())
        if os.name == "nt":
            import ctypes
            from ctypes import wintypes
            kernel = ctypes.WinDLL("kernel32", use_last_error=True)
            kernel.OpenProcess.argtypes = [wintypes.DWORD, wintypes.BOOL, wintypes.DWORD]
            kernel.OpenProcess.restype = wintypes.HANDLE
            kernel.WaitForSingleObject.argtypes = [wintypes.HANDLE, wintypes.DWORD]
            kernel.WaitForSingleObject.restype = wintypes.DWORD
            kernel.CloseHandle.argtypes = [wintypes.HANDLE]
            handles = [kernel.OpenProcess(0x00100000, False, pid) for pid in (child_pid, guard_pid)]
            assert all(handles)
        # Deliberately kill only the parent, without a process-tree cleanup helper.
        parent.kill()
        parent.wait(timeout=5)
        if os.name == "nt":
            assert all(kernel.WaitForSingleObject(handle, 5000) == 0 for handle in handles), "watchdog left a child or guard process running"
        else:
            deadline = time.monotonic() + 5
            while True:
                try:
                    os.kill(child_pid, 0)
                except ProcessLookupError:
                    break
                assert time.monotonic() < deadline, "watchdog left an orphan child"
                time.sleep(0.01)
        print("PASS abrupt worker death: independent watchdog reaps an already running child process")
    finally:
        for handle in handles:
            kernel.CloseHandle(handle)
        cluster.stop_process(parent)


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--cli", type=Path, default=ROOT / "target/debug" / ("hive.exe" if os.name == "nt" else "hive"))
    parser.add_argument("--openssl", default=shutil.which("openssl"))
    args = parser.parse_args()
    cli = args.cli.resolve(strict=True)
    assert args.openssl, "openssl is required to validate the TLS worker path"
    with tempfile.TemporaryDirectory(prefix="hive-cluster-e2e-") as temporary:
        root = Path(temporary)
        watchdog_check(root)
        manifest, records = fixture(root)
        snapshots = root / "snapshots"
        snapshots.mkdir()
        dataset, shards = cluster.snapshot_dataset(manifest, snapshots, 400, 1024**2)
        assert len(shards) >= 3
        sql = "SELECT COUNT(*),COUNT(amount),SUM(amount),MIN(amount),MAX(amount),AVG(amount),COUNT(region),MIN(region),MAX(region),AVG(ratio) FROM events"
        grouped = "SELECT region,COUNT(*),SUM(amount),AVG(amount),MIN(amount),MAX(amount) FROM events GROUP BY region"
        pool = cluster.Cluster(cli, 3, None, root)
        try:
            report = query(pool, dataset, shards, sql, global_expected(records))
            assert len({item["worker_pid"] for item in report["attempts"]}) == 3, "query did not use three real worker processes"
            assert all(item["worker_pid"] != os.getpid() for item in report["attempts"])
            query(pool, dataset, shards, grouped, group_expected(records))
            selected = [row for row in records if row[1] is not None and row[1] >= 0 and row[2] is True]
            query(pool, dataset, shards, grouped.replace(" GROUP BY", " WHERE amount >= 0 AND active = TRUE GROUP BY"), group_expected(selected))
            query(pool, dataset, shards, "SELECT COUNT(*),SUM(amount),AVG(amount) FROM events WHERE amount > 999999", [[0, None, None]])
            query(pool, dataset, shards, "SELECT COUNT(*) FROM events WHERE region = 'NULL'", [[sum(row[0] == "NULL" for row in records)]])
            print("PASS 3 native worker processes, physical shards, NULL/string keys, weighted AVG and empty aggregates")
            wrong = root / "wrong_token"
            wrong.write_text(secrets.token_urlsafe(32), encoding="ascii")
            try:
                cluster.Endpoint("wrong", pool.endpoints[0].url, wrong).rpc("/health")
                raise AssertionError("unauthorized worker RPC succeeded")
            except HTTPError as error:
                assert error.code == 403
            try:
                cluster.Endpoint("plaintext", "http://192.0.2.1:12345", wrong)
                raise AssertionError("remote plaintext worker accepted")
            except ValueError:
                pass
            print("PASS worker authorization and remote plaintext rejection")
            pool.endpoints[0].process.kill()
            pool.endpoints[0].process.wait(timeout=5)
            report = query(pool, dataset, shards, sql, global_expected(records))
            assert any(item["status"] == "node_failure" for item in report["attempts"])
            assert any(item["attempt"] > 1 for item in report["attempts"])
            print("PASS killed worker node: failed shard retried on a surviving process exactly once in final merge")
            report = {"result_published": False}
            killed = [False]
            def fail_after_progress():
                if report["completed_shards"] and not killed[0]:
                    killed[0] = True
                    for endpoint in pool.endpoints:
                        if endpoint.process.poll() is None:
                            cluster.stop_process(endpoint.process)
            try:
                cluster.schedule(pool, dataset, shards, cluster.plan_query(sql, dataset["table"], dataset["columns"]),
                                 1, 20, 5, report, fail_after_progress)
                raise AssertionError("partially completed query returned a result after all remaining nodes died")
            except ValueError:
                assert report["completed_shards"] > 0 and "rows" not in report and not report["result_published"]
            print("PASS node loss after successful shards still publishes no partially merged value")
            for endpoint in pool.endpoints:
                if endpoint.process.poll() is None:
                    cluster.stop_process(endpoint.process)
            report = {"result_published": False}
            try:
                cluster.schedule(pool, dataset, shards, cluster.plan_query(sql, dataset["table"], dataset["columns"]), 1, 10, 2, report)
                raise AssertionError("all-dead cluster returned a result")
            except ValueError:
                assert "rows" not in report and not report["result_published"]
            print("PASS total node failure publishes no partial value")
        finally:
            pool.close()
        deadline_root = root / "deadline"
        deadline_root.mkdir()
        pool = cluster.Cluster(cli, 2, None, deadline_root)
        try:
            report = {"result_published": False}
            try:
                cluster.schedule(pool, dataset, shards, cluster.plan_query(sql, dataset["table"], dataset["columns"]), 1, 0.00001, 2, report)
                raise AssertionError("expired coordinator deadline returned a result")
            except TimeoutError:
                assert "rows" not in report and not report["result_published"]
        finally:
            pool.close()
        print("PASS coordinator deadline aborts and reclaims local worker processes")
        worker_timeout_root = root / "worker_timeout"
        worker_timeout_root.mkdir()
        pool = cluster.Cluster(cli, 2, None, worker_timeout_root)
        try:
            report = {"result_published": False}
            try:
                cluster.schedule(pool, dataset, shards[:1], cluster.plan_query(sql, dataset["table"], dataset["columns"]), 1, 10, 0.00001, report)
                raise AssertionError("expired worker execution budget returned a result")
            except ValueError:
                assert len(report["attempts"]) == 2 and all(item["status"] == "node_failure" for item in report["attempts"])
                assert "rows" not in report and not report["result_published"]
        finally:
            pool.close()
        print("PASS worker execution deadlines kill CLI children and retry a surviving worker without partial output")
        tls_check(root, cli, dataset, shards, sql, global_expected(records), args.openssl)
        output = root / "report.json"
        command = [sys.executable, str(ROOT / "tools/cluster-query.py"), "run", "--dataset", str(manifest),
                   "--sql", sql, "--output", str(output), "--cli", str(cli), "--local-workers", "2", "--shard-bytes", "400"]
        result = subprocess.run(command, capture_output=True, text=True, timeout=60,
                                creationflags=getattr(subprocess, "CREATE_NO_WINDOW", 0))
        assert result.returncode == 0, (result.stdout, result.stderr)
        report = json.loads(output.read_bytes())
        assert report["result_published"] and report["status"] == "passed"
        equal(report["rows"], global_expected(records))
        before = output.read_bytes()
        result = subprocess.run(command, capture_output=True, text=True, timeout=10,
                                creationflags=getattr(subprocess, "CREATE_NO_WINDOW", 0))
        assert result.returncode != 0 and output.read_bytes() == before
        print("PASS coordinator CLI atomically publishes complete results and refuses report overwrite")
        source = json.loads(manifest.read_text(encoding="utf-8"))
        for item in source["files"]:
            assert hashlib.sha256((root / "business" / item["path"]).read_bytes()).hexdigest() == item["sha256"]
        print("PASS original business files preserved byte-for-byte")


if __name__ == "__main__":
    main()
