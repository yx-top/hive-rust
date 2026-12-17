"""Local service resilience E2E; copies a built hive-service before starting it.

Requires PyHive, thrift and hmsclient, including installations in target/clients.
Runs loopback HS2/HMS with isolated catalogs, four connection slots and one
second I/O deadlines. No remote endpoints or external services are used.
"""
import argparse
from concurrent.futures import ThreadPoolExecutor
from contextlib import contextmanager
import hashlib
import json
import os
from pathlib import Path
import queue
import re
import shutil
import signal
import socket
import struct
import subprocess
import sys
import tempfile
import threading
import time
import urllib.error
import urllib.request


ROOT = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(ROOT / "target/clients"))
SECRET = "OPS_PRIVATE_SQL_" + os.urandom(12).hex()


def require(condition, message):
    if not condition:
        raise AssertionError(message)


def eventually(call, timeout=5):
    deadline = time.monotonic() + timeout
    last = None
    while time.monotonic() < deadline:
        try:
            last = call()
            if last:
                return last
        except (OSError, urllib.error.URLError):
            pass
        time.sleep(0.025)
    raise AssertionError(f"condition did not become true within {timeout}s; last={last!r}")


class Service:
    def __init__(self, binary, name, run):
        self.name = name
        self.run = run / name
        self.run.mkdir()
        self.stdout = self.run / "stdout.log"
        self.stderr = self.run / "stderr.log"
        self.audit = self.run / "audit.jsonl"
        self.catalog = self.run / "catalog.json"
        self.lines = queue.Queue()
        self.err_stream = self.stderr.open("xb")
        self.process = subprocess.Popen([
            str(binary), name, "--listen", "127.0.0.1:0", "--admin-listen", "127.0.0.1:0",
            "--warehouse", str(self.run / "warehouse"), "--metastore", str(self.catalog),
            "--audit-log", str(self.audit), "--max-connections", "4",
            "--io-timeout-secs", "1", "--shutdown-grace-secs", "3"],
            stdout=subprocess.PIPE, stderr=self.err_stream, text=True,
            creationflags=getattr(subprocess, "CREATE_NO_WINDOW", 0))

        def reader():
            with self.stdout.open("x", encoding="utf-8") as output:
                for line in self.process.stdout:
                    output.write(line)
                    output.flush()
                    self.lines.put(line.strip())
            self.lines.put(None)

        self.thread = threading.Thread(target=reader, daemon=True)
        self.thread.start()
        try:
            addresses = []
            for prefix in ("listening", "admin"):
                line = self.lines.get(timeout=20)
                require(line is not None, f"{name} exited during startup; inspect {self.stderr}")
                match = re.fullmatch(prefix + r" 127\.0\.0\.1:(\d+)", line)
                require(match is not None, f"unexpected startup announcement: {line!r}")
                addresses.append(int(match[1]))
            self.rpc, self.admin = addresses
        except BaseException:
            self.close()
            raise

    def close(self):
        if self.process.poll() is None:
            self.process.terminate()
            try:
                self.process.wait(timeout=6)
            except subprocess.TimeoutExpired:
                self.process.kill()
                self.process.wait(timeout=5)
        self.thread.join(timeout=2)
        self.process.stdout.close()
        self.err_stream.close()

    def http(self, path):
        opener = urllib.request.build_opener(urllib.request.ProxyHandler({}))
        try:
            response = opener.open(f"http://127.0.0.1:{self.admin}{path}", timeout=4)
        except urllib.error.HTTPError as error:
            response = error
        with response:
            return response.code, response.read(1024 * 1024).decode()

    def metrics(self):
        status, body = self.http("/metrics")
        require(status == 200, "metrics unavailable")
        return {line.split()[0]: float(line.split()[1]) for line in body.splitlines()
                if line and not line.startswith("#")}

    def active(self, number):
        eventually(lambda: self.metrics()["hive_connections_active"] == number)

    @contextmanager
    def client(self):
        from thrift.transport import TSocket, TTransport
        from thrift.protocol import TBinaryProtocol
        from pyhive import hive
        from hmsclient.genthrift.hive_metastore import ThriftHiveMetastore
        raw = TSocket.TSocket("127.0.0.1", self.rpc)
        raw.setTimeout(5000)
        stream = TTransport.TBufferedTransport(raw)
        connection = None
        try:
            if self.name == "hiveserver2":
                connection = hive.Connection(thrift_transport=stream, username="ops-test")
            else:
                stream.open()
                connection = ThriftHiveMetastore.Client(TBinaryProtocol.TBinaryProtocol(stream))
            yield connection
        finally:
            if self.name == "hiveserver2" and connection is not None:
                try:
                    connection.close()
                except Exception:
                    pass
            stream.close()

    def query(self, connection):
        if self.name == "metastore":
            require("default" in connection.get_all_databases(), "default database missing")
            return
        cursor = connection.cursor()
        try:
            cursor.execute(f"SELECT '{SECRET}'")
            require(cursor.fetchall() == [(SECRET,)], "query result differs")
        finally:
            cursor.close()

    def probe(self):
        with self.client() as connection:
            self.query(connection)


def closed(sock, timeout=4):
    sock.settimeout(timeout)
    try:
        data = sock.recv(1)
        require(data == b"", "expected closed connection")
    except (ConnectionResetError, ConnectionAbortedError, BrokenPipeError):
        pass


def cases(service, check):
    def admission():
        service.active(0)
        sockets = []
        baseline = service.metrics()["hive_connections_rejected_total"]
        try:
            for _ in range(4):
                sockets.append(socket.create_connection(("127.0.0.1", service.rpc), timeout=3))
            service.active(4)
            extra = socket.create_connection(("127.0.0.1", service.rpc), timeout=3)
            try:
                closed(extra, 0.75)
            finally:
                extra.close()
            eventually(lambda: service.metrics()["hive_connections_rejected_total"] > baseline)
            # Diagnostics must remain responsive while all RPC slots are busy.
            require(service.http("/healthz")[0] == 200, "health unavailable at admission limit")
        finally:
            for sock in sockets:
                sock.close()
        service.active(0)
        service.probe()
        service.active(0)
    check(service.name + ":connection_limit_and_recovery", admission)

    def slow_connections():
        service.active(0)
        baseline = service.metrics()["hive_transport_errors_total"]
        for prefix in (b"", b"\x80", b"\x80\x01\x00\x01\x00\x00"):
            with socket.create_connection(("127.0.0.1", service.rpc), timeout=3) as sock:
                if prefix:
                    sock.sendall(prefix)
                service.active(1)
                started = time.monotonic()
                closed(sock, 4)
                require(time.monotonic() - started < 3.5, "stalled header was not timed out")
            service.active(0)
        require(service.metrics()["hive_transport_errors_total"] >= baseline + 3,
                "stalled reads were not recorded as transport errors")
        service.probe()
    check(service.name + ":idle_and_partial_header_timeout", slow_connections)

    def malformed():
        service.active(0)
        baseline = service.metrics()["hive_transport_errors_total"]
        payloads = [struct.pack("!II", 0x80010001, 0x7fffffff),
                    struct.pack("!I", 0x80020001),
                    struct.pack("!I", 0xffffffff)]
        for payload in payloads:
            with socket.create_connection(("127.0.0.1", service.rpc), timeout=3) as sock:
                sock.sendall(payload)
                closed(sock)
            service.active(0)
        require(service.metrics()["hive_transport_errors_total"] >= baseline + len(payloads),
                "malformed frames were not counted")
        # A syntactically valid unknown method with SQL in its name must not
        # leak that untrusted name to logs, and must not poison later clients.
        method = f"SELECT '{SECRET}'".encode()
        message = struct.pack("!II", 0x80010001, len(method)) + method + struct.pack("!iB", 41, 0)
        with socket.create_connection(("127.0.0.1", service.rpc), timeout=3) as sock:
            sock.sendall(message)
            sock.settimeout(3)
            require(sock.recv(4096), "unknown RPC did not return an application response")
        service.active(0)
        service.probe()
    check(service.name + ":malformed_and_untrusted_method_recovery", malformed)

    def concurrent():
        service.active(0)
        barrier = threading.Barrier(3)

        def worker(_):
            with service.client() as connection:
                barrier.wait(timeout=5)
                for _ in range(12):
                    service.query(connection)
            return 12
        with ThreadPoolExecutor(max_workers=3) as executor:
            require(sum(executor.map(worker, range(3))) == 36, "concurrent query count differs")
        service.active(0)
        require(service.metrics()["hive_worker_panics_total"] == 0, "worker panic recorded")
    check(service.name + ":concurrent_persistent_clients", concurrent)

    def diagnostics():
        service.active(0)
        slow = []
        try:
            for _ in range(4):
                sock = socket.create_connection(("127.0.0.1", service.admin), timeout=3)
                sock.sendall(b"GET /healthz HTTP/1.1\r\nX-Incomplete: ")
                slow.append(sock)
            # Blocking diagnostics workers cannot consume the RPC allowance.
            service.probe()
            for sock in slow:
                closed(sock, 4)
        finally:
            for sock in slow:
                sock.close()
        require(service.http("/healthz")[0] == 200, "health failed after slow diagnostics")
        require(service.http("/readyz")[0] == 200, "service is not ready")
        require(service.http("/unknown")[0] == 404, "unknown diagnostics route did not return 404")
        temporary = service.catalog.with_suffix(".readiness-check")
        service.catalog.rename(temporary)
        try:
            require(service.http("/readyz")[0] == 503, "missing catalog must make readiness fail")
            require(service.http("/healthz")[0] == 200, "readiness failure must not break liveness")
        finally:
            temporary.rename(service.catalog)
        require(service.http("/readyz")[0] == 200, "readiness failed to recover")
    check(service.name + ":diagnostics_isolation_and_readiness", diagnostics)

    def audit():
        service.active(0)
        records = [json.loads(line) for line in service.audit.read_text().splitlines()]
        require(records, "audit log empty")
        expected = {"ts_ms", "peer", "principal", "rpc", "elapsed_us", "outcome"}
        require(all(set(record) == expected for record in records), "unexpected audit fields")
        require(all(record["peer"] == "127.0.0.1" and record["elapsed_us"] >= 0 for record in records),
                "invalid audit metadata")
        require(any(record["rpc"] == "unknown" for record in records), "untrusted RPC name was not redacted")
        metrics = service.metrics()
        require(metrics["hive_rpc_total"] == len(records), "audit and RPC counters differ")
        require(metrics["hive_audit_errors_total"] == 0, "audit write failed")
        for path in (service.audit, service.stdout, service.stderr):
            require(SECRET not in path.read_text(errors="replace"), f"private SQL leaked to {path.name}")
        require(SECRET not in service.http("/metrics")[1], "private SQL leaked to metrics")
        return {"audit_records": len(records), "metrics": metrics}
    check(service.name + ":audit_metadata_and_private_sql_redaction", audit)

    if os.name == "posix":
        def graceful():
            service.active(0)
            idle = socket.create_connection(("127.0.0.1", service.rpc), timeout=3)
            try:
                service.active(1)
                start = time.monotonic()
                service.process.send_signal(signal.SIGTERM)
                require(service.process.wait(timeout=6) == 0, "SIGTERM was not handled successfully")
                require(time.monotonic() - start < 5, "graceful shutdown exceeded deadline")
                closed(idle)
            finally:
                idle.close()
            with socket.socket() as probe:
                probe.settimeout(1)
                require(probe.connect_ex(("127.0.0.1", service.rpc)) != 0, "RPC listener survived shutdown")
        check(service.name + ":sigterm_graceful_shutdown", graceful)
    else:
        check(service.name + ":graceful_shutdown", None,
              "Windows hidden subprocess has no safely addressable console; terminate is not a graceful signal")


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--binary", type=Path, default=ROOT / "target/debug" /
                        ("hive-service.exe" if os.name == "nt" else "hive-service"))
    parser.add_argument("--output", type=Path, help="new report file; existing files rejected")
    args = parser.parse_args()
    run = Path(tempfile.mkdtemp(prefix="ops-e2e-", dir=ROOT / "target"))
    output = args.output or run / "report.json"
    report = {"status": "running", "run_directory": str(run), "checks": [], "platform": sys.platform,
              "network": "loopback_only", "io_deadline_semantics": "per blocking socket operation"}
    with output.open("x", encoding="utf-8") as stream:
        def save():
            stream.seek(0)
            json.dump(report, stream, indent=2)
            stream.write("\n")
            stream.truncate()
            stream.flush()

        def check(name, call, reason=None):
            if call is None:
                report["checks"].append({"name": name, "status": "skipped", "reason": reason})
                save()
                return
            started = time.monotonic()
            try:
                details = call()
                item = {"name": name, "status": "passed"}
                if details is not None:
                    item["details"] = details
            except Exception as error:
                item = {"name": name, "status": "failed", "error": repr(error)}
            item["seconds"] = time.monotonic() - started
            report["checks"].append(item)
            save()

        try:
            binary = run / args.binary.name
            shutil.copy2(args.binary.resolve(strict=True), binary)
            report["binary_sha256"] = hashlib.sha256(binary.read_bytes()).hexdigest()
            for name in ("hiveserver2", "metastore"):
                service = Service(binary, name, run)
                try:
                    cases(service, check)
                finally:
                    service.close()
            report["status"] = "failed" if any(item["status"] == "failed" for item in report["checks"]) else "passed"
        except Exception as error:
            report.update(status="failed", error=repr(error))
        finally:
            save()
    print(json.dumps({"status": report["status"], "report": str(output)}, ensure_ascii=False))
    return 0 if report["status"] == "passed" else 1


if __name__ == "__main__":
    sys.exit(main())
