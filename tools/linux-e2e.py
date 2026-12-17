"""Python 3.9+ standard-library Linux/non-root service persistence and SIGTERM E2E.

Usage: python3 tools/linux-e2e.py --binary ./hive-service --hive ./hive
Optional --temp-dir is an existing parent for an owned temporary directory.
JSON is printed to stdout; --output also reserves a new persistent report file.
No third-party clients, containers, downloads or remote endpoints are used.
"""
import argparse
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
import urllib.request


def require(condition, message):
    if not condition:
        raise AssertionError(message)


def value(kind, data):
    return kind, data


def string(data):
    return value(11, data.encode("utf-8"))


def object_value(fields):
    return value(12, fields)


def encode(item):
    kind, data = item
    if kind in (2, 3, 6, 8, 10, 4):
        return struct.pack({2: "!b", 3: "!b", 6: "!h", 8: "!i", 10: "!q", 4: "!d"}[kind], data)
    if kind == 11:
        return struct.pack("!i", len(data)) + data
    if kind == 12:
        return b"".join(struct.pack("!bh", child[0], key) + encode(child)
                        for key, child in sorted(data.items())) + b"\0"
    if kind in (14, 15):
        element, items = data
        return struct.pack("!bi", element, len(items)) + b"".join(encode((element, item)) for item in items)
    if kind == 13:
        key, val, pairs = data
        return struct.pack("!bbi", key, val, len(pairs)) + b"".join(
            encode((key, k)) + encode((val, v)) for k, v in pairs)
    raise ValueError("unsupported Thrift type")


class Client:
    """Small bounded BinaryProtocol client for the pinned service methods."""
    def __init__(self, port):
        self.socket = socket.create_connection(("127.0.0.1", port), timeout=5)
        self.socket.settimeout(5)
        self.seq = 0

    def close(self):
        self.socket.close()

    def read(self, count):
        require(0 <= count <= 1024 * 1024 and count <= self.budget, "response exceeds byte bound")
        self.budget -= count
        chunks = bytearray()
        while len(chunks) < count:
            part = self.socket.recv(count - len(chunks))
            if not part:
                raise EOFError("RPC response ended early")
            chunks.extend(part)
        return bytes(chunks)

    def unpack(self, form):
        return struct.unpack(form, self.read(struct.calcsize(form)))[0]

    def decode(self, kind, depth=0):
        require(depth < 32, "response nesting exceeds bound")
        if kind in (2, 3, 6, 8, 10, 4):
            return self.unpack({2: "!b", 3: "!b", 6: "!h", 8: "!i", 10: "!q", 4: "!d"}[kind])
        if kind == 11:
            return self.read(self.unpack("!i"))
        if kind == 12:
            fields = {}
            while True:
                child = self.unpack("!b")
                if child == 0:
                    return fields
                key = self.unpack("!h")
                require(key not in fields, "duplicate response field")
                fields[key] = (child, self.decode(child, depth + 1))
        if kind in (14, 15):
            element, count = self.unpack("!b"), self.unpack("!i")
            require(0 <= count <= 100000, "invalid response collection count")
            return element, [self.decode(element, depth + 1) for _ in range(count)]
        if kind == 13:
            key, val, count = self.unpack("!b"), self.unpack("!b"), self.unpack("!i")
            require(0 <= count <= 100000, "invalid response map count")
            return key, val, [(self.decode(key, depth + 1), self.decode(val, depth + 1)) for _ in range(count)]
        raise ValueError("unknown response type")

    def call(self, method, fields):
        self.seq += 1
        name = method.encode("ascii")
        self.socket.sendall(struct.pack("!II", 0x80010001, len(name)) + name +
                            struct.pack("!i", self.seq) + encode(object_value(fields)))
        self.budget = 1024 * 1024
        header = self.unpack("!I")
        require(header in (0x80010002, 0x80010003), "invalid response version/type")
        reply_name = self.read(self.unpack("!i"))
        require(reply_name == name and self.unpack("!i") == self.seq, "RPC response identity mismatch")
        result = self.decode(12)
        require(header != 0x80010003, "RPC returned an application exception")
        return result

    def hs(self, method, request):
        reply = self.call(method, {1: object_value(request)})
        response = reply[0][1]
        status = response[1][1]
        message = status.get(5, (11, b""))[1].decode("utf-8", errors="replace")
        require(status[1][1] in (0, 1), method + " failed: " + message)
        return response

    def open(self):
        return self.hs("OpenSession", {1: value(8, 5), 2: string("linux-e2e")})[3]

    def sql(self, session, sql, fetch=False):
        response = self.hs("ExecuteStatement", {1: session, 2: string(sql), 4: value(2, 0)})
        operation = response.get(2)
        require(operation is not None, "missing operation handle")
        try:
            if not fetch:
                return []
            result = []
            while True:
                response = self.hs("FetchResults", {1: operation, 2: value(8, 0), 3: value(10, 100)})
                rowset = response[3][1]
                columns = rowset.get(3, (15, (12, [])))[1][1]
                if not columns:
                    break
                values = []
                for column in columns:
                    require(len(column) == 1, "invalid column union")
                    typed = next(iter(column.values()))[1]
                    element, data = typed[1][1]
                    nulls = typed[2][1]
                    converted = []
                    for index, cell in enumerate(data):
                        is_null = index // 8 < len(nulls) and nulls[index // 8] & (1 << (index % 8))
                        converted.append(None if is_null else cell.decode("utf-8") if element == 11 else cell)
                    values.append(converted)
                require(len({len(column) for column in values}) == 1, "column sizes differ")
                rows = [list(row) for row in zip(*values)]
                if not rows:
                    break
                result.extend(rows)
                require(len(result) < 1000, "unexpected result volume")
            return result
        finally:
            self.hs("CloseOperation", {1: operation})


class Server:
    def __init__(self, binary, service, run, cycle):
        self.log = run / (service + "-" + str(cycle) + ".stderr")
        self.sink = self.log.open("xb")
        self.process = subprocess.Popen([str(binary), service, "--listen", "127.0.0.1:0",
            "--admin-listen", "127.0.0.1:0", "--warehouse", str(run / "warehouse"),
            "--metastore", str(run / "catalog.json"), "--io-timeout-secs", "1",
            "--shutdown-grace-secs", "3"], stdout=subprocess.PIPE, stderr=self.sink, text=True)
        lines = queue.Queue()

        def reader():
            for line in self.process.stdout:
                lines.put(line.strip())
            lines.put(None)
        self.thread = threading.Thread(target=reader, daemon=True)
        self.thread.start()
        try:
            ports = []
            for prefix in ("listening", "admin"):
                line = lines.get(timeout=20)
                match = re.fullmatch(prefix + r" 127\.0\.0\.1:(\d+)", line or "")
                require(match is not None, "missing service startup announcement")
                ports.append(int(match[1]))
            self.rpc, self.admin = ports
        except BaseException:
            self.close()
            raise

    def close(self):
        if self.process.poll() is None:
            self.process.kill()
        self.process.wait(timeout=5)
        self.thread.join(timeout=1)
        self.process.stdout.close()
        self.sink.close()

    def http(self, path):
        opener = urllib.request.build_opener(urllib.request.ProxyHandler({}))
        with opener.open("http://127.0.0.1:" + str(self.admin) + path, timeout=3) as response:
            require(response.status == 200, "monitoring status differs")
            return response.read(65536).decode("utf-8")

    def active(self):
        for line in self.http("/metrics").splitlines():
            if line.startswith("hive_connections_active "):
                return int(line.split()[1])
        raise AssertionError("missing active connection metric")

    def idle_release(self):
        sock = socket.create_connection(("127.0.0.1", self.rpc), timeout=3)
        try:
            deadline = time.monotonic() + 0.75
            while self.active() != 1 and time.monotonic() < deadline:
                time.sleep(0.01)
            require(self.active() == 1, "idle connection was not admitted")
            sock.settimeout(4)
            try:
                require(sock.recv(1) == b"", "idle connection returned unexpected data")
            except ConnectionResetError:
                pass
            deadline = time.monotonic() + 3
            while self.active() != 0 and time.monotonic() < deadline:
                time.sleep(0.01)
            require(self.active() == 0, "idle connection slot was not released")
        finally:
            sock.close()

    def stop(self):
        idle = socket.create_connection(("127.0.0.1", self.rpc), timeout=3)
        try:
            deadline = time.monotonic() + 0.75
            while self.active() != 1 and time.monotonic() < deadline:
                time.sleep(0.01)
            require(self.active() == 1, "shutdown idle connection was not admitted")
            started = time.monotonic()
            self.process.send_signal(signal.SIGTERM)
            code = self.process.wait(timeout=6)
            require(code == 0, "SIGTERM did not produce exit status zero")
            require(time.monotonic() - started < 5, "SIGTERM shutdown exceeded deadline")
            idle.settimeout(2)
            try:
                require(idle.recv(1) == b"", "shutdown did not close idle client")
            except ConnectionResetError:
                pass
            for port in (self.rpc, self.admin):
                with socket.socket() as probe:
                    probe.settimeout(1)
                    require(probe.connect_ex(("127.0.0.1", port)) != 0, "listener survived SIGTERM")
            return {"exit_code": code, "seconds": round(time.monotonic() - started, 4),
                    "idle_connection_closed": True, "rpc_and_admin_closed": True}
        finally:
            idle.close()


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--binary", type=Path, required=True)
    parser.add_argument("--hive", type=Path, help="optional CLI for an additional independent persistence check")
    parser.add_argument("--temp-dir", type=Path, help="existing parent for owned temporary files")
    parser.add_argument("--output", type=Path, help="new durable report file; existing files rejected")
    args = parser.parse_args()
    report = {"format_version": 1, "status": "running", "checks": [], "python": sys.version.split()[0],
              "network": "loopback_only", "platform": sys.platform, "uid": os.geteuid() if hasattr(os, "geteuid") else None,
              "gid": os.getegid() if hasattr(os, "getegid") else None}
    output = args.output.open("x", encoding="utf-8") if args.output else None
    owned = None

    def redact(text):
        if owned:
            text = text.replace(str(owned), "<temporary>")
        return text

    def check(name, call):
        start = time.monotonic()
        try:
            details = call()
            item = {"name": name, "status": "passed"}
            if details is not None:
                item["details"] = details
        except Exception as error:
            report["checks"].append({"name": name, "status": "failed", "error": redact(str(error))})
            raise
        item["seconds"] = round(time.monotonic() - start, 4)
        report["checks"].append(item)

    try:
        require(os.name == "posix" and sys.platform.startswith("linux"), "this suite requires Linux SIGTERM semantics")
        require(os.geteuid() != 0 and os.getuid() != 0, "run this suite as an actual non-root user")
        with tempfile.TemporaryDirectory(prefix="hive-linux-e2e-", dir=args.temp_dir) as directory:
            owned = Path(directory).resolve()
            binary = owned / "hive-service"
            shutil.copy2(args.binary.resolve(strict=True), binary)
            report["binary_sha256"] = hashlib.sha256(binary.read_bytes()).hexdigest()
            expected = [[1, "persisted-a"], [2, "persisted-b"]]
            for cycle in (1, 2):
                for service in ("hiveserver2", "metastore"):
                    server = Server(binary, service, owned, cycle)
                    prefix = service + ":cycle_" + str(cycle)
                    try:
                        def health_ready():
                            require(server.http("/healthz").strip() == "ok", "health content differs")
                            require(server.http("/readyz").strip() == "ready", "readiness content differs")
                            return {"health_http_status": 200, "ready_http_status": 200}
                        check(prefix + ":health_ready", health_ready)
                        check(prefix + ":idle_slot_release", server.idle_release)

                        def data_check():
                            client = Client(server.rpc)
                            try:
                                if service == "hiveserver2":
                                    session = client.open()
                                    try:
                                        if cycle == 1:
                                            client.sql(session, "CREATE TABLE linux_persist (id INT, payload STRING)")
                                            client.sql(session, "INSERT INTO linux_persist VALUES (1, 'persisted-a'), (2, 'persisted-b')")
                                        rows = client.sql(session, "SELECT id, payload FROM linux_persist ORDER BY id", True)
                                        require(rows == expected, "persisted SQL rows differ after service restart")
                                        return {"rows": rows, "restarted": cycle == 2}
                                    finally:
                                        client.hs("CloseSession", {1: session})
                                databases = client.call("get_all_databases", {})
                                require(b"default" in databases[0][1][1], "HMS default database missing")
                                tables = client.call("get_all_tables", {1: string("default")})
                                require(b"linux_persist" in tables[0][1][1], "HMS cannot see persisted HS2 table")
                                return {"persisted_table_visible": True, "restarted": cycle == 2}
                            finally:
                                client.close()
                        check(prefix + ":shared_catalog_and_rows", data_check)
                        # Wait for the just-closed RPC worker to release its slot.
                        deadline = time.monotonic() + 3
                        while server.active() != 0 and time.monotonic() < deadline:
                            time.sleep(0.01)
                        check(prefix + ":sigterm_with_idle_client", server.stop)
                    except Exception:
                        server.sink.flush()
                        report["service_diagnostic"] = redact(server.log.read_text(errors="replace")[-4000:])
                        raise
                    finally:
                        server.close()
                if args.hive and cycle == 1:
                    def cli_check():
                        hive = owned / "hive"
                        shutil.copy2(args.hive.resolve(strict=True), hive)
                        result = subprocess.run([str(hive), "--warehouse", str(owned / "warehouse"),
                            "--metastore", str(owned / "catalog.json"), "-e",
                            "SELECT id, payload FROM linux_persist ORDER BY id"], capture_output=True, text=True, timeout=15)
                        require(result.returncode == 0, "CLI persistence query failed: " + redact(result.stderr[-1000:]))
                        require(result.stdout.splitlines() == ["1\tpersisted-a", "2\tpersisted-b"], "CLI persistent rows differ")
                        return {"rows_verified": 2}
                    check("cli:independent_persistent_rows", cli_check)
            report["status"] = "passed"
    except Exception as error:
        report.update(status="failed", error=redact(str(error)))
    finally:
        rendered = json.dumps(report, indent=2)
        if output:
            output.write(rendered + "\n")
            output.close()
        print(rendered)
    return 0 if report["status"] == "passed" else 1


if __name__ == "__main__":
    sys.exit(main())
