#!/usr/bin/env python3
"""Authenticated multi-process execution of decomposable TEXTFILE aggregate SQL.

run --dataset data.json --sql 'SELECT COUNT(*),SUM(amount) FROM events' --output result.json
worker --listen 127.0.0.1:0 --token-file secret --cli /path/to/hive --work-dir /scratch
Remote workers require HTTPS; --worker-config lists url, token_file and optional ca_file.
This is a native shard coordinator, not Tez or LLAP and not a general SQL optimizer.
"""
import argparse
import base64
from collections import deque
from concurrent.futures import ThreadPoolExecutor, wait, FIRST_COMPLETED
from datetime import datetime, timezone
from decimal import Decimal, localcontext
import hashlib
import hmac
from http.server import BaseHTTPRequestHandler, HTTPServer
from http.client import HTTPConnection, HTTPSConnection, HTTPException
import ipaddress
import json
import math
import os
from pathlib import Path
import re
import secrets
import signal
import socket
import ssl
import subprocess
import sys
import tempfile
import threading
import time
from urllib.error import HTTPError
from urllib.parse import urlsplit
import uuid

ROOT = Path(__file__).resolve().parents[1]
TYPES = {"BOOLEAN", "TINYINT", "SMALLINT", "INT", "BIGINT", "FLOAT", "DOUBLE", "STRING"}
INTEGER = {"TINYINT", "SMALLINT", "INT", "BIGINT"}
NUMERIC = INTEGER | {"FLOAT", "DOUBLE"}
MAX_SHARD = 8 * 1024 * 1024
MAX_REQUEST = MAX_SHARD * 2
MAX_RESULT = 4 * 1024 * 1024
MAX_GROUPS = 20000
MAX_SHARDS = 4096
IDENT = r"[A-Za-z_][A-Za-z_0-9]*"
KEYWORDS = {"AND", "OR", "NOT", "IS", "NULL", "TRUE", "FALSE", "LIKE", "IN", "BETWEEN"}


def require(condition, message):
    if not condition:
        raise ValueError(message)


def digest(data):
    return hashlib.sha256(data).hexdigest()


def json_bytes(value):
    return json.dumps(value, ensure_ascii=True, sort_keys=True, separators=(",", ":"), allow_nan=False).encode()


def safe_error(error):
    message = str(error)
    message = re.sub(r"(?i)(password|secret|token|authorization)(\s*[=:]\s*)[^\s,;)}]+", r"\1\2<redacted>", message)
    message = re.sub(r"\b[a-zA-Z][\w+.-]*://[^\s'\"<>]+", "<endpoint>", message)
    message = re.sub(r"[A-Za-z]:[\\/][^\s'\"<>]+|(?<![\w/])/(?:[\w.-]+/)+[\w.-]*", "<path>", message)
    message = re.sub(r"[\x00-\x1f\x7f]", " ", message)
    return {"type": type(error).__name__, "message": message[:700]}


def identifier(value):
    require(isinstance(value, str) and re.fullmatch(IDENT, value) is not None and len(value) <= 128,
            "identifiers must be ASCII letters/digits/underscore, starting with a letter or underscore")
    return value.lower()


def quote(value):
    return "`" + identifier(value) + "`"


def literal(value):
    return "'" + value.replace("\\", "\\\\").replace("'", "\\'") + "'"


def schema_columns(columns):
    require(isinstance(columns, list) and 0 < len(columns) <= 128, "schema requires 1..128 columns")
    result = []
    for item in columns:
        name = identifier(item["name"])
        kind = str(item["type"]).upper()
        require(kind in TYPES and name.upper() not in KEYWORDS, "unsupported column type or reserved identifier")
        require(name not in {entry["name"] for entry in result}, "duplicate column")
        result.append({"name": name, "type": kind})
    return result


def validate_where(text, names):
    # Deliberately no SELECT/FROM, comments, statement separators, UDFs or arbitrary expressions.
    token = re.compile(r"\s+|'(?:[^'\\]|\\.)*'|(?:\d+(?:\.\d*)?|\.\d+)(?:[eE][+-]?\d+)?|"
                       + IDENT + r"|<=|>=|<>|!=|[=<>(),+-]")
    position = 0
    result = []
    while position < len(text):
        matched = token.match(text, position)
        require(matched is not None, "unsupported WHERE token")
        word = matched.group()
        position = matched.end()
        if re.fullmatch(IDENT, word):
            require(word.lower() in names or word.upper() in KEYWORDS, "unknown identifier or unsupported WHERE keyword")
            word = quote(word) if word.lower() in names else word.upper()
        result.append(word)
    require(len(text) <= 8192, "WHERE exceeds 8192 characters")
    return "".join(result)


def plan_query(sql, table, columns):
    require(isinstance(sql, str) and len(sql) <= 16384, "SQL exceeds limit")
    sql = sql.strip()
    if sql.endswith(";"):
        sql = sql[:-1].rstrip()
    # WHERE string literals may contain words FROM/GROUP BY, so first mask their content.
    masked = list(sql)
    for match in re.finditer(r"'(?:[^'\\]|\\.)*'", sql):
        masked[match.start():match.end()] = "~" * (match.end() - match.start())
    match = re.fullmatch(r"\s*SELECT\s+(.+?)\s+FROM\s+(" + IDENT + r")(?:\s+WHERE\s+(.+?))?(?:\s+GROUP\s+BY\s+(.+?))?\s*",
                         "".join(masked), re.IGNORECASE | re.DOTALL)
    require(match is not None, "supported SQL: SELECT group columns and COUNT/SUM/MIN/MAX/AVG FROM one table [WHERE ...] [GROUP BY ...]")
    require(identifier(match.group(2)) == table, "SQL table does not match dataset table")
    select = sql[match.start(1):match.end(1)]
    where = sql[match.start(3):match.end(3)] if match.group(3) is not None else ""
    group_text = sql[match.start(4):match.end(4)] if match.group(4) is not None else ""
    names = {item["name"]: item["type"] for item in columns}
    groups = [identifier(item.strip()) for item in group_text.split(",")] if group_text else []
    require(len(groups) <= 8 and len(groups) == len(set(groups)) and all(name in names for name in groups), "invalid GROUP BY columns")
    projections = []
    for expression in select.split(","):
        expression = expression.strip()
        aggregate = re.fullmatch(r"(COUNT|SUM|MIN|MAX|AVG)\s*\(\s*(\*|" + IDENT + r")\s*\)(?:\s+AS\s+(" + IDENT + r"))?", expression, re.IGNORECASE)
        if aggregate:
            function, column, alias = aggregate.groups()
            function = function.upper()
            column = column.lower()
            require(column in names or (function == "COUNT" and column == "*"), "unknown aggregate column")
            require(function not in {"SUM", "AVG"} or names[column] in NUMERIC, "SUM/AVG require numeric columns")
            projections.append({"function": function, "column": column, "label": alias or expression,
                                "type": "BIGINT" if function == "COUNT" else "DOUBLE" if function == "AVG" else names[column]})
        else:
            selected = re.fullmatch(r"(" + IDENT + r")(?:\s+AS\s+(" + IDENT + r"))?", expression, re.IGNORECASE)
            require(selected is not None and identifier(selected.group(1)) in groups, "nonaggregate SELECT columns must be GROUP BY keys")
            column = identifier(selected.group(1))
            projections.append({"function": "KEY", "column": column, "label": selected.group(2) or column, "type": names[column]})
    require(0 < len(projections) <= 24 and any(item["function"] != "KEY" for item in projections), "query requires 1..24 projections and an aggregate")
    return {"version": 1, "table": table, "columns": columns, "groups": groups, "where": validate_where(where, names), "projections": projections}


def validate_plan(plan):
    require(isinstance(plan, dict) and plan.get("version") == 1, "unsupported plan")
    columns = schema_columns(plan["columns"])
    # Rebuild the restricted logical SQL, then require exact plan equality.
    select = []
    for item in plan["projections"]:
        expression = item["column"] if item["function"] == "KEY" else item["function"] + "(" + item["column"] + ")"
        # Labels are display data; they must not become SQL.
        select.append(expression)
    where = re.sub(r"'(?:[^'\\]|\\.)*'|`(" + IDENT + r")`",
                   lambda matched: matched.group(1) if matched.group(1) is not None else matched.group(), plan["where"])
    sql = "SELECT " + ",".join(select) + " FROM " + identifier(plan["table"])
    if where:
        sql += " WHERE " + where
    if plan["groups"]:
        sql += " GROUP BY " + ",".join(plan["groups"])
    rebuilt = plan_query(sql, identifier(plan["table"]), columns)
    require(rebuilt["where"] == plan["where"] and rebuilt["groups"] == plan["groups"], "invalid normalized plan")
    for original, checked in zip(plan["projections"], rebuilt["projections"]):
        require(all(original[key] == checked[key] for key in ("function", "column", "type")), "invalid aggregate plan")
    return plan


def partial_layout(plan):
    fields = []
    for item in plan["projections"]:
        if item["function"] == "KEY":
            continue
        if item["function"] == "AVG":
            fields.extend([("SUM", item["column"]), ("COUNT", item["column"])])
        else:
            fields.append((item["function"], item["column"]))
    return fields


def worker_sql(plan, table, directory, delimiter, null_value):
    validate_plan(plan)
    encoded = lambda expression: "COALESCE(CONCAT('v',CAST(" + expression + " AS STRING)),'n')"
    output = [encoded(quote(column)) for column in plan["groups"]]
    output.extend(encoded(function + "(" + ("*" if column == "*" else quote(column)) + ")") for function, column in partial_layout(plan))
    schema = ",".join(quote(item["name"]) + " " + item["type"] for item in plan["columns"])
    sql = "CREATE EXTERNAL TABLE " + quote(table) + " (" + schema + ") ROW FORMAT DELIMITED FIELDS TERMINATED BY " + literal(delimiter)
    sql += " STORED AS TEXTFILE LOCATION " + literal(str(directory)) + " TBLPROPERTIES ('external.table.purge'='false','serialization.null.format'=" + literal(null_value) + ");\n"
    sql += "SELECT " + ",".join(output) + " FROM " + quote(table)
    if plan["where"]:
        sql += " WHERE " + plan["where"]
    if plan["groups"]:
        sql += " GROUP BY " + ",".join(quote(item) for item in plan["groups"])
    return sql + ";\nDROP TABLE " + quote(table) + ";\n"


def read_token(path):
    token = Path(path).read_text(encoding="ascii").strip()
    require(32 <= len(token) <= 256 and all(character in "abcdefghijklmnopqrstuvwxyzABCDEFGHIJKLMNOPQRSTUVWXYZ0123456789_-" for character in token), "token file must contain 32..256 URL-safe random characters")
    return token


def loopback(host):
    if host == "localhost":
        return True
    try:
        return ipaddress.ip_address(host).is_loopback
    except ValueError:
        return False


def stop_process(process):
    if os.name == "nt":
        if process.poll() is None:
            subprocess.run(["taskkill", "/PID", str(process.pid), "/T", "/F"], stdout=subprocess.DEVNULL, stderr=subprocess.DEVNULL,
                           timeout=10, creationflags=getattr(subprocess, "CREATE_NO_WINDOW", 0))
    else:
        try:
            os.killpg(process.pid, signal.SIGKILL)
        except ProcessLookupError:
            pass
    try:
        process.wait(timeout=5)
    except subprocess.TimeoutExpired:
        process.kill()
        process.wait(timeout=5)


def run_guard(args):
    """A separate watchdog outlives an abruptly killed worker and reaps its CLI."""
    parent_handle = None
    if os.name != "nt":
        def terminate(signum, frame):
            raise SystemExit(124)
        signal.signal(signal.SIGTERM, terminate)
    if os.name == "nt":
        import ctypes
        from ctypes import wintypes
        kernel = ctypes.WinDLL("kernel32", use_last_error=True)
        kernel.OpenProcess.argtypes = [wintypes.DWORD, wintypes.BOOL, wintypes.DWORD]
        kernel.OpenProcess.restype = wintypes.HANDLE
        kernel.WaitForSingleObject.argtypes = [wintypes.HANDLE, wintypes.DWORD]
        kernel.WaitForSingleObject.restype = wintypes.DWORD
        kernel.CloseHandle.argtypes = [wintypes.HANDLE]
        parent_handle = kernel.OpenProcess(0x00100000, False, args.parent_pid)
        parent_alive = lambda: bool(parent_handle) and kernel.WaitForSingleObject(parent_handle, 0) == 0x102
    else:
        parent_alive = lambda: os.getppid() == args.parent_pid
    child = None
    try:
        if not parent_alive() or time.monotonic() >= args.deadline:
            return 124
        child = subprocess.Popen(args.execute_command, stdin=subprocess.DEVNULL,
                                 creationflags=getattr(subprocess, "CREATE_NO_WINDOW", 0))
        while child.poll() is None:
            if not parent_alive() or time.monotonic() >= args.deadline:
                return 124
            time.sleep(0.01)
        return child.returncode
    finally:
        if child is not None and child.poll() is None:
            child.kill()
            child.wait(timeout=5)
        if parent_handle:
            kernel.CloseHandle(parent_handle)


def execute_task(server, request):
    require(isinstance(request, dict), "task must be an object")
    task_id = request["task_id"]
    require(re.fullmatch(r"[a-f0-9]{32}_[0-9]{1,4}", task_id) is not None, "invalid task id")
    plan = validate_plan(request["plan"])
    require(digest(json_bytes(plan)) == request["plan_sha256"], "plan digest mismatch")
    data = base64.b64decode(request["data"], validate=True)
    require(len(data) <= MAX_SHARD and digest(data) == request["input_sha256"], "shard size/hash mismatch")
    budget = min(float(request["budget_seconds"]), server.task_timeout)
    require(math.isfinite(budget) and budget > 0, "invalid task deadline")
    delimiter, null_value = request["delimiter"], request["null_value"]
    require(isinstance(delimiter, str) and len(delimiter) == 1 and delimiter not in "\r\n\x00", "invalid delimiter")
    require(isinstance(null_value, str) and len(null_value) <= 32 and not any(char in null_value for char in "\r\n\x00"), "invalid NULL marker")
    with tempfile.TemporaryDirectory(prefix="task-", dir=server.work_dir) as temporary:
        root = Path(temporary)
        directory = root / "data"
        directory.mkdir()
        (directory / "part-00000").write_bytes(data)
        table = "hc_" + uuid.uuid4().hex
        script = root / "query.sql"
        script.write_text(worker_sql(plan, table, directory, delimiter, null_value), encoding="utf-8")
        with (root / "stdout").open("w+b") as output, (root / "stderr").open("w+b") as errors:
            deadline = time.monotonic() + budget
            command = [str(server.cli), "--warehouse", str(root / "warehouse"), "--metastore", str(root / "catalog.json"),
                       "--user", "cluster-worker", "--hiveconf", "hive.cli.print.header=false", "--file", str(script)]
            process = subprocess.Popen([sys.executable, str(Path(__file__).resolve()), "guard", "--parent-pid", str(os.getpid()),
                                        "--deadline", str(deadline), "--execute-command"] + command,
                                       stdin=subprocess.DEVNULL, stdout=output, stderr=errors,
                                       creationflags=getattr(subprocess, "CREATE_NO_WINDOW", 0))
            try:
                while process.poll() is None:
                    if time.monotonic() >= deadline + 1:
                        raise TimeoutError("worker SQL deadline exceeded")
                    require(os.fstat(output.fileno()).st_size <= MAX_RESULT and os.fstat(errors.fileno()).st_size <= 65536,
                            "worker output exceeded memory/disk limit")
                    time.sleep(0.01)
                require(os.fstat(output.fileno()).st_size <= MAX_RESULT, "worker result exceeded size limit")
                if process.returncode == 124:
                    raise TimeoutError("worker SQL deadline exceeded")
                if process.returncode:
                    errors.seek(0)
                    raise ValueError("native CLI rejected shard SQL: " + errors.read(4096).decode("utf-8", errors="replace"))
                output.seek(0)
                text = output.read(MAX_RESULT + 1).decode("utf-8", errors="strict")
            finally:
                if process.poll() is None:
                    if os.name == "nt":
                        stop_process(process)
                    else:
                        process.terminate()
                        try:
                            process.wait(timeout=5)
                        except subprocess.TimeoutExpired:
                            process.kill()
                            process.wait(timeout=5)
        lines = text.split("\n")
        if lines and lines[-1] == "":
            lines.pop()
        rows = [line.split("\t") for line in lines]
        require(len(rows) <= MAX_GROUPS, "worker group limit exceeded")
        width = len(plan["groups"]) + len(partial_layout(plan))
        require(all(len(row) == width and all(value == "n" or value.startswith("v") for value in row) for row in rows),
                "ambiguous or malformed tagged CLI output")
        require(bool(plan["groups"]) or len(rows) == 1, "global shard aggregate must return exactly one row")
        return {"status": "ok", "task_id": task_id, "input_sha256": request["input_sha256"], "plan_sha256": request["plan_sha256"], "rows": rows, "worker_pid": os.getpid()}


class WorkerServer(HTTPServer):
    def get_request(self):
        connection, address = super().get_request()
        connection.settimeout(5)
        try:
            if self.tls_context is not None:
                connection = self.tls_context.wrap_socket(connection, server_side=True)
            return connection, address
        except BaseException:
            connection.close()
            raise


class Handler(BaseHTTPRequestHandler):
    protocol_version = "HTTP/1.0"

    def log_message(self, *args):
        pass

    def handle(self):
        self.connection.settimeout(5)
        def expire():
            try:
                self.connection.shutdown(socket.SHUT_RDWR)
            except OSError:
                pass
        timer = threading.Timer(self.server.task_timeout + 10, expire)
        timer.daemon = True
        timer.start()
        try:
            super().handle()
        finally:
            timer.cancel()

    def reply(self, code, value):
        data = json_bytes(value)
        if len(data) > MAX_RESULT:
            code, data = 500, b'{"status":"error","error":{"message":"response exceeds limit"}}'
        self.send_response(code)
        self.send_header("Content-Type", "application/json")
        self.send_header("Content-Length", str(len(data)))
        self.end_headers()
        self.wfile.write(data)

    def authorized(self):
        expected = "Bearer " + self.server.token
        supplied = self.headers.get("Authorization", "")
        if not hmac.compare_digest(supplied.encode("utf-8"), expected.encode("ascii")):
            self.reply(403, {"status": "error", "error": {"message": "authorization rejected"}})
            return False
        return True

    def do_GET(self):
        if self.authorized():
            self.reply(200 if self.path == "/health" else 404, {"status": "ready", "protocol": 1, "pid": os.getpid()})

    def do_POST(self):
        if not self.authorized():
            return
        try:
            require(self.path == "/task", "unknown endpoint")
            require(self.headers.get("Transfer-Encoding") is None, "chunked requests are unsupported")
            size = int(self.headers.get("Content-Length", "-1"))
            require(0 < size <= MAX_REQUEST, "request size exceeds limit")
            data, deadline = bytearray(), time.monotonic() + 10
            while len(data) < size:
                remaining = deadline - time.monotonic()
                if remaining <= 0:
                    raise TimeoutError("request upload deadline exceeded")
                self.connection.settimeout(remaining)
                chunk = self.rfile.read1(min(65536, size - len(data)))
                require(chunk, "incomplete request body")
                data.extend(chunk)
            result = execute_task(self.server, json.loads(data))
            self.reply(200, result)
        except Exception as error:
            try:
                retryable = isinstance(error, TimeoutError)
                self.reply(503 if retryable else 400, {"status": "error", "retryable": retryable, "error": safe_error(error)})
            except (OSError, ValueError):
                pass


def run_worker(args):
    host, separator, port = args.listen.rpartition(":")
    require(separator and host and port.isdigit(), "--listen must be HOST:PORT")
    tls = bool(args.tls_cert or args.tls_key)
    require(loopback(host) or tls, "non-loopback workers require TLS")
    require(not tls or (args.tls_cert and args.tls_key), "TLS requires certificate and key")
    require(not args.client_ca or tls, "client CA requires a TLS listener")
    require(args.work_dir.is_dir(), "worker work directory must already exist")
    server = WorkerServer((host, int(port)), Handler)
    server.tls_context = None
    server.cli = args.cli.resolve(strict=True)
    server.work_dir = args.work_dir.resolve()
    server.token = read_token(args.token_file)
    require(math.isfinite(args.timeout_secs) and 0 < args.timeout_secs <= 3600, "worker timeout must be 0..3600 seconds")
    server.task_timeout = args.timeout_secs
    if tls:
        context = ssl.SSLContext(ssl.PROTOCOL_TLS_SERVER)
        context.minimum_version = ssl.TLSVersion.TLSv1_2
        context.load_cert_chain(args.tls_cert, args.tls_key)
        if args.client_ca:
            context.load_verify_locations(args.client_ca)
            context.verify_mode = ssl.CERT_REQUIRED
        server.tls_context = context
    ready = {"protocol": 1, "pid": os.getpid(), "port": server.server_port, "tls": tls}
    if args.ready_file:
        temporary = args.ready_file.with_suffix(".tmp")
        temporary.write_bytes(json_bytes(ready))
        temporary.replace(args.ready_file)
    print(json.dumps(ready), flush=True)
    try:
        server.serve_forever(poll_interval=0.1)
    finally:
        server.server_close()


class Endpoint:
    def __init__(self, name, url, token_file, ca_file=None, client_cert=None, client_key=None):
        parsed = urlsplit(url)
        require(parsed.scheme in {"http", "https"} and parsed.hostname and not parsed.username and not parsed.password
                and parsed.path in {"", "/"} and not parsed.query and not parsed.fragment, "worker URL must be a plain http(s) origin")
        require(parsed.scheme == "https" or loopback(parsed.hostname), "remote worker transport must use verified HTTPS")
        require(bool(client_cert) == bool(client_key), "client certificate and key must be supplied together")
        require(parsed.scheme == "https" or not (ca_file or client_cert), "CA/client certificates require HTTPS")
        self.name, self.url = name, url.rstrip("/")
        self.host, self.port = parsed.hostname, parsed.port
        self.token = read_token(token_file)
        self.context = ssl.create_default_context(cafile=str(ca_file) if ca_file else None) if parsed.scheme == "https" else None
        if client_cert:
            require(self.context is not None and client_key is not None, "client certificate requires HTTPS and key")
            self.context.load_cert_chain(client_cert, client_key)
        self.process = None

    def rpc(self, path, value=None, timeout=10):
        connection = HTTPSConnection(self.host, self.port, timeout=timeout, context=self.context) if self.context else HTTPConnection(self.host, self.port, timeout=timeout)
        timer = None
        try:
            connection.connect()
            wire = connection.sock
            def expire():
                try:
                    wire.shutdown(socket.SHUT_RDWR)
                except OSError:
                    pass
            timer = threading.Timer(timeout, expire)
            timer.daemon = True
            timer.start()
            connection.request("POST" if value is not None else "GET", path,
                               body=json_bytes(value) if value is not None else None,
                               headers={"Authorization": "Bearer " + self.token, "Content-Type": "application/json"})
            response = connection.getresponse()
            data = response.read(MAX_RESULT + 1)
            require(len(data) <= MAX_RESULT, "worker response exceeds limit")
            result = json.loads(data)
            if response.status != 200:
                raise HTTPError(self.url + path, response.status, str(result.get("error", {}).get("message", "task rejected"))[:700], response.headers, None)
            return result
        finally:
            if timer:
                timer.cancel()
            connection.close()


class Cluster:
    """Coordinator owns local processes; externally configured workers remain independent."""
    def __init__(self, cli, local_workers, config, root, task_timeout=30, query_deadline=None):
        self.root, self.endpoints, self.logs = root, [], []
        try:
            if config:
                entries = json.loads(Path(config).read_text(encoding="utf-8"))
                require(isinstance(entries, list) and len(entries) <= 32, "worker configuration must be a list with at most 32 entries")
                for index, entry in enumerate(entries):
                    self.endpoints.append(Endpoint("remote_" + str(index), entry["url"], entry["token_file"], entry.get("ca_file"), entry.get("client_cert"), entry.get("client_key")))
            require(0 <= local_workers <= 32 and local_workers + len(self.endpoints) <= 32, "cluster supports 1..32 workers")
            for index in range(local_workers):
                work = root / ("worker_" + str(index))
                work.mkdir()
                secret = work / "token"
                secret.write_text(secrets.token_urlsafe(32), encoding="ascii")
                secret.chmod(0o600)
                ready = work / "ready.json"
                log = (work / "worker.log").open("w+b")
                self.logs.append(log)
                process = subprocess.Popen([sys.executable, str(Path(__file__).resolve()), "worker", "--listen", "127.0.0.1:0",
                                            "--token-file", str(secret), "--cli", str(cli), "--work-dir", str(work), "--ready-file", str(ready),
                                            "--timeout-secs", str(task_timeout)], stdout=log, stderr=subprocess.STDOUT,
                                           start_new_session=os.name != "nt", creationflags=getattr(subprocess, "CREATE_NO_WINDOW", 0))
                deadline = min(time.monotonic() + 15, query_deadline if query_deadline is not None else math.inf)
                try:
                    while not ready.is_file():
                        require(process.poll() is None, "local worker exited during startup")
                        if time.monotonic() >= deadline:
                            raise TimeoutError("worker startup exceeded 15 seconds")
                        time.sleep(0.02)
                    detail = json.loads(ready.read_bytes())
                    endpoint = Endpoint("local_" + str(index), "http://127.0.0.1:" + str(detail["port"]), secret)
                    endpoint.process = process
                    self.endpoints.append(endpoint)
                except BaseException:
                    stop_process(process)
                    raise
            require(self.endpoints, "at least one worker is required")
        except BaseException:
            self.close()
            raise

    def close(self):
        for endpoint in self.endpoints:
            if endpoint.process is not None:
                stop_process(endpoint.process)
        for log in self.logs:
            log.close()


def snapshot_dataset(path, destination, target_bytes, max_input, query_deadline=None):
    manifest_path = path.resolve(strict=True)
    dataset = json.loads(manifest_path.read_text(encoding="utf-8"))
    require(dataset.get("format_version") == 1, "unsupported manifest version")
    columns = schema_columns(dataset["columns"])
    table = identifier(dataset.get("table", "dataset"))
    directory = Path(dataset.get("directory", manifest_path.parent))
    if not directory.is_absolute():
        directory = manifest_path.parent / directory
    directory = directory.resolve(strict=True)
    files = dataset.get("files")
    if files is None:
        files = [{"path": item.name} for item in sorted(directory.iterdir()) if not item.name.startswith((".", "_"))
                 and item.is_file() and item.resolve() != manifest_path]
    require(isinstance(files, list) and 0 < len(files) <= 4096, "dataset requires 1..4096 files")
    require(1 <= target_bytes <= MAX_SHARD, "shard bytes must be 1..8MiB")
    require(0 < max_input <= 8 * 1024**3, "max input must be 1 byte..8GiB")
    shards, sources, chunk, total, source_paths = [], [], bytearray(), 0, set()
    def flush():
        nonlocal chunk
        require(len(shards) < MAX_SHARDS, "dataset exceeds 4096 shards; increase shard size or reduce input")
        file = destination / ("shard_" + str(len(shards)))
        file.write_bytes(chunk)
        shards.append({"id": len(shards), "path": file, "bytes": len(chunk), "sha256": digest(chunk)})
        chunk = bytearray()
    for item in files:
        source = Path(item["path"])
        if not source.is_absolute():
            source = directory / source
        require(not source.is_symlink() and source.is_file(), "input must be a regular file without a symlink")
        resolved = source.resolve()
        require(resolved not in source_paths, "dataset contains the same source file more than once")
        source_paths.add(resolved)
        before = source.stat()
        hasher, count = hashlib.sha256(), 0
        with source.open("rb") as stream:
            while True:
                if query_deadline is not None and time.monotonic() >= query_deadline:
                    raise TimeoutError("coordinator deadline exceeded while snapshotting input")
                line = stream.readline(MAX_SHARD + 1)
                if not line:
                    break
                hasher.update(line)
                count += len(line)
                total += len(line)
                require(total <= max_input and len(line) <= MAX_SHARD, "input or TEXTFILE record exceeds size limit")
                if not line.endswith(b"\n"):
                    line += b"\n"
                require(len(line) <= MAX_SHARD, "TEXTFILE record exceeds shard size limit")
                if chunk and len(chunk) + len(line) > target_bytes:
                    flush()
                chunk.extend(line)
        after = source.stat()
        require((before.st_size, before.st_mtime_ns) == (after.st_size, after.st_mtime_ns), "input changed while snapshotting")
        require(item.get("sha256", hasher.hexdigest()) == hasher.hexdigest(), "input SHA256 mismatch")
        require(item.get("bytes", count) == count, "input size mismatch")
        sources.append({"name": source.name, "bytes": count, "sha256": hasher.hexdigest()})
    if chunk or not shards:
        flush()
    delimiter = dataset.get("delimiter", "\t")
    null_value = dataset.get("null_value", "\\N")
    require(isinstance(delimiter, str) and len(delimiter) == 1 and delimiter not in "\r\n\x00", "invalid delimiter")
    require(isinstance(null_value, str) and len(null_value) <= 32 and not any(char in null_value for char in "\r\n\x00"), "invalid null marker")
    return {"table": table, "columns": columns, "delimiter": delimiter, "null_value": null_value, "sources": sources}, shards


def decode_cell(value, kind):
    require(isinstance(value, str) and (value == "n" or value.startswith("v")), "invalid tagged value")
    if value == "n":
        return None
    value = value[1:]
    if kind == "STRING":
        return value
    if kind == "BOOLEAN":
        require(value in {"true", "false"}, "invalid boolean partial")
        return value == "true"
    if kind in INTEGER:
        require(re.fullmatch(r"-?\d+", value) is not None and len(value) <= 21, "invalid integer partial")
        result = int(value)
        require(-(2**63) <= result < 2**63, "integer partial exceeds BIGINT")
        return result
    number = Decimal(value)
    require(number.is_finite() and len(value) <= 128, "invalid floating partial")
    return number


class Merger:
    def __init__(self, plan):
        self.plan = plan
        self.groups = {}
        self.names = {item["name"]: item["type"] for item in plan["columns"]}
        self.layout = partial_layout(plan)
        self.bytes = 0

    def add(self, rows):
        require(isinstance(rows, list) and len(rows) <= MAX_GROUPS, "invalid partial row count")
        seen = set()
        for row in rows:
            require(isinstance(row, list) and len(row) == len(self.plan["groups"]) + len(self.layout), "invalid partial width")
            key = tuple(decode_cell(value, self.names[column]) for value, column in zip(row, self.plan["groups"]))
            require(key not in seen, "duplicate group in one shard result")
            seen.add(key)
            if key not in self.groups:
                self.bytes += sum(len(str(value)) + 128 for value in key) + len(self.layout) * 128
                require(len(self.groups) < MAX_GROUPS and self.bytes <= 32 * 1024**2, "coordinator result memory/group limit exceeded")
                self.groups[key] = [None] * len(self.layout)
            state = self.groups[key]
            for index, (function, column) in enumerate(self.layout):
                kind = "BIGINT" if function == "COUNT" else self.names[column]
                value = decode_cell(row[len(key) + index], kind)
                if function == "COUNT":
                    require(value is not None and value >= 0, "invalid COUNT partial")
                if value is None:
                    continue
                if function in {"COUNT", "SUM"}:
                    state[index] = value if state[index] is None else state[index] + value
                elif state[index] is None:
                    state[index] = value
                elif function == "MIN":
                    state[index] = min(state[index], value)
                else:
                    state[index] = max(state[index], value)

    def finish(self):
        output = []
        for key, state in self.groups.items():
            row, offset = [], 0
            for item in self.plan["projections"]:
                if item["function"] == "KEY":
                    value = key[self.plan["groups"].index(item["column"])]
                elif item["function"] == "AVG":
                    total, count = state[offset:offset + 2]
                    value = None if not count else float(total / count)
                    offset += 2
                else:
                    value = state[offset]
                    offset += 1
                if isinstance(value, Decimal):
                    value = float(value)
                if isinstance(value, float):
                    require(math.isfinite(value), "merged floating result overflow")
                if item["type"] in INTEGER and value is not None:
                    require(-(2**63) <= value < 2**63, "merged integer result overflow")
                row.append(value)
            output.append(row)
        output.sort(key=lambda row: json.dumps(row, ensure_ascii=True, separators=(",", ":")))
        require(len(json_bytes(output)) <= MAX_RESULT, "final result exceeds output limit")
        return output


def schedule(cluster, dataset, shards, plan, retries, timeout, task_timeout, report, save=lambda: None):
    require(0 <= retries <= 8, "retries must be 0..8")
    require(math.isfinite(timeout) and math.isfinite(task_timeout) and timeout > 0 and task_timeout > 0, "timeouts must be finite and positive")
    deadline = time.monotonic() + timeout
    pending = deque((shard, 0) for shard in shards)
    idle, active, completed = deque(cluster.endpoints), {}, set()
    job_id = uuid.uuid4().hex
    plan_sha = digest(json_bytes(plan))
    merger = Merger(plan)
    report.update(job_id=job_id, shard_count=len(shards), attempts=[], completed_shards=0)
    pool = ThreadPoolExecutor(max_workers=len(cluster.endpoints))
    def request(endpoint, shard, budget):
        payload = {"task_id": job_id + "_" + str(shard["id"]), "plan": plan, "plan_sha256": plan_sha,
                   "input_sha256": shard["sha256"], "data": base64.b64encode(shard["path"].read_bytes()).decode("ascii"),
                   "delimiter": dataset["delimiter"], "null_value": dataset["null_value"], "budget_seconds": budget}
        return endpoint.rpc("/task", payload, timeout=budget + 2)
    try:
        with localcontext() as decimal_context:
            decimal_context.prec = 1000
            while pending or active:
                remaining = deadline - time.monotonic()
                if remaining <= 0:
                    raise TimeoutError("coordinator query deadline exceeded; no result published")
                while pending and idle:
                    shard, attempt = pending.popleft()
                    endpoint = idle.popleft()
                    budget = min(task_timeout, max(0.001, deadline - time.monotonic()))
                    future = pool.submit(request, endpoint, shard, budget)
                    active[future] = endpoint, shard, attempt
                require(active, "no healthy workers remain; no result published")
                done, _ = wait(active, timeout=min(0.2, remaining), return_when=FIRST_COMPLETED)
                for future in done:
                    endpoint, shard, attempt = active.pop(future)
                    event = {"shard": shard["id"], "worker": endpoint.name, "attempt": attempt + 1}
                    try:
                        result = future.result()
                        require(result.get("status") == "ok", "worker did not return success")
                        require(result.get("task_id") == job_id + "_" + str(shard["id"]) and result.get("input_sha256") == shard["sha256"]
                                and result.get("plan_sha256") == plan_sha, "worker returned mismatched task/plan/input identity")
                        require(shard["id"] not in completed, "duplicate shard completion")
                        merger.add(result["rows"])
                        completed.add(shard["id"])
                        event.update(status="ok", worker_pid=result.get("worker_pid"))
                        idle.append(endpoint)
                    except HTTPError as error:
                        if error.code == 503:
                            event.update(status="node_failure", error=safe_error(error), retryable=True)
                            if attempt >= retries:
                                report["attempts"].append(event)
                                save()
                                raise ValueError("shard exhausted retry budget after worker timeout; no result published") from error
                            pending.appendleft((shard, attempt + 1))
                        else:
                            # Application/auth/plan errors cannot be repaired by retrying.
                            event.update(status="error", error=safe_error(error), retryable=False)
                            report["attempts"].append(event)
                            save()
                            raise ValueError("worker rejected the task (authorization, SQL, input or resource limit); no result published") from error
                    except (OSError, TimeoutError, HTTPException) as error:
                        event.update(status="node_failure", error=safe_error(error), retryable=True)
                        if attempt >= retries:
                            report["attempts"].append(event)
                            save()
                            raise ValueError("shard exhausted retry budget; no result published") from error
                        pending.appendleft((shard, attempt + 1))
                        # Failed endpoints are removed from scheduling; retry on a surviving node.
                    report["attempts"].append(event)
                    report["completed_shards"] = len(completed)
                    save()
            require(completed == {shard["id"] for shard in shards}, "missing shard completion; no result published")
            rows = merger.finish()
            if time.monotonic() >= deadline:
                raise TimeoutError("coordinator deadline exceeded during merge; no result published")
            return rows
    finally:
        for future in active:
            future.cancel()
        # Outstanding read-only remote tasks stop at their per-task deadline.
        # Local processes (and their CLI children) are killed by Cluster.close.
        pool.shutdown(wait=False, cancel_futures=True)


def parser():
    result = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    sub = result.add_subparsers(dest="command", required=True)
    guard = sub.add_parser("guard", help=argparse.SUPPRESS)
    guard.add_argument("--parent-pid", type=int, required=True)
    guard.add_argument("--deadline", type=float, required=True)
    guard.add_argument("--execute-command", nargs=argparse.REMAINDER, required=True)
    worker = sub.add_parser("worker", help="independent authenticated native SQL worker")
    worker.add_argument("--listen", default="127.0.0.1:0")
    worker.add_argument("--cli", type=Path, required=True)
    worker.add_argument("--token-file", type=Path, required=True)
    worker.add_argument("--work-dir", type=Path, required=True)
    worker.add_argument("--ready-file", type=Path)
    worker.add_argument("--timeout-secs", type=float, default=30)
    worker.add_argument("--tls-cert", type=Path)
    worker.add_argument("--tls-key", type=Path)
    worker.add_argument("--client-ca", type=Path)
    run = sub.add_parser("run", help="snapshot, schedule, retry and atomically merge one SQL query")
    run.add_argument("--dataset", type=Path, required=True)
    run.add_argument("--sql", required=True)
    run.add_argument("--output", type=Path, required=True, help="new report; existing files rejected")
    run.add_argument("--cli", type=Path, default=ROOT / "target/debug" / ("hive.exe" if os.name == "nt" else "hive"))
    run.add_argument("--local-workers", type=int, default=None)
    run.add_argument("--worker-config", type=Path)
    run.add_argument("--shard-bytes", type=int, default=1024 * 1024)
    run.add_argument("--max-input-bytes", type=int, default=1024**3)
    run.add_argument("--retries", type=int, default=2)
    run.add_argument("--timeout-secs", type=float, default=120)
    run.add_argument("--task-timeout-secs", type=float, default=30)
    return result


def main():
    args = parser().parse_args()
    if args.command == "guard":
        return run_guard(args)
    if args.command == "worker":
        run_worker(args)
        return 0
    if not (math.isfinite(args.timeout_secs) and 0 < args.timeout_secs <= 86400 and
            math.isfinite(args.task_timeout_secs) and 0 < args.task_timeout_secs <= 3600 and 0 <= args.retries <= 8):
        raise ValueError("query timeout must be 0..86400, task timeout 0..3600 seconds, retries 0..8")
    query_deadline = time.monotonic() + args.timeout_secs
    report = {"format_version": 1, "engine": "native_cli_shard_aggregate", "status": "running", "sql": args.sql,
              "started_utc": datetime.now(timezone.utc).isoformat(), "result_published": False}
    # Progress reports contain counts/errors only, never partially merged values.
    with args.output.open("x", encoding="utf-8"):
        pass
    def save():
        temporary = args.output.with_name(args.output.name + "." + uuid.uuid4().hex + ".tmp")
        try:
            temporary.write_bytes(json_bytes(report) + b"\n")
            temporary.replace(args.output)
        finally:
            if temporary.exists():
                temporary.unlink()
    try:
        save()
        with tempfile.TemporaryDirectory(prefix="hive-cluster-") as temporary:
            root = Path(temporary)
            snapshots = root / "shards"
            snapshots.mkdir()
            dataset, shards = snapshot_dataset(args.dataset, snapshots, args.shard_bytes, args.max_input_bytes, query_deadline)
            plan = plan_query(args.sql, dataset["table"], dataset["columns"])
            report["dataset"] = {"table": dataset["table"], "columns": dataset["columns"], "snapshot_sources": dataset["sources"]}
            report["plan"] = plan
            local = args.local_workers if args.local_workers is not None else (0 if args.worker_config else 3)
            cluster = Cluster(args.cli.resolve(strict=True) if local else args.cli, local, args.worker_config, root, args.task_timeout_secs, query_deadline)
            report["workers"] = [{"name": endpoint.name, "pid": endpoint.process.pid if endpoint.process else None,
                                  "transport": urlsplit(endpoint.url).scheme} for endpoint in cluster.endpoints]
            try:
                remaining = query_deadline - time.monotonic()
                if remaining <= 0:
                    raise TimeoutError("coordinator deadline exceeded during startup")
                rows = schedule(cluster, dataset, shards, plan, args.retries, remaining, args.task_timeout_secs, report, save)
            finally:
                cluster.close()
            report.update(status="passed", result_published=True, columns=[item["label"] for item in plan["projections"]], rows=rows)
    except Exception as error:
        report.update(status="failed", result_published=False, error=safe_error(error))
        report.pop("rows", None)
    finally:
        report["finished_utc"] = datetime.now(timezone.utc).isoformat()
        save()
    print(json.dumps({"status": report["status"], "result_published": report["result_published"], "report": str(args.output.resolve())}))
    return 0 if report["status"] == "passed" else 1


if __name__ == "__main__":
    try:
        sys.exit(main())
    except Exception as error:
        print(json.dumps({"status": "failed", "error": safe_error(error)}), file=sys.stderr)
        sys.exit(1)
