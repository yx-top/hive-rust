#!/usr/bin/env python3
"""Delegate one query to an existing Apache Hive HS2 backend, with no local fallback.

--engine tez/llap sets and reads back engine settings before executing user SQL.
This client does not implement Tez or LLAP, and settings alone do not prove that
a particular query launched a Tez DAG or was scheduled into LLAP daemons.
"""
import argparse
from datetime import datetime, timezone
import getpass
import importlib.metadata
import ipaddress
import json
import math
import os
from pathlib import Path
import re
import ssl
import sys
import time

import perf

MAX_ROWS = 10000
MAX_BYTES = 4 * 1024 * 1024


def local(host):
    if host == "localhost":
        return True
    try:
        return ipaddress.ip_address(host).is_loopback
    except ValueError:
        return False


def redacted_error(error, secret_values=()):
    message = str(error)
    for value in secret_values:
        if value:
            message = message.replace(value, "<redacted>")
    message = re.sub(r"(?i)(password|secret|token|authorization)(\s*[=:]\s*)[^\s,;)}]+", r"\1\2<redacted>", message)
    message = re.sub(r"[A-Za-z]:[\\/][^\s'\"<>]+|(?<![\w/])/(?:[\w.-]+/)+[\w.-]*", "<path>", message)
    message = re.sub(r"\b[a-zA-Z][\w+.-]*://[^\s'\"<>]+", "<endpoint>", message)
    return {"type": type(error).__name__, "message": message[:1200], "truncated": len(message) > 1200}


def dependencies():
    hive, transport, deadline_socket = perf.client_dependencies()
    class TLSSocket(deadline_socket):
        def __init__(self, host, port, timeout, context):
            super().__init__(host, port, timeout)
            self.context = context

        def open(self):
            super().open()
            try:
                if self.context is not None:
                    self.handle = self.context.wrap_socket(self.handle, server_hostname=self.host)
            except BaseException:
                self.close()
                raise
    return hive, transport, TLSSocket


class Client:
    def __init__(self, host, port, timeout, username, database="default", context=None, auth="NOSASL", password=None):
        hive, transport, socket_type = dependencies()
        self.timeout, self.hive = timeout, hive
        self.socket = socket_type(host, port, timeout, context)
        self.socket.deadline = time.monotonic() + timeout
        if auth == "NOSASL":
            buffered = transport.TBufferedTransport(self.socket)
        else:
            import thrift_sasl
            mechanism = "GSSAPI" if auth == "KERBEROS" else "PLAIN"
            buffered = thrift_sasl.TSaslClientTransport(
                lambda: hive.get_installed_sasl(host=host, sasl_auth=mechanism, service="hive", username=username, password=password),
                mechanism, self.socket)
        try:
            self.connection = hive.Connection(thrift_transport=buffered, username=username, database=database)
        except BaseException:
            self.socket.close()
            raise
        self.socket.deadline = None

    def close(self):
        self.socket.deadline = time.monotonic() + min(self.timeout, 5)
        try:
            self.connection.close()
        finally:
            self.socket.close()

    def query(self, sql, fetch=True):
        self.socket.deadline = time.monotonic() + self.timeout
        cursor = self.connection.cursor()
        cursor.arraysize = 256
        try:
            started = time.perf_counter()
            cursor.execute(sql)
            executed = time.perf_counter()
            rows, size = [], 0
            if fetch:
                while True:
                    page = cursor.fetchmany(256)
                    if not page:
                        break
                    for row in page:
                        cells = [perf.canonical_cell(value) for value in row]
                        size += len(json.dumps(cells, ensure_ascii=True))
                        if len(rows) >= MAX_ROWS or size > MAX_BYTES:
                            raise ValueError("delegated result exceeds row/byte limit")
                        rows.append(list(row))
            completed = time.perf_counter()
            columns = [{"name": str(item[0])[:256], "type": str(item[1])[:128]} for item in (cursor.description or [])]
            return rows, columns, {"execute_seconds": executed - started, "fetch_seconds": completed - executed,
                                    "execute_and_fetch_seconds": completed - started}
        finally:
            try:
                cursor.close()
            finally:
                self.socket.deadline = None
                self.socket.setTimeout(int(self.timeout * 1000))

    def info(self):
        self.socket.deadline = time.monotonic() + self.timeout
        result = {}
        try:
            for key, code in (("dbms_name", 17), ("dbms_version", 18)):
                response = self.connection.client.GetInfo(self.hive.ttypes.TGetInfoReq(sessionHandle=self.connection.sessionHandle, infoType=code))
                if response.status.statusCode not in (0, 1):
                    raise ValueError("backend GetInfo failed")
                result[key] = str(response.infoValue.stringValue)[:256]
            return result
        finally:
            self.socket.deadline = None


def verify_settings(client, engine):
    settings = {} if engine == "default" else {"hive.execution.engine": "tez", "hive.llap.execution.mode": "all" if engine == "llap" else "none"}
    verified = {}
    for key, expected in settings.items():
        client.query("SET " + key + "=" + expected, fetch=False)
        rows, _, _ = client.query("SET " + key)
        candidates = []
        for row in rows:
            if len(row) == 1 and isinstance(row[0], str) and "=" in row[0]:
                actual_key, value = row[0].split("=", 1)
                if actual_key.strip().lower() == key:
                    candidates.append(value.strip().lower())
            elif len(row) == 2 and str(row[0]).strip().lower() == key:
                candidates.append(str(row[1]).strip().lower())
        if candidates != [expected]:
            raise ValueError("backend engine setting readback mismatch for " + key)
        verified[key] = expected
    return verified


def safe_query(sql):
    statements = perf.split_sql(sql)
    if len(statements) != 1:
        raise ValueError("exactly one query is required")
    sql = statements[0]
    masked = re.sub(r"'(?:[^'\\]|\\.)*'|\"(?:[^\"\\]|\\.)*\"|`[^`]*`", " ", sql)
    if not re.match(r"\s*(SELECT|WITH|SHOW|DESCRIBE|DESC|EXPLAIN)\b", masked, re.IGNORECASE):
        raise ValueError("delegation accepts query statements only")
    if re.search(r"\b(INSERT|UPDATE|DELETE|DROP|CREATE|ALTER|TRUNCATE|LOAD|GRANT|REVOKE)\b", masked, re.IGNORECASE):
        raise ValueError("write keywords are not allowed in delegated queries")
    if len(sql) > 1024 * 1024:
        raise ValueError("SQL exceeds 1MiB")
    return sql


def main():
    parser = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    parser.add_argument("--host", default="localhost")
    parser.add_argument("--port", type=int, default=10000)
    parser.add_argument("--username", default=getpass.getuser())
    parser.add_argument("--database", default="default")
    parser.add_argument("--engine", choices=("default", "tez", "llap"), required=True)
    parser.add_argument("--sql", required=True)
    parser.add_argument("--output", required=True, type=Path)
    parser.add_argument("--timeout-secs", type=float, default=60)
    parser.add_argument("--ca", type=Path, help="custom PEM CA; system trust is used by default")
    parser.add_argument("--client-cert", type=Path)
    parser.add_argument("--client-key", type=Path)
    parser.add_argument("--auth", choices=("NOSASL", "LDAP", "KERBEROS"), default="NOSASL")
    parser.add_argument("--password-env", default="HIVE_HS2_PASSWORD", help="LDAP password environment variable; never an argv password")
    parser.add_argument("--allow-loopback-plaintext", action="store_true", help="test-only transport exception; only a loopback host is accepted")
    args = parser.parse_args()
    if not (0 < args.port <= 65535 and math.isfinite(args.timeout_secs) and args.timeout_secs > 0):
        parser.error("invalid port or timeout")
    if not re.fullmatch(r"[A-Za-z_][A-Za-z_0-9]*", args.database):
        parser.error("database must be a plain SQL identifier")
    if args.allow_loopback_plaintext and (not local(args.host) or args.auth == "LDAP"):
        parser.error("plaintext is restricted to loopback tests and cannot carry LDAP credentials")
    if bool(args.client_cert) != bool(args.client_key):
        parser.error("client certificate and key must be supplied together")
    report = {"format_version": 1, "backend": "existing_hs2_service", "requested_engine": args.engine,
              "implementation": "Remote Apache Hive execution is delegated; this client implements no Tez or LLAP runtime.",
              "status": "running", "stage": "validate", "fallback_performed": False, "engine_runtime_verified": False,
              "sql": args.sql, "authentication": args.auth, "tls": not args.allow_loopback_plaintext,
              "started_utc": datetime.now(timezone.utc).isoformat()}
    client, password = None, None
    with args.output.open("x", encoding="utf-8") as stream:
        try:
            sql = safe_query(args.sql)
            context = None if args.allow_loopback_plaintext else ssl.create_default_context(cafile=str(args.ca) if args.ca else None)
            if context is not None and args.client_cert:
                context.load_cert_chain(args.client_cert, args.client_key)
            password = os.environ.get(args.password_env) if args.auth == "LDAP" else None
            if args.auth == "LDAP" and not password:
                raise ValueError("LDAP password environment variable is missing")
            report["stage"] = "connect"
            client = Client(args.host, args.port, args.timeout_secs, args.username, args.database, context, args.auth, password)
            report["stage"] = "backend_identity"
            report["backend_identity"] = client.info()
            report["stage"] = "engine_settings"
            report["verified_settings"] = verify_settings(client, args.engine)
            report["stage"] = "query"
            rows, columns, timings = client.query(sql)
            report.update(status="passed", stage="complete", columns=columns, row_count=len(rows),
                          rows=[[perf.canonical_cell(value) for value in row] for row in rows], timings=timings,
                          limits={"max_rows": MAX_ROWS, "max_result_bytes": MAX_BYTES, "statement_timeout_seconds": args.timeout_secs},
                          execution_evidence="Settings were read back. Actual DAG/LLAP scheduling requires server-side Tez/LLAP counters or logs; it is not inferred from settings.")
            report["client_versions"] = {name: importlib.metadata.version(name) for name in ("PyHive", "thrift")}
        except Exception as error:
            report.update(status="failed", error=redacted_error(error, (password,)))
            report.pop("rows", None)
        finally:
            if client is not None:
                try:
                    client.close()
                except Exception as error:
                    report["close_error"] = redacted_error(error, (password,))
            report["finished_utc"] = datetime.now(timezone.utc).isoformat()
            json.dump(report, stream, ensure_ascii=False, indent=2, allow_nan=False)
            stream.write("\n")
    print(json.dumps({"status": report["status"], "stage": report["stage"], "fallback_performed": False, "report": str(args.output.resolve())}))
    return 0 if report["status"] == "passed" else 1


if __name__ == "__main__":
    sys.exit(main())
