#!/usr/bin/env python3
"""Isolated mTLS HS2 regression: transaction visibility/conflicts and scoped grants."""
import argparse
from concurrent.futures import ThreadPoolExecutor
from datetime import datetime, timezone
import hashlib
import importlib.util
import json
import os
from pathlib import Path
import shutil
import socket
import ssl
import subprocess
import sys
import tempfile
import threading
import time

ROOT = Path(__file__).resolve().parents[1]
spec = importlib.util.spec_from_file_location("delegate", ROOT / "tools/hs2-delegate.py")
delegate = importlib.util.module_from_spec(spec)
spec.loader.exec_module(delegate)


def certificates(root, openssl):
    config = root / "openssl.cnf"
    config.write_text("[req]\nprompt=no\ndistinguished_name=dn\nx509_extensions=ca\n[dn]\nCN=local-test-ca\n"
                      "[ca]\nbasicConstraints=critical,CA:TRUE\nkeyUsage=critical,keyCertSign,cRLSign\n"
                      "subjectKeyIdentifier=hash\nauthorityKeyIdentifier=keyid:always\n", encoding="ascii")
    def command(*args):
        result = subprocess.run([openssl, *map(str, args)], capture_output=True, timeout=30,
                                creationflags=getattr(subprocess, "CREATE_NO_WINDOW", 0))
        assert result.returncode == 0, result.stderr[:800]
    ca, ca_key = root / "ca.pem", root / "ca.key"
    command("req", "-config", config, "-x509", "-newkey", "rsa:2048", "-nodes", "-days", "1", "-keyout", ca_key, "-out", ca)
    result = {}
    for name in ("server", "admin", "reader", "writer", "unknown"):
        key, csr, cert, ext = (root / (name + suffix) for suffix in (".key", ".csr", ".pem", ".ext"))
        command("req", "-config", config, "-new", "-newkey", "rsa:2048", "-nodes", "-subj", "/CN=" + name, "-keyout", key, "-out", csr)
        extension = "basicConstraints=critical,CA:FALSE\nkeyUsage=critical,digitalSignature,keyEncipherment\n"
        extension += "extendedKeyUsage=" + ("serverAuth" if name == "server" else "clientAuth") + "\n"
        if name == "server":
            extension += "subjectAltName=DNS:localhost\n"
        ext.write_text(extension, encoding="ascii")
        command("x509", "-req", "-in", csr, "-CA", ca, "-CAkey", ca_key, "-CAcreateserial", "-days", "1", "-extfile", ext, "-out", cert)
        fingerprint = hashlib.sha256(ssl.PEM_cert_to_DER_cert(cert.read_text(encoding="ascii"))).hexdigest()
        result[name] = {"cert": cert, "key": key, "fingerprint": fingerprint}
    return ca, result


def check(service, openssl, report):
    with tempfile.TemporaryDirectory(prefix="hive-txn-permission-") as temporary:
        root = Path(temporary)
        ca, certs = certificates(root, openssl)
        policy = {"clients": {
            certs["admin"]["fingerprint"]: {"name": "test-admin", "role": "admin"},
            certs["reader"]["fingerprint"]: {"name": "test-reader", "role": "reader", "grants": [{"database": "default", "table": "permitted", "columns": ["id"]}]},
            certs["writer"]["fingerprint"]: {"name": "test-writer", "role": "writer", "grants": [{"database": "default", "table": "permitted", "columns": ["*"], "write": True}]},
        }}
        policy_file = root / "policy.json"
        policy_file.write_text(json.dumps(policy), encoding="utf-8")
        with socket.socket() as reservation:
            reservation.bind(("127.0.0.1", 0))
            port = reservation.getsockname()[1]
        contexts = {}
        for role, cert in certs.items():
            if role != "server":
                context = ssl.create_default_context(cafile=str(ca))
                context.load_cert_chain(cert["cert"], cert["key"])
                contexts[role] = context
        def connect(role="admin", username=None):
            return delegate.Client("localhost", port, 15, username or "test-" + role, context=contexts[role])
        clients = []
        def client(role="admin"):
            connected = connect(role)
            clients.append(connected)
            return connected
        def sql(connection, statement, fetch=False):
            return connection.query(statement, fetch=fetch)[0]
        def expected_error(connection, statement, fragment):
            try:
                sql(connection, statement)
                raise AssertionError("statement unexpectedly succeeded: " + statement)
            except AssertionError:
                raise
            except Exception as error:
                assert fragment in str(error), str(error)
        def denied(connection, statement):
            request = connection.hive.ttypes.TExecuteStatementReq(sessionHandle=connection.connection.sessionHandle, statement=statement, runAsync=False)
            response = connection.connection.client.ExecuteStatement(request)
            assert response.status.statusCode == 3 and response.status.sqlState == "42501" and response.operationHandle is None, response
        command = [str(service), "hiveserver2", "--listen", f"127.0.0.1:{port}", "--warehouse", str(root / "warehouse"),
                   "--metastore", str(root / "catalog.json"), "--max-connections", "32", "--io-timeout-secs", "60",
                   "--tls-cert", str(certs["server"]["cert"]), "--tls-key", str(certs["server"]["key"]),
                   "--client-ca", str(ca), "--access-policy", str(policy_file)]
        with (root / "service.log").open("w+b") as log:
            process = subprocess.Popen(command, stdout=log, stderr=subprocess.STDOUT,
                                       creationflags=getattr(subprocess, "CREATE_NO_WINDOW", 0))
            try:
                deadline = time.monotonic() + 15
                while True:
                    assert process.poll() is None, "isolated service exited before startup"
                    try:
                        admin = client()
                        break
                    except OSError:
                        assert time.monotonic() < deadline
                        time.sleep(0.03)
                report["isolated_service"] = {"pid": process.pid, "port": port, "tls": "mutual", "certificate_authority": "ephemeral local test CA"}
                sql(admin, "CREATE TABLE permitted (id INT, secret STRING) STORED AS ORC TBLPROPERTIES ('transactional'='true')")
                sql(admin, "CREATE TABLE tx_other (id INT) STORED AS PARQUET")
                sql(admin, "INSERT INTO permitted VALUES (1,'initial')")
                sql(admin, "INSERT INTO tx_other VALUES (2)")
                writer, snapshot = client(), client()
                sql(writer, "START TRANSACTION ISOLATION LEVEL SNAPSHOT READ WRITE")
                sql(writer, "INSERT INTO permitted VALUES (10,'staged')")
                assert sql(writer, "SELECT id FROM permitted ORDER BY id", True) == [[1], [10]]
                assert sql(admin, "SELECT id FROM permitted ORDER BY id", True) == [[1]]
                sql(snapshot, "START TRANSACTION READ ONLY")
                assert sql(snapshot, "SELECT id FROM permitted ORDER BY id", True) == [[1]]
                sql(writer, "COMMIT WORK")
                assert sql(snapshot, "SELECT id FROM permitted ORDER BY id", True) == [[1]]
                assert sql(admin, "SELECT id FROM permitted ORDER BY id", True) == [[1], [10]]
                sql(snapshot, "COMMIT")
                assert sql(snapshot, "SELECT id FROM permitted ORDER BY id", True) == [[1], [10]]
                report["checks"].append("uncommitted rows hidden, own writes visible, read-only snapshot stable across concurrent commit")
                sql(writer, "START TRANSACTION")
                sql(writer, "INSERT INTO permitted VALUES (20,'conflict')")
                sql(admin, "START TRANSACTION")
                sql(admin, "INSERT INTO permitted VALUES (30,'committed')")
                sql(admin, "COMMIT")
                expected_error(writer, "COMMIT", "serialization failure")
                assert sql(admin, "SELECT id FROM permitted ORDER BY id", True) == [[1], [10], [30]]
                report["checks"].append("conflicting transaction fails without losing or overwriting committed rows")
                sql(writer, "START TRANSACTION READ ONLY")
                expected_error(writer, "INSERT INTO permitted VALUES (99,'forbidden')", "read-only")
                sql(writer, "ROLLBACK")
                sql(writer, "START TRANSACTION")
                sql(writer, "INSERT INTO permitted VALUES (40,'abandoned')")
                writer.close()
                clients.remove(writer)
                assert sql(admin, "SELECT id FROM permitted ORDER BY id", True) == [[1], [10], [30]]
                report["checks"].append("read-only write rejection, rollback and disconnect discard uncommitted writes")
                writer = client()
                sql(writer, "START TRANSACTION")
                sql(writer, "INSERT INTO permitted VALUES (50,'atomic')")
                sql(writer, "INSERT INTO tx_other VALUES (60)")
                query = "SELECT id FROM permitted UNION ALL SELECT id FROM tx_other ORDER BY id"
                old = [[1], [2], [10], [30]]
                new = [[1], [2], [10], [30], [50], [60]]
                first_read = threading.Event()
                def read_snapshots(index):
                    observer = connect()
                    try:
                        observations = []
                        for _ in range(12):
                            rows = sql(observer, query, True)
                            assert rows in (old, new), "reader observed half of a multi-table commit"
                            observations.append("old" if rows == old else "new")
                            first_read.set()
                            time.sleep(0.002)
                        return observations
                    finally:
                        observer.close()
                with ThreadPoolExecutor(max_workers=8) as pool:
                    futures = [pool.submit(read_snapshots, index) for index in range(8)]
                    assert first_read.wait(10)
                    sql(writer, "COMMIT")
                    observations = [value for future in futures for value in future.result()]
                assert sql(admin, query, True) == new
                report["concurrent_snapshot_reads"] = {"clients": 8, "reads": len(observations), "old": observations.count("old"), "new": observations.count("new"), "partial": 0}
                report["checks"].append("concurrent read-lock snapshots see complete old or complete new multi-table generations")
                reader = client("reader")
                assert sql(reader, "SELECT id FROM permitted ORDER BY id", True) == [[1], [10], [30], [50]]
                for statement in ["SELECT secret FROM permitted", "SELECT id FROM permitted WHERE secret='initial'", "SELECT id FROM permitted ORDER BY secret",
                                  "SELECT id FROM tx_other", "SELECT id FROM permitted UNION ALL SELECT id FROM tx_other",
                                  "SELECT * FROM (SELECT secret FROM permitted) q", "INSERT INTO permitted VALUES (98,'denied')", "DROP TABLE permitted"]:
                    denied(reader, statement)
                response = reader.connection.client.GetTables(reader.hive.ttypes.TGetTablesReq(sessionHandle=reader.connection.sessionHandle))
                assert response.status.statusCode == 3 and response.status.sqlState == "42501"
                restricted_writer = client("writer")
                sql(restricted_writer, "INSERT INTO permitted VALUES (70,'allowed-writer')")
                for statement in ["INSERT INTO tx_other VALUES (80)", "INSERT INTO permitted SELECT id,'hidden' FROM tx_other", "TRUNCATE TABLE permitted"]:
                    denied(restricted_writer, statement)
                for role, username in (("reader", "test-admin"), ("unknown", "test-unknown")):
                    try:
                        unexpected = connect(role, username)
                    except Exception:
                        pass
                    else:
                        unexpected.close()
                        raise AssertionError("certificate policy/username impersonation check was bypassed")
                assert sql(reader, "SELECT id FROM permitted ORDER BY id", True) == [[1], [10], [30], [50], [70]]
                report["checks"].append("mTLS certificate identity, scoped table/column/WHERE/order/derived/UNION grants, writer scope, metadata restriction and impersonation rejection")
                report["status"] = "passed"
            except BaseException:
                log.flush()
                log.seek(0)
                report["service_log_excerpt"] = log.read(3000).decode("utf-8", errors="replace")
                raise
            finally:
                for connected in clients:
                    try:
                        connected.close()
                    except Exception:
                        pass
                if process.poll() is None:
                    process.terminate()
                process.wait(timeout=5)


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--service", type=Path, required=True)
    parser.add_argument("--openssl", default=shutil.which("openssl"))
    parser.add_argument("--output", type=Path, required=True)
    args = parser.parse_args()
    report = {"format_version": 1, "status": "running", "checks": [], "started_utc": datetime.now(timezone.utc).isoformat(), "binary": str(args.service.resolve())}
    with args.output.open("x", encoding="utf-8") as stream:
        try:
            assert args.openssl, "OpenSSL is required for isolated test certificates"
            check(args.service.resolve(strict=True), args.openssl, report)
        except Exception as error:
            report.update(status="failed", error=delegate.redacted_error(error))
        finally:
            report["finished_utc"] = datetime.now(timezone.utc).isoformat()
            json.dump(report, stream, ensure_ascii=False, indent=2)
            stream.write("\n")
    print(json.dumps({"status": report["status"], "checks": report["checks"], "snapshot_reads": report.get("concurrent_snapshot_reads"), "error": report.get("error"), "report": str(args.output.resolve())}, ensure_ascii=False))
    return 0 if report["status"] == "passed" else 1


if __name__ == "__main__":
    sys.exit(main())
