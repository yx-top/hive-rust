"""Local mTLS, certificate identity, role isolation and monitoring E2E checks.

Build hive-service first, then run python tools/secure-e2e.py. Dependencies:
cryptography, PyHive, thrift, hmsclient (target/clients is searched first).
Uses only loopback endpoints and temporary, owned files. Never downloads data.
"""
import argparse
from contextlib import contextmanager, ExitStack
from datetime import datetime, timedelta
import hashlib
import ipaddress
import json
import os
from pathlib import Path
import queue
import re
import shutil
import socket
import ssl
import subprocess
import sys
import tempfile
import threading
import time
import urllib.request


ROOT = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(ROOT / "target/clients"))


def require(condition, message):
    if not condition:
        raise AssertionError(message)


def certificates(run):
    from cryptography import x509
    from cryptography.hazmat.primitives import hashes, serialization
    from cryptography.hazmat.primitives.asymmetric import rsa
    from cryptography.x509.oid import ExtendedKeyUsageOID, NameOID

    def issue(name, issuer=None, server=False, common_name=None):
        key = rsa.generate_private_key(public_exponent=65537, key_size=2048)
        subject = x509.Name([x509.NameAttribute(NameOID.COMMON_NAME, common_name or name)])
        now = datetime.utcnow()
        builder = (x509.CertificateBuilder().subject_name(subject)
                   .issuer_name(issuer[1].subject if issuer else subject)
                   .public_key(key.public_key()).serial_number(x509.random_serial_number())
                   .not_valid_before(now - timedelta(minutes=5))
                   .not_valid_after(now + timedelta(days=1))
                   .add_extension(x509.BasicConstraints(ca=issuer is None, path_length=None), critical=True))
        if issuer:
            builder = builder.add_extension(x509.ExtendedKeyUsage([
                ExtendedKeyUsageOID.SERVER_AUTH if server else ExtendedKeyUsageOID.CLIENT_AUTH]), critical=False)
        if server:
            builder = builder.add_extension(x509.SubjectAlternativeName([
                x509.DNSName("localhost"), x509.IPAddress(ipaddress.ip_address("127.0.0.1"))]), critical=False)
        certificate = builder.sign(issuer[0] if issuer else key, hashes.SHA256())
        cert_path, key_path = run / (name + ".pem"), run / (name + ".key")
        with cert_path.open("xb") as stream:
            stream.write(certificate.public_bytes(serialization.Encoding.PEM))
        with key_path.open("xb") as stream:
            stream.write(key.private_bytes(serialization.Encoding.PEM,
                                          serialization.PrivateFormat.PKCS8,
                                          serialization.NoEncryption()))
        key_path.chmod(0o600)
        return key, certificate, cert_path, key_path

    ca = issue("ca")
    result = {"ca": ca, "server": issue("server", ca, True)}
    for name in ("alice", "bob", "root"):
        result[name] = issue(name, ca)
    # Same trusted issuer and administrator CN, but a different leaf fingerprint.
    result["unlisted"] = issue("unlisted", ca, common_name="root")
    foreign_ca = issue("foreign-ca")
    result["foreign"] = issue("foreign", foreign_ca, common_name="root")
    policy = {"clients": {result[name][1].fingerprint(hashes.SHA256()).hex():
                          {"name": name, "role": role}
                          for name, role in (("alice", "reader"), ("bob", "writer"), ("root", "admin"))}}
    with (run / "policy.json").open("x", encoding="utf-8") as stream:
        json.dump(policy, stream, indent=2)
    return result


def transport(port, certs, identity):
    from thrift.transport import TSocket, TTransport

    class VerifiedSocket(TSocket.TSocket):
        def open(self):
            require(self.handle is None, "transport already open")
            context = ssl.create_default_context(cafile=str(certs["ca"][2]))
            context.minimum_version = ssl.TLSVersion.TLSv1_2
            if identity:
                context.load_cert_chain(str(certs[identity][2]), str(certs[identity][3]))
            raw = socket.create_connection(("127.0.0.1", port), timeout=5)
            try:
                self.handle = context.wrap_socket(raw, server_hostname="localhost")
            except BaseException:
                raw.close()
                raise

    return TTransport.TBufferedTransport(VerifiedSocket())


@contextmanager
def hs2(port, certs, identity, username=None):
    from pyhive import hive
    stream = transport(port, certs, identity)
    connection = None
    try:
        connection = hive.Connection(thrift_transport=stream, username=username or identity or "root")
        yield connection
    finally:
        if connection is not None:
            try:
                connection.close()
            except Exception:
                pass
        stream.close()


@contextmanager
def hms(port, certs, identity):
    from thrift.protocol import TBinaryProtocol
    from hmsclient.genthrift.hive_metastore import ThriftHiveMetastore
    stream = transport(port, certs, identity)
    try:
        stream.open()
        yield ThriftHiveMetastore.Client(TBinaryProtocol.TBinaryProtocol(stream))
    finally:
        stream.close()


def sql(connection, statement, fetch=False):
    cursor = connection.cursor()
    try:
        cursor.execute(statement)
        return cursor.fetchall() if fetch else None
    finally:
        cursor.close()


def denied(call):
    try:
        call()
    except Exception as error:
        message = str(error).lower()
        require(any(word in message for word in ("denied", "permission", "forbidden", "unauthorized",
                                                 "not authorized", "not allowed", "identity", "principal")),
                f"unexpected error instead of an authorization denial: {error!r}")
        return
    raise AssertionError("unauthorized operation succeeded")


def rejected_connection(call):
    try:
        call()
    except (ssl.SSLError, OSError, EOFError) as error:
        require(not isinstance(error, (TimeoutError, socket.timeout)),
                "connection stalled instead of being rejected")
        return
    except Exception as error:
        from thrift.transport.TTransport import TTransportException
        if isinstance(error, TTransportException):
            require(error.type != TTransportException.TIMED_OUT, "connection rejection timed out")
            return
        denied(lambda: (_ for _ in ()).throw(error))
        return
    raise AssertionError("client without an authorized certificate succeeded")


@contextmanager
def server(binary, service, run, certs, catalog, warehouse):
    log = (run / (service + ".stderr.log")).open("xb")
    command = [str(binary), service, "--listen", "127.0.0.1:0",
               "--warehouse", str(warehouse), "--metastore", str(catalog),
               "--tls-cert", str(certs["server"][2]), "--tls-key", str(certs["server"][3]),
               "--client-ca", str(certs["ca"][2]), "--access-policy", str(run / "policy.json"),
               "--admin-listen", "127.0.0.1:0"]
    process = subprocess.Popen(command, stdout=subprocess.PIPE, stderr=log, text=True,
                               creationflags=getattr(subprocess, "CREATE_NO_WINDOW", 0))
    lines = queue.Queue()

    def read_stdout():
        for line in process.stdout:
            lines.put(line.strip())
        lines.put(None)

    reader = threading.Thread(target=read_stdout, daemon=True)
    reader.start()
    try:
        addresses = []
        for prefix in ("listening", "admin"):
            try:
                line = lines.get(timeout=20)
            except queue.Empty as error:
                raise AssertionError(f"{service} failed to announce {prefix}; see {log.name}") from error
            require(line is not None, f"{service} exited during startup; see {log.name}")
            match = re.fullmatch(prefix + r" 127\.0\.0\.1:(\d+)", line)
            require(match is not None, f"unexpected startup line: {line!r}; see {log.name}")
            addresses.append(int(match[1]))
        yield tuple(addresses)
    finally:
        process.terminate()
        try:
            process.wait(timeout=10)
        except subprocess.TimeoutExpired:
            process.kill()
            process.wait(timeout=5)
        process.stdout.close()
        reader.join(timeout=1)
        log.close()


def check_monitoring(port):
    # Ignore proxy environment settings: these requests must remain local.
    opener = urllib.request.build_opener(urllib.request.ProxyHandler({}))
    result = {}
    for path in ("/healthz", "/readyz", "/metrics"):
        with opener.open(f"http://127.0.0.1:{port}{path}", timeout=5) as response:
            body = response.read(1024 * 1024).decode("utf-8")
            require(response.status == 200 and body.strip(), f"bad monitoring response for {path}")
            result[path] = body
    require(any(re.fullmatch(r"[a-zA-Z_:][a-zA-Z0-9_:]*(?:\{[^}]*\})?\s+[-+0-9.eE]+", line)
                for line in result["/metrics"].splitlines()), "metrics has no Prometheus samples")
    return {path: {"status": 200, "bytes": len(body.encode())} for path, body in result.items()}


def run_checks(binary, run, certs, check):
    from hmsclient.genthrift.hive_metastore.ttypes import Database
    from TCLIService import ttypes as hs2_types

    def missing_config():
        # Explicit non-loopback mode distinguishes secure production setup from
        # the separately supported development loopback NOSASL mode.
        options = [("--tls-cert", str(certs["server"][2])),
                   ("--tls-key", str(certs["server"][3])),
                   ("--client-ca", str(certs["ca"][2])),
                   ("--access-policy", str(run / "policy.json"))]
        variants = [[]] + [[value for index, pair in enumerate(options) if index != omitted for value in pair]
                           for omitted in range(len(options))]
        for service in ("hiveserver2", "metastore"):
            for index, options in enumerate(variants):
                completed = subprocess.run([str(binary), service, "--listen", "0.0.0.0:0",
                    "--warehouse", str(run / f"invalid-{service}-{index}-warehouse"),
                    "--metastore", str(run / f"invalid-{service}-{index}.json"), *options],
                    capture_output=True, text=True, timeout=10,
                    creationflags=getattr(subprocess, "CREATE_NO_WINDOW", 0))
                require(completed.returncode != 0 and "listening " not in completed.stdout,
                        "service accepted incomplete secure configuration")
    check("reject_missing_secure_configuration", missing_config)

    with ExitStack() as stack:
        # Use one catalog across the actual HS2/HMS services to test interop.
        catalog, warehouse = run / "catalog.json", run / "warehouse"
        hs_port, hs_admin = stack.enter_context(server(binary, "hiveserver2", run, certs, catalog, warehouse))
        hm_port, hm_admin = stack.enter_context(server(binary, "metastore", run, certs, catalog, warehouse))
        check("hs2_monitoring_before", lambda: check_monitoring(hs_admin))
        check("hms_monitoring_before", lambda: check_monitoring(hm_admin))

        def probe_hs(identity):
            with hs2(hs_port, certs, identity) as connection:
                sql(connection, "SELECT 1", fetch=True)

        def probe_hm(identity):
            with hms(hm_port, certs, identity) as client:
                client.get_all_databases()

        for identity in (None, "unlisted", "foreign"):
            check(f"hs2_reject_{identity or 'missing_certificate'}",
                  lambda identity=identity: rejected_connection(lambda: probe_hs(identity)))
            check(f"hms_reject_{identity or 'missing_certificate'}",
                  lambda identity=identity: rejected_connection(lambda: probe_hm(identity)))

        def plaintext_probe(port, service):
            from thrift.transport import TSocket, TTransport
            from thrift.protocol import TBinaryProtocol
            from TCLIService import TCLIService
            from hmsclient.genthrift.hive_metastore import ThriftHiveMetastore
            plain = TSocket.TSocket("127.0.0.1", port)
            plain.setTimeout(2000)
            stream = TTransport.TBufferedTransport(plain)
            try:
                stream.open()
                protocol = TBinaryProtocol.TBinaryProtocol(stream)
                if service == "hs2":
                    TCLIService.Client(protocol).OpenSession(hs2_types.TOpenSessionReq(
                        client_protocol=5, username="root"))
                else:
                    ThriftHiveMetastore.Client(protocol).get_all_databases()
            finally:
                stream.close()
        check("hs2_reject_plaintext", lambda: rejected_connection(lambda: plaintext_probe(hs_port, "hs2")))
        check("hms_reject_plaintext", lambda: rejected_connection(lambda: plaintext_probe(hm_port, "hms")))

        admin = stack.enter_context(hs2(hs_port, certs, "root"))
        reader = stack.enter_context(hs2(hs_port, certs, "alice"))
        writer = stack.enter_context(hs2(hs_port, certs, "bob"))
        hm_admin_client = stack.enter_context(hms(hm_port, certs, "root"))
        hm_reader = stack.enter_context(hms(hm_port, certs, "alice"))
        hm_writer = stack.enter_context(hms(hm_port, certs, "bob"))
        check("admin_create_insert", lambda: (sql(admin, "CREATE TABLE secure_items (id INT, payload STRING)"),
              sql(admin, "INSERT INTO secure_items VALUES (1, 'admin')")))
        check("writer_insert", lambda: sql(writer, "INSERT INTO secure_items VALUES (2, 'writer')"))

        def reader_query():
            require(sql(reader, "SELECT id, payload FROM secure_items ORDER BY id", fetch=True)
                    == [(1, "admin"), (2, "writer")], "reader result differs")
        check("reader_query", reader_query)
        check("writer_query", lambda: require(sql(writer, "SELECT COUNT(*) FROM secure_items", True) == [(2,)],
                                              "writer cannot read inserted rows"))
        for role, connection in (("reader", reader), ("writer", writer)):
            check(role + "_deny_create", lambda connection=connection:
                  denied(lambda: sql(connection, "CREATE TABLE forbidden_table (id INT)")))
            check(role + "_deny_drop", lambda connection=connection:
                  denied(lambda: sql(connection, "DROP TABLE secure_items")))
        check("reader_deny_insert", lambda: denied(lambda: sql(reader, "INSERT INTO secure_items VALUES (3, 'bad')")))
        check("reader_deny_use_ddl_database", lambda: denied(lambda: sql(reader, "CREATE DATABASE forbidden_database")))

        def hms_interop():
            require("secure_items" in hm_reader.get_all_tables("default"), "HMS cannot see HS2 table")
            table = hm_reader.get_table("default", "secure_items")
            require([column.name for column in table.sd.cols] == ["id", "payload"], "HMS schema differs")
            require("default" in hm_writer.get_all_databases(), "writer cannot read HMS metadata")
        check("hs2_hms_metadata_interop", hms_interop)
        for role, client in (("reader", hm_reader), ("writer", hm_writer)):
            check("hms_" + role + "_deny_create_database", lambda client=client:
                  denied(lambda: client.create_database(Database(name="forbidden_hms_database"))))
            check("hms_" + role + "_deny_drop_table", lambda client=client:
                  denied(lambda: client.drop_table("default", "secure_items", False)))

        def admin_hms_write():
            hm_admin_client.create_database(Database(name="secure_hms_database"))
            require("secure_hms_database" in hm_reader.get_all_databases(), "HMS admin write not visible")
            require(any(row[0] == "secure_hms_database" for row in sql(reader, "SHOW DATABASES", True)),
                    "HS2 cannot see HMS-created database")
            hm_admin_client.drop_database("secure_hms_database", False, False)
        check("hms_admin_write_hs2_interop", admin_hms_write)

        def spoof_hs2():
            try:
                connection = stack.enter_context(hs2(hs_port, certs, "alice", username="root"))
            except Exception as error:
                denied(lambda: (_ for _ in ()).throw(error))
                return
            denied(lambda: sql(connection, "CREATE TABLE spoofed_admin (id INT)"))
        check("hs2_username_cannot_elevate_certificate_role", spoof_hs2)

        def spoof_hms():
            # set_ugi may be unsupported or explicitly forbidden; if accepted,
            # its user-supplied identity must never change certificate policy.
            try:
                hm_reader.set_ugi("root", ["admin", "supergroup"])
            except Exception as error:
                require(any(word in str(error).lower() for word in
                            ("unknown", "unsupported", "denied", "permission", "forbidden", "authorized", "identity")),
                        f"unexpected set_ugi error: {error!r}")
            denied(lambda: hm_reader.create_database(Database(name="spoofed_hms_admin")))
        check("hms_set_ugi_cannot_elevate_certificate_role", spoof_hms)

        def cross_identity_handle():
            response = reader.client.ExecuteStatement(hs2_types.TExecuteStatementReq(
                sessionHandle=admin.sessionHandle, statement="SELECT 1", runAsync=False))
            require(response.status.statusCode not in (0, 1), "reader reused admin session handle")
            reader_query()
        check("hs2_cross_identity_session_handle_denied", cross_identity_handle)

        def cross_identity_operation():
            operation = admin.client.ExecuteStatement(hs2_types.TExecuteStatementReq(
                sessionHandle=admin.sessionHandle, statement="SELECT 1", runAsync=False))
            require(operation.status.statusCode in (0, 1), "admin operation failed")
            try:
                response = reader.client.FetchResults(hs2_types.TFetchResultsReq(
                    operationHandle=operation.operationHandle, orientation=0, maxRows=10))
                require(response.status.statusCode not in (0, 1), "reader reused admin operation handle")
            finally:
                admin.client.CloseOperation(hs2_types.TCloseOperationReq(operationHandle=operation.operationHandle))
        check("hs2_cross_identity_operation_handle_denied", cross_identity_operation)
        check("denied_writes_left_data_intact", reader_query)
        check("admin_drop", lambda: sql(admin, "DROP TABLE secure_items"))
        check("hs2_monitoring_after", lambda: check_monitoring(hs_admin))
        check("hms_monitoring_after", lambda: check_monitoring(hm_admin))


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--binary", type=Path, default=ROOT / "target/debug" /
                        ("hive-service.exe" if os.name == "nt" else "hive-service"))
    parser.add_argument("--output", type=Path, help="new JSON report; existing files rejected")
    args = parser.parse_args()
    run = Path(tempfile.mkdtemp(prefix="secure-e2e-", dir=ROOT / "target"))
    output = args.output or run / "report.json"
    report = {"status": "running", "run_directory": str(run), "checks": [], "network": "loopback_only"}
    with output.open("x", encoding="utf-8") as stream:
        def save():
            stream.seek(0)
            json.dump(report, stream, indent=2)
            stream.write("\n")
            stream.truncate()
            stream.flush()

        def check(name, call):
            started = time.monotonic()
            try:
                details = call()
                item = {"name": name, "status": "passed"}
                if details is not None:
                    item["details"] = details
            except Exception as error:
                item = {"name": name, "status": "failed", "error": repr(error)}
                report["checks"].append(item)
                save()
                raise
            item["seconds"] = time.monotonic() - started
            report["checks"].append(item)
            save()

        try:
            certs = certificates(run)
            binary = run / args.binary.name
            shutil.copy2(args.binary.resolve(strict=True), binary)
            report["binary_sha256"] = hashlib.sha256(binary.read_bytes()).hexdigest()
            run_checks(binary, run, certs, check)
            report["status"] = "passed"
        except Exception as error:
            report.update(status="failed", error=repr(error))
        finally:
            for key in run.glob("*.key"):
                key.unlink()
            save()
    print(json.dumps({"status": report["status"], "report": str(output)}, ensure_ascii=False))
    return 0 if report["status"] == "passed" else 1


if __name__ == "__main__":
    sys.exit(main())
