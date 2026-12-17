#!/usr/bin/env python3
"""Local TLS delegation tests; a real Tez/LLAP installation is explicitly not assumed."""
import argparse
from contextlib import contextmanager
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


class SettingsFixture:
    """Only tests SET/readback parsing. This object is not a Tez execution engine."""
    def __init__(self, mismatch=False):
        self.settings, self.mismatch, self.calls = {}, mismatch, []

    def query(self, sql, fetch=True):
        self.calls.append(sql)
        command = sql.removeprefix("SET ")
        if "=" in command:
            key, value = command.split("=", 1)
            self.settings[key] = value
            return [], [], {}
        value = "wrong" if self.mismatch else self.settings[command]
        return [[command + "=" + value]], [], {}


@contextmanager
def backend(service, root):
    with socket.socket() as reservation:
        reservation.bind(("127.0.0.1", 0))
        port = reservation.getsockname()[1]
    with (root / "service.log").open("wb") as log:
        process = subprocess.Popen([str(service), "hiveserver2", "--listen", f"127.0.0.1:{port}",
                                    "--warehouse", str(root / "warehouse"), "--metastore", str(root / "catalog.json")],
                                   stdout=log, stderr=subprocess.STDOUT,
                                   creationflags=getattr(subprocess, "CREATE_NO_WINDOW", 0))
        try:
            deadline = time.monotonic() + 15
            while True:
                assert process.poll() is None
                try:
                    with socket.create_connection(("127.0.0.1", port), timeout=0.2):
                        break
                except OSError:
                    assert time.monotonic() < deadline
                    time.sleep(0.02)
            yield port
        finally:
            if process.poll() is None:
                process.terminate()
            process.wait(timeout=5)


@contextmanager
def tls_proxy(upstream, certificate, key):
    context = ssl.SSLContext(ssl.PROTOCOL_TLS_SERVER)
    context.load_cert_chain(certificate, key)
    listener = socket.socket()
    listener.bind(("127.0.0.1", 0))
    listener.listen(16)
    listener.settimeout(0.1)
    stopped = threading.Event()
    active, lock, threads = [], threading.Lock(), []
    def bridge(raw):
        frontend = target = None
        try:
            raw.settimeout(5)
            frontend = context.wrap_socket(raw, server_side=True)
            target = socket.create_connection(("127.0.0.1", upstream), timeout=5)
            with lock:
                active.extend([frontend, target])
            def copy(source, destination):
                try:
                    while True:
                        data = source.recv(65536)
                        if not data:
                            break
                        destination.sendall(data)
                except OSError:
                    pass
                finally:
                    try:
                        destination.shutdown(socket.SHUT_RDWR)
                    except OSError:
                        pass
            writer = threading.Thread(target=copy, args=(frontend, target), daemon=True)
            writer.start()
            copy(target, frontend)
            writer.join(timeout=5)
        except OSError:
            pass
        finally:
            for connection in (frontend, target, raw):
                if connection is not None:
                    connection.close()
    def accept():
        while not stopped.is_set():
            try:
                raw, _ = listener.accept()
            except socket.timeout:
                continue
            except OSError:
                break
            thread = threading.Thread(target=bridge, args=(raw,), daemon=True)
            threads.append(thread)
            thread.start()
    thread = threading.Thread(target=accept, daemon=True)
    thread.start()
    try:
        yield listener.getsockname()[1]
    finally:
        stopped.set()
        listener.close()
        with lock:
            for connection in active:
                try:
                    connection.shutdown(socket.SHUT_RDWR)
                except OSError:
                    pass
                connection.close()
        thread.join(timeout=2)
        for thread in threads:
            thread.join(timeout=2)


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--service", type=Path, default=ROOT / "target/debug" / ("hive-service.exe" if os.name == "nt" else "hive-service"))
    parser.add_argument("--openssl", default=shutil.which("openssl"))
    args = parser.parse_args()
    assert args.openssl, "openssl required for ephemeral local TLS certificate"
    for engine, mode in (("tez", "none"), ("llap", "all")):
        fixture = SettingsFixture()
        assert delegate.verify_settings(fixture, engine) == {"hive.execution.engine": "tez", "hive.llap.execution.mode": mode}
        try:
            delegate.verify_settings(SettingsFixture(mismatch=True), engine)
            raise AssertionError("wrong backend engine readback was accepted")
        except ValueError:
            pass
    print("PASS SET/readback control fixture for tez/llap; this fixture executes no Tez DAG")
    with tempfile.TemporaryDirectory(prefix="hive-delegate-") as temporary:
        root = Path(temporary)
        configuration = root / "openssl.cnf"
        configuration.write_text("[req]\nprompt=no\ndistinguished_name=dn\nx509_extensions=ext\n[dn]\nCN=localhost\n[ext]\n"
                                 "subjectAltName=DNS:localhost\nbasicConstraints=critical,CA:TRUE\n"
                                 "keyUsage=critical,digitalSignature,keyEncipherment,keyCertSign\n"
                                 "subjectKeyIdentifier=hash\nauthorityKeyIdentifier=keyid:always\n", encoding="ascii")
        certificate, key = root / "server.pem", root / "server.key"
        result = subprocess.run([args.openssl, "req", "-config", str(configuration), "-x509", "-newkey", "rsa:2048", "-nodes", "-days", "1",
                                 "-keyout", str(key), "-out", str(certificate)], capture_output=True, timeout=30,
                                creationflags=getattr(subprocess, "CREATE_NO_WINDOW", 0))
        assert result.returncode == 0, result.stderr[:500]
        with backend(args.service.resolve(strict=True), root) as upstream:
            with tls_proxy(upstream, certificate, key) as port:
                def run(name, engine, sql="SELECT CAST(42 AS INT)", host="localhost", trust=True):
                    output = root / (name + ".json")
                    command = [sys.executable, str(ROOT / "tools/hs2-delegate.py"), "--host", host, "--port", str(port), "--engine", engine,
                               "--sql", sql, "--output", str(output), "--timeout-secs", "5"]
                    if trust:
                        command.extend(["--ca", str(certificate)])
                    result = subprocess.run(command, capture_output=True, text=True, timeout=20,
                                            creationflags=getattr(subprocess, "CREATE_NO_WINDOW", 0))
                    assert output.exists(), (result.stdout, result.stderr)
                    return result.returncode, json.loads(output.read_bytes())
                code, report = run("success", "default")
                assert code == 0 and report["rows"] == [[["number", "42"]]], report
                assert report["tls"] and not report["fallback_performed"] and report["timings"]["execute_and_fetch_seconds"] >= 0
                print("PASS real HS2 query delegated over verified TLS with result/timing collection")
                for engine in ("tez", "llap"):
                    code, report = run(engine, engine)
                    assert code != 0 and report["stage"] == "engine_settings" and not report["fallback_performed"] and "rows" not in report, report
                code, report = run("query_error", "default", "SELECT * FROM definitely_missing")
                assert code != 0 and report["stage"] == "query" and not report["fallback_performed"] and "rows" not in report
                print("PASS unsupported engine settings and query errors fail explicitly with no local fallback")
                code, report = run("untrusted", "default", trust=False)
                assert code != 0 and report["stage"] == "connect" and not report["fallback_performed"]
                code, report = run("wrong_host", "default", host="127.0.0.1")
                assert code != 0 and report["stage"] == "connect" and not report["fallback_performed"]
                print("PASS TLS trust and hostname failures are never bypassed")
    print("GAP: no local Apache Hive + Tez/LLAP runtime was available; real Tez DAG/LLAP scheduling remains unverified")


if __name__ == "__main__":
    main()
