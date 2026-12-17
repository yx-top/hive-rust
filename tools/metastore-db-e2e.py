"""Real PostgreSQL/MySQL authority tests using existing local Docker images.

Build probe: cargo build -p hive-metastore --example backend_probe
Run: python tools/metastore-db-e2e.py --probe-binary target/debug/examples/backend_probe.exe
Only containers carrying this invocation's random ownership label are removed.
Connection URLs/passwords are supplied through temporary files, never CLI args.
"""
import argparse
import importlib.util
import json
import os
from pathlib import Path
import queue
import secrets
import subprocess
import sys
import tempfile
import threading
import time
import uuid
import urllib.request
import urllib.error

ROOT = Path(__file__).resolve().parents[1]


def run(args, **kwargs):
    return subprocess.run(list(map(str, args)), capture_output=True, text=True, timeout=30, **kwargs)


def need(condition, message):
    if not condition:
        raise AssertionError(message)


def ready(process):
    result = queue.Queue()
    threading.Thread(target=lambda: result.put(process.stdout.readline()), daemon=True).start()
    line = result.get(timeout=20)
    need(line.strip() == "READY", "probe failed before acquiring guard: " + line)


def verify_services(server, cli, catalog, warehouse, env):
    sys.path.insert(0, str(ROOT / "target/idl-client/python"))
    import thriftpy2
    from thriftpy2.rpc import make_client
    spec = importlib.util.spec_from_file_location("database_idl_e2e", ROOT / "tools/idl-e2e.py")
    idl = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(idl)
    hms_path, _ = idl.pinned_idl(idl.HMS_SOURCE_PATH)
    idl.cached_idl(idl.RESOURCES / "share/fb303/if/fb303.thrift", idl.FB303, repository="thrift")
    sql_path, _ = idl.pinned_idl()
    h = thriftpy2.load(str(hms_path), module_name="database_hms421_thrift")
    s = thriftpy2.load(str(sql_path), module_name="database_hs2421_thrift")
    services, clients = [], []
    def cli_sql(statement):
        result = run([cli, "--metastore", catalog, "--warehouse", warehouse, "-e", statement], env=env)
        need(result.returncode == 0, "DB CLI failed: " + result.stderr)
        return result.stdout
    try:
        ports, ready_urls = {}, []
        for mode in ["metastore", "hiveserver2"]:
            process = subprocess.Popen([str(server), mode, "--listen", "127.0.0.1:0",
                "--admin-listen", "127.0.0.1:0", "--metastore", str(catalog), "--warehouse", str(warehouse),
                "--audit-log", str(catalog.parent / (mode + ".audit.jsonl"))], env=env,
                stdout=subprocess.PIPE, stderr=subprocess.PIPE, text=True)
            services.append(process)
            output = queue.Queue()
            threading.Thread(target=lambda p=process, q=output: q.put((p.stdout.readline(), p.stdout.readline())), daemon=True).start()
            listener, admin = output.get(timeout=30)
            need(listener.startswith("listening ") and admin.startswith("admin "), "DB service failed to start")
            ports[mode] = int(listener.rsplit(":", 1)[1])
            admin_port = int(admin.rsplit(":", 1)[1])
            ready_url = f"http://127.0.0.1:{admin_port}/readyz"
            ready_urls.append(ready_url)
            with urllib.request.urlopen(ready_url, timeout=5) as response:
                need(response.status == 200 and response.read() == b"ready\n", "DB service was not ready")
        cli_sql("CREATE DATABASE service_shared")
        hms = make_client(h.ThriftHiveMetastore, "127.0.0.1", ports["metastore"], timeout=10000)
        hs2 = make_client(s.TCLIService, "127.0.0.1", ports["hiveserver2"], timeout=10000)
        clients.extend([hms, hs2])
        session = idl.successful(hs2.OpenSession(s.TOpenSessionReq(
            client_protocol=s.TProtocolVersion.HIVE_CLI_SERVICE_PROTOCOL_V11,
            username="database-e2e", configuration={}))).sessionHandle
        def execute(statement, fetch=False):
            operation = idl.successful(hs2.ExecuteStatement(s.TExecuteStatementReq(
                sessionHandle=session, statement=statement, confOverlay={}, runAsync=False))).operationHandle
            try:
                if fetch:
                    return idl.column_rows(idl.successful(hs2.FetchResults(s.TFetchResultsReq(
                        operationHandle=operation, orientation=0, maxRows=100))).results)
            finally:
                idl.successful(hs2.CloseOperation(s.TCloseOperationReq(operationHandle=operation)))
        execute("CREATE TABLE service_shared.events (id INT, label STRING) STORED AS TEXTFILE")
        execute("INSERT INTO service_shared.events VALUES (1,'shared-db')")
        need(hms.get_table_req(h.GetTableRequest(dbName="service_shared", tblName="events")).table.sd.cols[0].name == "id", "HMS did not see HS2 table")
        need("shared-db" in cli_sql("SELECT * FROM service_shared.events"), "CLI did not see HS2 data")
        hms.create_database(h.Database(name="hms_shared", parameters={"source": "hms"}))
        need(["hms_shared"] in execute("SHOW DATABASES", fetch=True), "HS2 did not see HMS write")
        need("hms_shared" in cli_sql("SHOW DATABASES"), "CLI did not see HMS write")
        need(not catalog.exists(), "services created JSON authority")
        secret = Path(env["HIVE_METASTORE_DB_URL_FILE"])
        original = secret.read_text(encoding="utf-8")
        try:
            secret.write_text("invalid-db-configuration", encoding="utf-8")
            for ready_url in ready_urls:
                try:
                    urllib.request.urlopen(ready_url, timeout=5).close()
                    raise AssertionError("readiness ignored unavailable DB configuration")
                except urllib.error.HTTPError as error:
                    need(error.code == 503, "unexpected failed DB readiness status")
                    error.close()
        finally:
            secret.write_text(original, encoding="utf-8")
        for ready_url in ready_urls:
            with urllib.request.urlopen(ready_url, timeout=5) as response:
                need(response.status == 200, "restored DB configuration did not restore readiness")
        idl.successful(hs2.CloseSession(s.TCloseSessionReq(sessionHandle=session)))
    finally:
        for client in clients:
            client.close()
        for process in services:
            if process.poll() is None:
                process.terminate()
            try:
                process.communicate(timeout=5)
            except subprocess.TimeoutExpired:
                process.kill()
                process.communicate(timeout=5)


def verify(binary, backend, image, server=None, cli=None):
    token = uuid.uuid4().hex
    name = "hive-db-e2e-" + token[:16]
    password = secrets.token_hex(24)
    created = False
    processes = []
    with tempfile.TemporaryDirectory(prefix="hive-db-") as temporary:
        root = Path(temporary)
        settings = root / "docker.env"
        if backend == "postgres":
            settings.write_text(f"POSTGRES_USER=hive\nPOSTGRES_DB=hive\nPOSTGRES_PASSWORD={password}\n", encoding="utf-8")
            container_port = 5432
        else:
            settings.write_text(f"MYSQL_DATABASE=hive\nMYSQL_USER=hive\nMYSQL_PASSWORD={password}\nMYSQL_ROOT_PASSWORD={password}\n", encoding="utf-8")
            container_port = 3306
        os.chmod(settings, 0o600)
        client_settings = root / "client.env"
        client_settings.write_text("MYSQL_PWD=" + password + "\n", encoding="utf-8")
        os.chmod(client_settings, 0o600)
        try:
            started = run(["docker", "run", "--detach", "--pull=never", "--name", name,
                           "--label", "hive-rust-metastore-e2e=" + token,
                           "--env-file", settings, "--publish", f"127.0.0.1::{container_port}", image])
            need(started.returncode == 0, "unable to start local " + backend + " image: " + started.stderr)
            created = True
            port = run(["docker", "port", name, str(container_port)]).stdout.strip().rsplit(":", 1)[1]
            url = (f"postgres://hive:{password}@127.0.0.1:{port}/hive?sslmode=disable" if backend == "postgres"
                   else f"mysql://hive:{password}@127.0.0.1:{port}/hive?ssl-mode=disabled")
            secret_file = root / "url.secret"
            secret_file.write_text(url, encoding="utf-8")
            os.chmod(secret_file, 0o600)
            env = {key: value for key, value in os.environ.items() if not key.startswith("HIVE_METASTORE_DB_") and key != "HIVE_METASTORE_IMPORT_JSON"}
            namespace = "e2e_" + token
            env.update(HIVE_METASTORE_DB_URL_FILE=str(secret_file), HIVE_METASTORE_DB_NAMESPACE=namespace)
            state = root / "state"
            state.mkdir()
            catalog, warehouse = state / "catalog.json", state / "warehouse"

            def command(mode, timeout=5000, database="created"):
                return [str(binary), mode, str(catalog), str(warehouse), str(timeout), database]

            def probe(mode, timeout=5000, database="created", expected=0, custom_env=None):
                result = run(command(mode, timeout, database), env=custom_env or env)
                need(password not in result.stdout + result.stderr and url not in result.stdout + result.stderr,
                     "credentials appeared in probe diagnostics")
                if expected is not None:
                    need(result.returncode == expected, mode + " failed: " + result.stdout + result.stderr)
                return result

            def wait_server():
                deadline = time.monotonic() + 90
                while True:
                    result = probe("read", expected=None)
                    if result.returncode == 0:
                        return
                    need(time.monotonic() < deadline, "database startup timed out: " + result.stderr)
                    time.sleep(0.2)

            def hold(mode):
                process = subprocess.Popen(command(mode, 10000), env=env, stdin=subprocess.PIPE,
                                           stdout=subprocess.PIPE, stderr=subprocess.PIPE, text=True)
                processes.append(process)
                ready(process)
                return process

            def release(process):
                output, error = process.communicate("\n", timeout=20)
                need(process.returncode == 0, "held probe failed: " + output + error)
                return output

            def sql(statement):
                if backend == "postgres":
                    args = ["docker", "exec", "--interactive", name, "psql", "-X", "-A", "-t", "-v", "ON_ERROR_STOP=1", "-U", "hive", "-d", "hive"]
                else:
                    args = ["docker", "exec", "--interactive", "--env-file", client_settings, name,
                            "mysql", "--batch", "--raw", "--skip-column-names", "--user=hive", "hive"]
                result = run(args, input=statement)
                need(result.returncode == 0, "direct SQL validation failed: " + result.stderr)
                return result.stdout.strip()

            def native_guard(shared):
                # Bypass Catalog's local file lock to exercise the DB guard itself.
                if backend == "postgres":
                    args = ["docker", "exec", "--interactive", name, "psql", "-X", "-q", "-A", "-t", "-v", "ON_ERROR_STOP=1", "-U", "hive", "-d", "hive"]
                else:
                    args = ["docker", "exec", "--interactive", "--env-file", client_settings, name,
                            "mysql", "--batch", "--raw", "--unbuffered", "--skip-column-names", "--user=hive", "hive"]
                process = subprocess.Popen(args, stdin=subprocess.PIPE, stdout=subprocess.PIPE, stderr=subprocess.PIPE, text=True)
                processes.append(process)
                lock = "FOR SHARE" if shared else "FOR UPDATE"
                process.stdin.write(f"BEGIN; SELECT catalog_id FROM hive_catalog_locks WHERE catalog_id='{namespace}' {lock}; SELECT 'READY';\n")
                process.stdin.flush()
                result = queue.Queue()
                def read_until_ready():
                    for line in process.stdout:
                        if line.strip() == "READY":
                            result.put(True)
                            return
                    result.put(False)
                threading.Thread(target=read_until_ready, daemon=True).start()
                need(result.get(timeout=20), "native database guard failed")
                return process

            wait_server()
            need(not catalog.exists(), "DB mode wrote a JSON authority file")
            probe("create", database="persisted")
            # An unrelated invalid JSON file must not override DB authority.
            catalog.write_text("not a JSON catalog", encoding="utf-8")
            need("persisted" in probe("read").stdout, "DB was not authoritative")
            catalog.unlink()
            reader = hold("hold-read")
            need("persisted" in probe("read", timeout=1000).stdout, "parallel shared reader blocked")
            blocked = probe("create", timeout=200, database="blocked", expected=None)
            need(blocked.returncode != 0 and "cancelled" in blocked.stderr, "writer bypassed a reader")
            release(reader)
            writer = hold("hold-write")
            need(probe("read", timeout=200, expected=None).returncode != 0, "reader bypassed writer")
            writer.kill()
            writer.communicate(timeout=10)
            need("persisted" in probe("read").stdout, "crashed writer leaked DB guard")

            native_reader = native_guard(True)
            need("persisted" in probe("read", timeout=1000).stdout, "native DB shared guard blocked a reader")
            need(probe("create", timeout=200, database="blocked", expected=None).returncode != 0, "writer bypassed native DB shared guard")
            release(native_reader)
            native_writer = native_guard(False)
            need(probe("read", timeout=200, expected=None).returncode != 0, "reader bypassed native DB exclusive guard")
            release(native_writer)

            conflict = hold("conflict")
            sql(f"UPDATE hive_catalog_state SET revision=revision+1 WHERE catalog_id='{namespace}';")
            need("CONFLICT" in release(conflict), "revision CAS did not detect a conflicting write")
            need("conflicting" not in probe("read").stdout, "conflicting write replaced authority")
            probe("detached")
            need("private_only" not in probe("read").stdout, "detached workspace wrote DB")

            probe("journal-crash", expected=86)
            need("old-data" in probe("check-data").stdout, "read-open did not exclusively recover DB journal")
            probe("journal")
            need("committed-data" in probe("check-data").stdout, "DB journal commit did not persist")
            need(not catalog.exists(), "journal recovery silently created JSON authority")
            payload = sql(f"SELECT payload FROM hive_catalog_state WHERE catalog_id='{namespace}';")
            document = json.loads(payload)
            need("persisted" in document["databases"] and document["file_commit"], "DB does not contain metadata and file commit marker")

            # Restart the database, preserving only this container's own data.
            need(run(["docker", "restart", name]).returncode == 0, "database restart failed")
            # Docker may allocate a different host port for an ephemeral mapping.
            restarted_port = run(["docker", "port", name, str(container_port)]).stdout.strip().rsplit(":", 1)[1]
            url = url.replace(f"127.0.0.1:{port}/", f"127.0.0.1:{restarted_port}/")
            secret_file.write_text(url, encoding="utf-8")
            wait_server()
            need("persisted" in probe("read").stdout, "database restart lost authoritative metadata")

            # Explicit import only, then stale local JSON is ignored again.
            catalog.write_text(payload, encoding="utf-8")
            migration = dict(env, HIVE_METASTORE_DB_NAMESPACE="import_" + token)
            need(probe("read", expected=None, custom_env=migration).returncode != 0, "implicit JSON import was accepted")
            migration["HIVE_METASTORE_IMPORT_JSON"] = "1"
            need("persisted" in probe("read", custom_env=migration).stdout, "explicit JSON import failed")
            catalog.unlink()
            need("persisted" in probe("read", custom_env=migration).stdout, "import did not become DB authority")

            if server:
                verify_services(server, cli, catalog, warehouse, env)

            secret_file.write_text(url.replace(password, "wrong-secret-do-not-print"), encoding="utf-8")
            failed = probe("read", expected=None)
            need(failed.returncode != 0 and "wrong-secret-do-not-print" not in failed.stderr, "authentication diagnostics leaked credentials")
            need(not catalog.exists(), "authentication failure fell back to JSON")
            print(json.dumps({"backend": backend, "status": "passed", "image": image,
                              "shared_services": bool(server),
                              "checks": ["native authority", "parallel shared reads", "writer exclusion/cancellation", "native DB row guards",
                                         "writer crash releases guard", "revision CAS conflict", "detached isolation",
                                         "DB-backed journal recovery/commit", "database restart", "explicit import", "credential redaction"]}))
        finally:
            for process in processes:
                if process.poll() is None:
                    process.kill()
                    process.communicate(timeout=10)
            if created:
                label = run(["docker", "inspect", "--format", '{{ index .Config.Labels "hive-rust-metastore-e2e" }}', name])
                if label.returncode == 0 and label.stdout.strip() == token:
                    run(["docker", "rm", "--force", "--volumes", name])


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--probe-binary", type=Path, default=ROOT / "target/debug/examples" / ("backend_probe.exe" if os.name == "nt" else "backend_probe"))
    parser.add_argument("--postgres-image", default="postgres:16-alpine")
    parser.add_argument("--mysql-image", default="mysql:8.4")
    parser.add_argument("--backend", choices=["postgres", "mysql", "both"], default="both")
    parser.add_argument("--server-binary", type=Path)
    parser.add_argument("--cli-binary", type=Path)
    args = parser.parse_args()
    need(args.probe_binary.is_file(), "build backend_probe or pass --probe-binary")
    need(bool(args.server_binary) == bool(args.cli_binary), "pass both --server-binary and --cli-binary")
    if args.server_binary:
        args.server_binary = args.server_binary.resolve(strict=True)
        args.cli_binary = args.cli_binary.resolve(strict=True)
    if args.backend in ("postgres", "both"):
        verify(args.probe_binary.resolve(), "postgres", args.postgres_image, args.server_binary, args.cli_binary)
    if args.backend in ("mysql", "both"):
        verify(args.probe_binary.resolve(), "mysql", args.mysql_image, args.server_binary, args.cli_binary)


if __name__ == "__main__":
    main()
