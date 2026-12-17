"""Isolated migration tests: official Hive 4.2.1 IDL fixture + two Rust HMS.

No cargo, downloads, business endpoints or business data. The source fixture is
a Python server generated from the unchanged pinned Apache IDL; it is explicitly
not an Apache Java HMS process. Only this test requires thriftpy2 (cached in
target/idl-client/python); the migration utility is standard-library-only.
"""
import argparse
import copy
import hashlib
import importlib.util
import json
import os
from pathlib import Path
import queue
import shutil
import subprocess
import sys
import tempfile
import threading
import time


ROOT = Path(__file__).resolve().parents[1]
spec = importlib.util.spec_from_file_location("hms_migration", ROOT / "tools/hms-migrate.py")
m = importlib.util.module_from_spec(spec)
spec.loader.exec_module(m)


def fixture_worker(path):
    sys.path.insert(0, str(ROOT / "target/idl-client/python"))
    import thriftpy2
    from thriftpy2.rpc import make_server
    from thriftpy2.protocol import TBinaryProtocolFactory
    from thriftpy2.transport import TMemoryBuffer
    idl_path = ROOT / "target/idl-client/hive_metastore.thrift"
    records = [json.loads(line) for line in (ROOT / "compat/4.2.1/sources.jsonl").read_text().splitlines()]
    record = next(item for item in records if item["path"].endswith("/hive_metastore.thrift"))
    m.require(hashlib.sha256(idl_path.read_bytes()).hexdigest() == record["sha256"], "official HMS IDL hash mismatch")
    h = thriftpy2.load(str(idl_path), module_name="migration_source421_thrift")
    config = json.loads(Path(path).read_text())
    models = []
    for entry in config:
        cls = {"database": h.Database, "table": h.Table, "partition": h.Partition}[entry["kind"]]
        item = cls()
        item.read(TBinaryProtocolFactory().get_protocol(TMemoryBuffer(m.wire.encode(m.unpack(entry["thrift_base64"])))))
        models.append((entry["kind"], item))

    class Handler:
        def get_database(self, name):
            return next(item for kind, item in models if kind == "database" and item.name == name)

        def get_all_tables(self, db_name):
            return [item.tableName for kind, item in models if kind == "table" and item.dbName == db_name]

        def get_table(self, db_name, tbl_name):
            return next(item for kind, item in models if kind == "table" and item.dbName == db_name and item.tableName == tbl_name)

        def get_table_req(self, req):
            return h.GetTableResult(table=self.get_table(req.dbName, req.tblName))

        def get_all_table_constraints(self, request):
            return h.AllTableConstraintsResponse(allTableConstraints=h.SQLAllTableConstraints(
                primaryKeys=[], foreignKeys=[], uniqueConstraints=[], notNullConstraints=[], defaultConstraints=[], checkConstraints=[]))

        def get_partition_names(self, db_name, tbl_name, max_parts):
            from urllib.parse import quote
            keys = self.get_table(db_name, tbl_name).partitionKeys
            return ["/".join(key.name + "=" + quote(val, safe="") for key, val in zip(keys, item.values))
                    for kind, item in models if kind == "partition" and item.dbName == db_name and item.tableName == tbl_name][:max_parts]

        def get_partition_by_name(self, db_name, tbl_name, part_name):
            from urllib.parse import unquote
            values = [unquote(piece.split("=", 1)[1]) for piece in part_name.split("/")]
            return next(item for kind, item in models if kind == "partition" and item.dbName == db_name and
                        item.tableName == tbl_name and item.values == values)

    server = make_server(h.ThriftHiveMetastore, Handler(), "127.0.0.1", 1, client_timeout=30000)
    server.trans.port = 0
    server.daemon = True
    thread = threading.Thread(target=server.serve, daemon=True)
    thread.start()
    deadline = time.monotonic() + 10
    while time.monotonic() < deadline:
        if server.trans.sock and server.trans.sock.getsockname()[1]:
            print("fixture " + str(server.trans.sock.getsockname()[1]), flush=True)
            thread.join()
            return
        time.sleep(0.01)
    raise RuntimeError("official-IDL fixture failed to start")


def fixtures(run):
    source = run / "source-data" / "migration_fixture"
    source.mkdir(parents=True)
    db = {"name": "migration_fixture", "description": "official IDL metadata fixture", "location": str(source),
          "parameters": {"purpose": "isolated-migration"}, "owner": "fixture-owner", "owner_type": 1, "create_time": 120}
    records = [{"kind": "database", "thrift_base64": m.pack(m.build("database", db))}]
    sentinel = source / "do-not-touch.bin"
    sentinel.write_bytes(b"business-data-sentinel\x00\xff")
    for fmt, name, managed in (("TEXTFILE", "text_parts", False), ("ORC", "orc_table", False),
                               ("PARQUET", "parquet_table", False), ("TEXTFILE", "managed_table", True)):
        table = {"db": db["name"], "name": name, "owner": "table-owner", "create_time": 121,
                 "last_access_time": 122, "retention": 7,
                 "storage": {"columns": [{"name": "id", "type": "bigint", "comment": "identifier"},
                                         {"name": "payload", "type": "string", "comment": "UTF-8"}],
                             "location": str(source / name), "format": fmt, "serde_parameters": {}},
                 "partition_keys": [{"name": "day", "type": "string", "comment": "partition"}] if name == "text_parts" else [],
                 "parameters": {"comment": "fixture " + fmt, "transactional": "false"},
                 "table_type": "MANAGED_TABLE" if managed else "EXTERNAL_TABLE"}
        if not managed:
            table["parameters"]["EXTERNAL"] = "TRUE"
        if fmt == "TEXTFILE":
            table["parameters"]["field.delim"] = "\t"
        Path(table["storage"]["location"]).mkdir()
        (Path(table["storage"]["location"]) / "sentinel.bin").write_bytes((name + "\n").encode())
        records.append({"kind": "table", "thrift_base64": m.pack(m.build("table", table))})
        if table["partition_keys"]:
            for index, val in enumerate(("2026-12-17", "汉字/a")):
                sd = copy.deepcopy(table["storage"])
                sd["location"] = str(source / name / ("partition-" + str(index)))
                Path(sd["location"]).mkdir()
                (Path(sd["location"]) / "data.tsv").write_text("1\tkept\n", encoding="utf-8")
                sd["serde_parameters"] = {"field.delim": "\t"}
                partition = {"db": db["name"], "table": name, "values": [val], "create_time": 123,
                             "last_access_time": 124, "storage": sd, "parameters": {"purpose": "partition-fixture"}}
                records.append({"kind": "partition", "thrift_base64": m.pack(m.build("partition", partition, table))})
    return records, source


def raises(call, text=None):
    try:
        call()
    except Exception as error:
        if text:
            m.require(text in str(error), "unexpected failure: " + str(error))
        return
    raise AssertionError("expected failure")


def run_tests(binary_path, run, report):
    entries, source = fixtures(run)
    original_files = {str(path.relative_to(source)): hashlib.sha256(path.read_bytes()).hexdigest()
                      for path in source.rglob("*") if path.is_file()}
    config = run / "fixture.json"
    config.write_text(json.dumps(entries), encoding="utf-8")
    fixture_stderr = (run / "fixture.stderr").open("wb")
    fixture = subprocess.Popen([sys.executable, str(Path(__file__).resolve()), "--fixture-worker", str(config)],
        stdout=subprocess.PIPE, stderr=fixture_stderr, text=True,
        creationflags=getattr(subprocess, "CREATE_NO_WINDOW", 0))
    servers = []
    clients = []
    try:
        announcements = queue.Queue()
        threading.Thread(target=lambda: announcements.put(fixture.stdout.readline().strip()), daemon=True).start()
        line = announcements.get(timeout=20)
        m.require(line.startswith("fixture "), "fixture failed; inspect local fixture.stderr")
        source_client = m.HMS("127.0.0.1", int(line.split()[1]))
        clients.append(source_client)
        snapshot = m.export(source_client, ["migration_fixture"])
        m.require(snapshot == m.export(source_client, ["migration_fixture"]), "source export was unstable")
        m.require(len(snapshot["records"]) == 7, "fixture object count differs")
        report["checks"].append("official_421_idl_source_export_two_identical_full_reads")
        def cli(*arguments):
            completed = subprocess.run([sys.executable, str(ROOT / "tools/hms-migrate.py"), *map(str, arguments)],
                                       capture_output=True, text=True, timeout=30)
            m.require(completed.returncode == 0, "migration CLI failed: " + completed.stdout + completed.stderr)
            return json.loads(completed.stdout)
        snapshot_path = run / "cli-snapshot.json"
        cli("export", "--source-port", int(line.split()[1]), "--database", "migration_fixture", "--output", snapshot_path)
        loaded, _ = m.load(snapshot_path, "hms_snapshot")
        m.require(loaded == snapshot, "CLI snapshot differs")
        raises(lambda: m.plan(snapshot, m.digest(snapshot), run / "target-a-data"), "externalize-managed")
        report["checks"].append("managed_conversion_requires_explicit_option")
        raises(lambda: m.export(source_client, ["migration_fixture"], 1), "export limit")
        report["checks"].append("partition_export_limit_fails_instead_of_truncating")
        binary = run / binary_path.name
        shutil.copy2(binary_path, binary)
        for name in ("a", "b"):
            server_run = run / ("server-" + name)
            server_run.mkdir()
            server = m.wire.Server(binary, "metastore", server_run, 1)
            servers.append(server)
            client = m.HMS("127.0.0.1", server.rpc)
            clients.append(client)
            document = m.plan(snapshot, m.digest(snapshot), run / ("target-" + name + "-data"), True)
            checksum = m.digest(document)
            journal = run / (name + ".jsonl")
            if name == "a":
                raises(lambda: m.apply(client, document, checksum, journal, stop_after=2), "injected interruption")
                with journal.open("ab") as stream:
                    stream.write(b'{"partial_crash_record":')
                report["checks"].append("apply_interruption_and_partial_journal_recovery")
            else:
                conflict = copy.deepcopy(document["records"][0]["model"])
                conflict["description"] = "conflict must remain intact"
                client.rpc("create_database", {1: m.build("database", conflict)})
                raises(lambda: m.apply(client, document, checksum, journal), "destination conflict")
                tables = client.rpc("get_all_tables", {1: m.wire.string("migration_fixture")})
                m.require(tables[1][1] == [], "preflight conflict wrote child objects")
                # This removal is solely in a new isolated test service. The
                # migration tool itself never issues a DROP/ALTER RPC.
                client.rpc("drop_database", {1: m.wire.string("migration_fixture"), 2: m.wire.value(2, 0), 3: m.wire.value(2, 0)})
                report["checks"].append("destination_conflict_preflight_is_nonmutating")
            m.apply(client, document, checksum, journal)
            m.require(m.apply(client, document, checksum, verify_only=True)["status"] == "passed", "verification failed")
            catalog = server_run / "catalog.json"
            before = catalog.read_bytes()
            second = m.apply(client, document, checksum, journal)
            m.require(all(item["action"] == "verified_existing" for item in second["objects"]), "rerun was not idempotent")
            m.require(catalog.read_bytes() == before, "idempotent reapply changed catalog")
            report["checks"].append("destination_" + name + "_strict_verified_idempotent_7_objects")
            if name == "a":
                plan_path = run / "cli-plan.json"
                cli("plan", "--snapshot", snapshot_path, "--target-root", run / "target-a-data",
                    "--externalize-managed", "--output", plan_path)
                cli("apply", "--target-port", server.rpc, "--plan", plan_path, "--journal", run / "cli-journal.jsonl")
                cli("verify", "--target-port", server.rpc, "--plan", plan_path)
                m.require(catalog.read_bytes() == before, "CLI reapply mutated existing catalog")
                report["checks"].append("export_plan_apply_verify_cli_roundtrip")
                # The test server intentionally has a one-second idle timeout;
                # independent CLI invocations can outlive the old connection.
                client.close()
                client = m.HMS("127.0.0.1", server.rpc)
                clients.append(client)
            # Same object name but altered metadata must fail verification.
            damaged = copy.deepcopy(document)
            damaged["records"][1]["model"]["owner"] = "wrong-owner"
            damaged["records"][1]["sha256"] = m.digest(damaged["records"][1]["model"])
            parent = None
            damaged["records"][1]["thrift_base64"] = m.pack(m.build("table", damaged["records"][1]["model"], parent))
            raises(lambda: m.apply(client, damaged, m.digest(damaged), verify_only=True), "destination conflict")
        for variant in ("acid", "complex", "bucket", "privileges", "view"):
            bad = copy.deepcopy(snapshot)
            table = next(entry for entry in bad["records"] if entry["kind"] == "table")
            raw = m.unpack(table["thrift_base64"])
            if variant == "acid":
                raw[1][9] = m.wire_map({"transactional": "true"})
            elif variant == "complex":
                raw[1][7][1][1][1][1][0][2] = m.wire.string("array<string>")
            elif variant == "bucket":
                raw[1][7][1][6] = m.wire.value(8, 4)
            elif variant == "privileges":
                raw[1][13] = m.wire.object_value({1: m.wire_map({"alice": "grant"})})
            else:
                raw[1][12] = m.wire.string("VIRTUAL_VIEW")
            table["thrift_base64"] = m.pack(raw)
            raises(lambda: m.plan(bad, m.digest(bad), run / "negative-data", True))
            report["checks"].append("reject_unsupported_" + variant)
        after_files = {str(path.relative_to(source)): hashlib.sha256(path.read_bytes()).hexdigest()
                       for path in source.rglob("*") if path.is_file()}
        m.require(after_files == original_files, "migration modified source data")
        report["checks"].append("all_source_data_sentinels_unchanged")
        report["objects_per_destination"] = 7
        report["source_fixture"] = "unchanged official Hive 4.2.1 generated IDL Python server; not Apache Java HMS"
        report["apache_java_hms_executed"] = False
    finally:
        for client in clients:
            client.close()
        for server in servers:
            server.close()
        fixture.terminate()
        fixture.wait(timeout=10)
        fixture.stdout.close()
        fixture_stderr.close()


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--binary", type=Path, default=ROOT / "target/debug" /
                        ("hive-service.exe" if os.name == "nt" else "hive-service"))
    parser.add_argument("--fixture-worker", type=Path, help=argparse.SUPPRESS)
    args = parser.parse_args()
    if args.fixture_worker:
        fixture_worker(args.fixture_worker)
        return 0
    report = {"status": "running", "checks": []}
    run = Path(tempfile.mkdtemp(prefix="hms-migrate-e2e-", dir=ROOT / "target"))
    try:
        run_tests(args.binary.resolve(strict=True), run, report)
        report["status"] = "passed"
    except Exception as error:
        report.update(status="failed", error=repr(error))
    m.new_json(run / "report.json", report)
    print(json.dumps(dict(report, report=str(run / "report.json")), indent=2))
    return 0 if report["status"] == "passed" else 1


if __name__ == "__main__":
    sys.exit(main())
