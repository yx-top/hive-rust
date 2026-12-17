"""Verify HMS writes through pinned Hive 4.2.1 IDL and legacy hmsclient.

Dependencies: target/idl-client/python (thriftpy2, ply), and hmsclient/thrift
available on PYTHONPATH or installed in target/hms-write/python.
"""
import argparse
import copy
import importlib.util
import json
import os
from pathlib import Path
import shutil
import sys
import tempfile

ROOT = Path(__file__).resolve().parents[1]
spec = importlib.util.spec_from_file_location("idl_e2e", ROOT / "tools/idl-e2e.py")
idl = importlib.util.module_from_spec(spec)
spec.loader.exec_module(idl)


def raises(kind, action):
    try:
        action()
    except kind:
        return
    raise AssertionError("expected declared " + kind.__name__)


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--server-binary", type=Path, default=ROOT / "target/debug" /
                        ("hive-service.exe" if os.name == "nt" else "hive-service"))
    args = parser.parse_args()
    sys.path[:0] = [str(ROOT / "target/idl-client/python"), str(ROOT / "target/hms-write/python")]
    import thriftpy2
    from thriftpy2.rpc import make_client
    from thriftpy2.protocol import TBinaryProtocolFactory
    from thriftpy2.transport import TBufferedTransportFactory
    from hmsclient import hmsclient
    from hmsclient.genthrift.hive_metastore import ttypes as legacy

    hms_path, provenance = idl.pinned_idl(idl.HMS_SOURCE_PATH)
    idl.cached_idl(idl.RESOURCES / "share/fb303/if/fb303.thrift", idl.FB303, repository="thrift")
    h = thriftpy2.load(str(hms_path), module_name="write_hms421_thrift")
    sql_path, _ = idl.pinned_idl()
    s = thriftpy2.load(str(sql_path), module_name="write_hs2421_thrift")
    output = ROOT / "target/hms-write"
    output.mkdir(parents=True, exist_ok=True)

    def connect(service, port):
        return make_client(service, "127.0.0.1", port, timeout=10000,
                           proto_factory=TBinaryProtocolFactory(),
                           trans_factory=TBufferedTransportFactory())

    def table(name, external=False, path=None, partitioned=False):
        return h.Table(tableName=name, dbName="written", owner="hms-owner", createTime=123,
                       lastAccessTime=124, retention=7,
                       tableType="EXTERNAL_TABLE" if external else "MANAGED_TABLE",
                       parameters={"purpose": "write-test"},
                       partitionKeys=[h.FieldSchema(name="day", type="string", comment="partition comment")]
                       if partitioned else [],
                       sd=h.StorageDescriptor(
                           cols=[h.FieldSchema(name="id", type="int", comment="identifier"),
                                 h.FieldSchema(name="payload", type="string")],
                           location=path, numBuckets=-1, compressed=False,
                           inputFormat="org.apache.hadoop.mapred.TextInputFormat",
                           outputFormat="org.apache.hadoop.hive.ql.io.HiveIgnoreKeyTextOutputFormat",
                           serdeInfo=h.SerDeInfo(serializationLib="org.apache.hadoop.hive.serde2.lazy.LazySimpleSerDe",
                                               parameters={"field.delim": "\t"})))

    with tempfile.TemporaryDirectory(prefix="run-", dir=output) as temporary:
        run = Path(temporary)
        binary = run / args.server_binary.name
        shutil.copy2(args.server_binary, binary)
        with idl.server(binary, "metastore", run) as hp, idl.server(binary, "hiveserver2", run) as sp:
            client = connect(h.ThriftHiveMetastore, hp)
            sql = connect(s.TCLIService, sp)
            try:
                session = idl.successful(sql.OpenSession(s.TOpenSessionReq(
                    client_protocol=s.TProtocolVersion.HIVE_CLI_SERVICE_PROTOCOL_V11,
                    username="hms-write-test", configuration={}))).sessionHandle

                def execute(statement, fetch=False):
                    operation = idl.successful(sql.ExecuteStatement(s.TExecuteStatementReq(
                        sessionHandle=session, statement=statement, confOverlay={}, runAsync=False))).operationHandle
                    try:
                        if fetch:
                            return idl.column_rows(idl.successful(sql.FetchResults(s.TFetchResultsReq(
                                operationHandle=operation, orientation=0, maxRows=100))).results)
                    finally:
                        idl.successful(sql.CloseOperation(s.TCloseOperationReq(operationHandle=operation)))

                db = h.Database(name="written", description="created over HMS", ownerName="owner",
                                ownerType=1, parameters={"purpose": "test"}, createTime=120)
                assert client.create_database(db) is None
                raises(h.AlreadyExistsException, lambda: client.create_database(db))
                read_db = client.get_database_req(h.GetDatabaseRequest(name="written"))
                assert read_db.description == db.description and read_db.ownerName == "owner"
                assert read_db.parameters == db.parameters
                assert client.create_table_req(h.CreateTableRequest(table=table("managed"))) is None
                read = client.get_table_req(h.GetTableRequest(dbName="written", tblName="managed")).table
                assert (read.owner, read.createTime, read.retention) == ("hms-owner", 123, 7)
                assert read.sd.cols[0].comment == "identifier"
                raises(h.AlreadyExistsException, lambda: client.create_table(table("managed")))
                raises(h.NoSuchObjectException, lambda: client.create_table(
                    h.Table(tableName="missing", dbName="missing", sd=table("x").sd)))
                invalid = table("invalid")
                invalid.sd.cols[0].type = "array<>"
                raises(h.InvalidObjectException, lambda: client.create_table(invalid))
                nested = table("nested")
                nested.sd.cols[0].type = "array<int>"
                client.create_table(nested)
                metadata = client.get_table_req(h.GetTableRequest(dbName="written", tblName="nested")).table
                assert metadata.sd.cols[0].type.lower() == "array<int>"
                client.drop_table("written", "nested", True)
                execute("INSERT INTO written.managed VALUES (7, 'native')")
                assert execute("SELECT id,payload FROM written.managed", True) == [[7, "native"]]
                raises(h.InvalidOperationException, lambda: client.drop_database("written", True, False))

                client.create_table(table("parts", partitioned=True))
                def part(value):
                    return h.Partition(values=[value], dbName="written", tableName="parts",
                                       createTime=125, parameters={"source": "hms"})
                first = client.add_partition(part("a/b"))
                assert first.parameters == {"source": "hms"} and first.createTime == 125
                raises(h.AlreadyExistsException, lambda: client.add_partition(part("a/b")))
                assert client.append_partition_by_name("written", "parts", "day=other").values == ["other"]
                added = client.add_partitions_req(h.AddPartitionsRequest(
                    dbName="written", tblName="parts", parts=[part("batch1"), part("batch2")], ifNotExists=False))
                assert len(added.partitions) == 2
                raises(h.AlreadyExistsException, lambda: client.add_partitions([part("rollback"), part("other")]))
                raises(h.NoSuchObjectException, lambda: client.get_partition_req(h.GetPartitionRequest(
                    dbName="written", tblName="parts", partVals=["rollback"])))
                execute("INSERT INTO written.parts PARTITION(day='a/b') VALUES (9,'partition')")
                assert execute("SELECT id,payload,day FROM written.parts", True) == [[9, "partition", "a/b"]]
                assert client.drop_partition_req(h.DropPartitionRequest(
                    dbName="written", tblName="parts", partVals=["other"], deleteData=True)) is True
                assert client.drop_partition_by_name("written", "parts", "day=batch1", True) is True
                # Optional deleteData has no IDL default: an absent value is false.
                kept = client.append_partition("written", "parts", ["kept"])
                kept_path = Path(json.loads((run / "metastore.json").read_text(encoding="utf-8"))
                                 ["databases"]["written"]["tables"]["parts"]["partitions"][-1]["location"]) / "data.tsv"
                assert client.drop_partition_req(h.DropPartitionRequest(
                    dbName="written", tblName="parts", partVals=["kept"]))
                assert kept_path.exists()
                remaining = client.drop_partitions_req(h.DropPartitionsRequest(
                    dbName="written", tblName="parts",
                    parts=h.RequestPartsSpec(names=["day=batch2"]), deleteData=True,
                    ifExists=False, needResult=True))
                assert [p.values for p in remaining.partitions] == [["batch2"]]
                client.add_partition(part("__HIVE_DEFAULT_PARTITION__"))
                assert client.drop_partition("written", "parts", ["__HIVE_DEFAULT_PARTITION__"], True)

                numeric = table("numbers", partitioned=True)
                numeric.partitionKeys[0].type = "int"
                client.create_table(numeric)
                assert client.append_partition("written", "numbers", ["42"]).values == ["42"]

                external = run / "external"
                external.mkdir()
                source = external / "data.tsv"
                source.write_text("11\tuntouched\n", encoding="utf-8")
                client.create_table_with_environment_context(table("external", True, external.as_uri()), None)
                assert execute("SELECT id,payload FROM written.external", True) == [[11, "untouched"]]
                client.drop_table("written", "external", True)
                assert source.read_text(encoding="utf-8") == "11\tuntouched\n"

                # A client generated by Apache Thrift, independent of thriftpy2.
                with hmsclient.HMSClient(host="127.0.0.1", port=hp) as old:
                    old.create_database(legacy.Database(name="legacy_write", description="legacy"))
                    assert old.get_database("legacy_write").description == "legacy"
                    old_table = old.get_table("written", "managed")
                    old_table.tableName = "legacy_table"
                    old_table.sd.location = None
                    old.create_table(old_table)
                    assert old.get_table("written", "legacy_table").owner == "hms-owner"
                    old.drop_table("written", "legacy_table", True)
                    old.drop_database("legacy_write", True, False)

                # deleteData=false retains the exact owned file while removing metadata.
                before = json.loads((run / "metastore.json").read_text(encoding="utf-8"))
                data = Path(before["databases"]["written"]["tables"]["managed"]["location"]) / "data.tsv"
                client.drop_table_req(h.DropTableRequest(dbName="written", tableName="managed", deleteData=False))
                assert data.exists()
                raises(h.NoSuchObjectException, lambda: client.drop_table("written", "managed", True))
                client.drop_database_req(h.DropDatabaseRequest(
                    name="written", ignoreUnknownDb=False, deleteData=True, cascade=True))
                assert data.exists()
                idl.successful(sql.CloseSession(s.TCloseSessionReq(sessionHandle=session)))
            finally:
                client.close()
                sql.close()
        report = {"status": "passed", "validation_kind": "official_idl_and_legacy_client_to_rust_server",
                  "apache_hive_server_executed": False, "hive_version": "4.2.1",
                  "hms_idl_sha256": provenance["sha256"], "server_binary_sha256": idl.sha256(binary),
                  "checks": ["database/table/partition writes", "declared exceptions", "batch rollback",
                             "metadata roundtrip", "HS2 query visibility", "external data survival",
                             "deleteData=false", "legacy hmsclient"]}
        (output / "report.json").write_text(json.dumps(report, indent=2) + "\n", encoding="utf-8")
    print(json.dumps({"status": "passed", "report": str(output / "report.json")}))


if __name__ == "__main__":
    main()
