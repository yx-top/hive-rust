"""Exercise HS2 and HMS using clients generated from pinned Apache Hive 4.2.1 IDLs.

Install the isolated client dependencies with
python -m pip install --target target/idl-client/python thriftpy2 ply
Then run python tools/idl-e2e.py after building hive-service.
"""
import argparse
import base64
from contextlib import contextmanager
import hashlib
import json
import os
from pathlib import Path
import shutil
import socket
import subprocess
import sys
import tempfile
import time
import urllib.request


ROOT = Path(__file__).resolve().parents[1]
RESOURCES = ROOT / "target" / "idl-client"
SOURCE_PATH = "service-rpc/if/TCLIService.thrift"
HMS_SOURCE_PATH = "standalone-metastore/metastore-common/src/main/thrift/hive_metastore.thrift"
FB303 = {
    "url": "https://github.com/apache/thrift/blob/53dd39833a08ce33582e5ff31fa18bb4735d6731/contrib/fb303/if/fb303.thrift",
    "blob": "66c8315274877296435e2b63f0d5041b9217339b",
    "sha256": "925771d4a9a4288ec95926ccc3f7a8feab68368171ae9efe34bacf21703f8547",
    "dependency_version": "0.9.3",
    "dependency_basis": "https://github.com/apache/hive/blob/5399e73aade192795d867ae6be9c6423068024f6/pom.xml",
}


def sha256(path):
    digest = hashlib.sha256()
    with path.open("rb") as stream:
        for chunk in iter(lambda: stream.read(1024 * 1024), b""):
            digest.update(chunk)
    return digest.hexdigest()


def download_json(url):
    request = urllib.request.Request(url, headers={"User-Agent": "hive-rust-idl-verification"})
    try:
        with urllib.request.urlopen(request, timeout=45) as response:
            return json.load(response)
    except urllib.error.URLError:
        # curl uses the local system's TLS trust configuration. Certificate
        # verification remains enabled on both download paths.
        result = subprocess.run(
            ["curl.exe" if os.name == "nt" else "curl", "--fail", "--location",
             "--silent", "--show-error", "--max-time", "45", url],
            check=True, capture_output=True, timeout=50,
        )
        return json.loads(result.stdout)


def cached_idl(path, record, repository="hive"):
    if not path.exists():
        document = download_json("https://api.github.com/repos/apache/" + repository +
                                 "/git/blobs/" + record["blob"])
        content = base64.b64decode(document["content"])
        if hashlib.sha256(content).hexdigest() != record["sha256"]:
            raise RuntimeError("downloaded IDL SHA-256 does not match the pinned source")
        path.parent.mkdir(parents=True, exist_ok=True)
        path.write_bytes(content)
    if sha256(path) != record["sha256"]:
        raise RuntimeError("cached IDL SHA-256 does not match the pinned source")
    return path


def pinned_idl(source_path=SOURCE_PATH):
    records = [json.loads(line) for line in
               (ROOT / "compat/4.2.1/sources.jsonl").read_text(encoding="utf-8").splitlines()]
    record = next(item for item in records if item["path"] == source_path)
    return cached_idl(RESOURCES / Path(source_path).name, record), record


def require(condition, message):
    if not condition:
        raise AssertionError(message)


def successful(response):
    require(response.status.statusCode in (0, 1), repr(response.status))
    return response


def column_rows(rowset):
    columns = []
    names = ("boolVal", "byteVal", "i16Val", "i32Val", "i64Val", "doubleVal",
             "stringVal", "binaryVal")
    for column in rowset.columns or []:
        selected = [getattr(column, name, None) for name in names]
        selected = [value for value in selected if value is not None]
        require(len(selected) == 1, "each TColumn must contain one typed column")
        typed = selected[0]
        bitmap = typed.nulls or b""
        values = []
        for index, value in enumerate(typed.values):
            is_null = index // 8 < len(bitmap) and bitmap[index // 8] & (1 << (index % 8))
            values.append(None if is_null else value)
        columns.append(values)
    require(bool(columns), "column-based rowset expected for negotiated protocol")
    require(len({len(column) for column in columns}) == 1, "column lengths differ")
    return [list(row) for row in zip(*columns)]


def verify(client, module):
    opened = successful(client.OpenSession(module.TOpenSessionReq(
        client_protocol=module.TProtocolVersion.HIVE_CLI_SERVICE_PROTOCOL_V11,
        username="idl-verification",
        configuration={},
    )))
    session = opened.sessionHandle
    require(session is not None, "OpenSession must return a handle")
    require(opened.serverProtocolVersion == 10, "expected V11 protocol negotiation")

    def execute(sql):
        response = successful(client.ExecuteStatement(module.TExecuteStatementReq(
            sessionHandle=session, statement=sql, confOverlay={}, runAsync=False,
        )))
        require(response.operationHandle is not None, "ExecuteStatement must return an operation")
        return response.operationHandle

    def close(operation):
        successful(client.CloseOperation(module.TCloseOperationReq(operationHandle=operation)))

    try:
        close(execute("CREATE TABLE idl_rows (flag BOOLEAN, tiny TINYINT, small SMALLINT, "
                      "i INT, big BIGINT, f FLOAT, d DOUBLE, s STRING)"))
        close(execute("INSERT INTO idl_rows VALUES "
                      "(true, -128, 32767, 7, 4294967297, 1.25, -3.5, '中文🙂'), "
                      "(false, 127, -32768, 8, -4294967297, 2.5, 9.25, ''), "
                      "(NULL, NULL, NULL, NULL, NULL, NULL, NULL, NULL)"))
        close(execute("CREATE TABLE idl_parts (id INT, payload STRING) PARTITIONED BY (day STRING)"))
        close(execute("INSERT INTO idl_parts PARTITION (day='today') VALUES (1, 'ready')"))
        close(execute("INSERT INTO idl_parts PARTITION (day='yesterday') VALUES (2, 'done')"))
        operation = execute("SELECT flag, tiny, small, i, big, f, d, s FROM idl_rows")
        state = successful(client.GetOperationStatus(module.TGetOperationStatusReq(
            operationHandle=operation)))
        require(state.operationState == module.TOperationState.FINISHED_STATE,
                "synchronous execution must be finished")
        metadata = successful(client.GetResultSetMetadata(module.TGetResultSetMetadataReq(
            operationHandle=operation)))
        columns = metadata.schema.columns
        require([column.columnName for column in columns] ==
                ["flag", "tiny", "small", "i", "big", "f", "d", "s"], "column names differ")
        require([column.typeDesc.types[0].primitiveEntry.type for column in columns] ==
                list(range(8)), "Hive primitive type IDs differ")

        def fetch(orientation=0):
            return successful(client.FetchResults(module.TFetchResultsReq(
                operationHandle=operation, orientation=orientation, maxRows=2, fetchType=0)))

        first = fetch()
        require(first.results.startRowOffset == 0 and first.hasMoreRows,
                "first page must start at zero and have more rows")
        second = fetch()
        require(second.results.startRowOffset == 2 and not second.hasMoreRows,
                "second page must start at two and exhaust results")
        rows = column_rows(first.results) + column_rows(second.results)
        expected = [[True, -128, 32767, 7, 4294967297, 1.25, -3.5, "中文🙂"],
                    [False, 127, -32768, 8, -4294967297, 2.5, 9.25, ""], [None] * 8]
        row_key = lambda row: json.dumps(row, ensure_ascii=True)
        require(sorted(rows, key=row_key) == sorted(expected, key=row_key),
                "typed fetched rows differ from inserted values")
        exhausted = fetch()
        require(column_rows(exhausted.results) == [] and not exhausted.hasMoreRows,
                "exhausted operation must return no rows")
        restarted = fetch(module.TFetchOrientation.FETCH_FIRST)
        require(restarted.results.startRowOffset == 0 and
                column_rows(restarted.results) == column_rows(first.results),
                "FETCH_FIRST must rewind the cursor")
        close(operation)
        closed = client.GetOperationStatus(module.TGetOperationStatusReq(operationHandle=operation))
        require(closed.status.statusCode == module.TStatusCode.INVALID_HANDLE_STATUS,
                "closed operation handle must be invalid")
        failed = client.ExecuteStatement(module.TExecuteStatementReq(
            sessionHandle=session, statement="SELECT * FROM missing_idl_table", runAsync=False))
        require(failed.status.statusCode == module.TStatusCode.ERROR_STATUS,
                "invalid SQL must return ERROR_STATUS")
        return {"server_protocol_version": opened.serverProtocolVersion,
                "row_count": len(rows), "column_count": len(columns), "rows": rows,
                "checks": ["OpenSession", "CreateTable", "InsertValues", "GetOperationStatus",
                           "GetResultSetMetadata", "FetchResultsPagination", "TypedNullValues",
                           "FetchExhaustion", "FetchFirst", "CloseOperation", "InvalidHandle",
                           "InvalidStatement", "CloseSession"]}
    finally:
        successful(client.CloseSession(module.TCloseSessionReq(sessionHandle=session)))


def verify_hms(client, module):
    require("default" in client.get_all_databases(), "default database is absent")
    database = client.get_database_req(module.GetDatabaseRequest(name="default", catalogName="hive"))
    require(database.name == "default", "get_database_req returned the wrong database")
    databases = client.get_databases_req(module.GetDatabaseObjectsRequest(catalogName="hive", pattern="def*"))
    require([database.name for database in databases.databases] == ["default"],
            "get_databases_req pattern failed")
    require(set(client.get_all_tables("default")) == {"idl_rows", "idl_parts"},
            "get_all_tables returned unexpected names")
    result = client.get_table_req(module.GetTableRequest(dbName="default", tblName="idl_rows", catName="hive"))
    require(result.table.tableName == "idl_rows" and len(result.table.sd.cols) == 8,
            "get_table_req metadata differs")
    parts = client.get_table_req(module.GetTableRequest(dbName="default", tblName="idl_parts", catName="hive")).table
    require([(key.name, key.type) for key in parts.partitionKeys] == [("day", "string")],
            "partition key schema differs")
    fields = client.get_fields_req(module.GetFieldsRequest(catName="hive", dbName="default", tblName="idl_parts"))
    require([field.name for field in fields.fields] == ["id", "payload"], "get_fields_req differs")
    schema = client.get_schema_req(module.GetSchemaRequest(catName="hive", dbName="default", tblName="idl_parts"))
    require([field.name for field in schema.fields] == ["id", "payload", "day"], "get_schema_req differs")
    partition = client.get_partition_req(module.GetPartitionRequest(
        catName="hive", dbName="default", tblName="idl_parts", partVals=["today"])).partition
    require(partition.values == ["today"] and len(partition.sd.cols) == 2,
            "get_partition_req differs")
    partition_list = client.get_partitions_req(module.PartitionsRequest(
        catName="hive", dbName="default", tblName="idl_parts", maxParts=1))
    require(len(partition_list.partitions) == 1, "get_partitions_req maxParts was ignored")
    names = client.fetch_partition_names_req(module.PartitionsRequest(
        catName="hive", dbName="default", tblName="idl_parts", maxParts=-1))
    require(set(names) == {"day=today", "day=yesterday"}, "fetch_partition_names_req differs")
    require(client.get_partition_by_name("default", "idl_parts", "day=today").values == ["today"],
            "legacy get_partition_by_name differs")
    require(client.partition_name_to_vals("day=a%2Fb") == ["a/b"], "partition name decoding differs")

    def declared_missing(call):
        try:
            call()
        except module.NoSuchObjectException:
            return
        raise AssertionError("missing metadata must raise the declared NoSuchObjectException")

    declared_missing(lambda: client.get_database_req(module.GetDatabaseRequest(name="missing_idl_db")))
    declared_missing(lambda: client.get_table_req(module.GetTableRequest(dbName="default", tblName="missing_idl_table")))
    declared_missing(lambda: client.get_partition_req(module.GetPartitionRequest(
        dbName="default", tblName="idl_parts", partVals=["missing"])))
    return {"status": "passed", "partition_count": len(names),
            "checks": ["get_all_databases", "get_database_req", "get_databases_req",
                       "get_all_tables", "get_table_req", "get_fields_req", "get_schema_req",
                       "get_partition_req", "get_partitions_req", "fetch_partition_names_req",
                       "get_partition_by_name", "partition_name_to_vals", "declared_missing_exceptions"]}


@contextmanager
def server(binary, service, run):
    with socket.socket() as reservation:
        reservation.bind(("127.0.0.1", 0))
        port = reservation.getsockname()[1]
    log_path = run / (service + ".log")
    with log_path.open("wb") as log:
        process = subprocess.Popen(
            [str(binary), service, "--listen", f"127.0.0.1:{port}",
             "--warehouse", str(run / "warehouse"), "--metastore", str(run / "metastore.json")],
            stdout=log, stderr=subprocess.STDOUT,
            creationflags=getattr(subprocess, "CREATE_NO_WINDOW", 0),
        )
        try:
            deadline = time.monotonic() + 15
            while True:
                require(process.poll() is None, service + " exited before listening")
                try:
                    with socket.create_connection(("127.0.0.1", port), timeout=0.25):
                        break
                except OSError:
                    if time.monotonic() >= deadline:
                        raise TimeoutError(service + " did not start within 15 seconds")
                    time.sleep(0.05)
            yield port
        finally:
            process.terminate()
            try:
                process.wait(timeout=5)
            except subprocess.TimeoutExpired:
                process.kill()
                process.wait(timeout=5)
            shutil.copy2(log_path, RESOURCES / log_path.name)


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--server-binary", type=Path,
                        default=ROOT / "target/debug" / ("hive-service.exe" if os.name == "nt" else "hive-service"))
    args = parser.parse_args()
    RESOURCES.mkdir(parents=True, exist_ok=True)
    sys.path.insert(0, str(RESOURCES / "python"))
    import thriftpy2
    from thriftpy2.protocol import TBinaryProtocolFactory
    from thriftpy2.rpc import make_client
    from thriftpy2.transport import TBufferedTransportFactory

    idl, provenance = pinned_idl()
    module = thriftpy2.load(str(idl), module_name="hive421_idl_thrift")
    hms_idl, hms_provenance = pinned_idl(HMS_SOURCE_PATH)
    cached_idl(RESOURCES / "share/fb303/if/fb303.thrift", FB303, repository="thrift")
    hms_module = thriftpy2.load(str(hms_idl), module_name="hms421_idl_thrift")
    with tempfile.TemporaryDirectory(prefix="run-", dir=RESOURCES) as temporary:
        run = Path(temporary)
        binary = run / args.server_binary.name
        shutil.copy2(args.server_binary, binary)
        binary_hash = sha256(binary)
        with server(binary, "hiveserver2", run) as port:
            client = make_client(module.TCLIService, "127.0.0.1", port, timeout=5000,
                                 proto_factory=TBinaryProtocolFactory(),
                                 trans_factory=TBufferedTransportFactory())
            try:
                result = verify(client, module)
            finally:
                client.close()
        with server(binary, "metastore", run) as port:
            client = make_client(hms_module.ThriftHiveMetastore, "127.0.0.1", port, timeout=5000,
                                 proto_factory=TBinaryProtocolFactory(),
                                 trans_factory=TBufferedTransportFactory())
            try:
                hms_result = verify_hms(client, hms_module)
            finally:
                client.close()
        report = {"validation_kind": "official_idl_generated_client_to_rust_server",
                  "apache_hive_server_executed": False, "hive_version": "4.2.1",
                  "idl_source": provenance["url"], "idl_sha256": provenance["sha256"],
                  "hms_idl_source": hms_provenance["url"],
                  "hms_idl_sha256": hms_provenance["sha256"], "fb303_include": FB303,
                  "server_binary_sha256": binary_hash, "thriftpy2_version": thriftpy2.__version__,
                  "status": "passed", "metastore": hms_result, **result}
        (RESOURCES / "report.json").write_text(
            json.dumps(report, ensure_ascii=False, indent=2) + "\n", encoding="utf-8")
    print(json.dumps({"status": "passed", "report": str(RESOURCES / "report.json")}, ensure_ascii=False))


if __name__ == "__main__":
    main()
