#!/usr/bin/env python3
"""Validate HS2 JDBC metadata through clients generated from the Hive 4.2.1 IDL."""
import argparse
import copy
from contextlib import contextmanager
import hashlib
import json
import os
from pathlib import Path
import socket
import subprocess
import sys
import tempfile
import time

ROOT = Path(__file__).resolve().parents[1]


@contextmanager
def server(binary, root):
    with socket.socket() as reservation:
        reservation.bind(("127.0.0.1", 0))
        port = reservation.getsockname()[1]
    with (root / "server.log").open("w+b") as log:
        process = subprocess.Popen([
            str(binary), "hiveserver2", "--listen", f"127.0.0.1:{port}",
            "--metastore", str(root / "metastore.json"), "--warehouse", str(root / "warehouse"),
        ], stdout=log, stderr=subprocess.STDOUT,
            creationflags=getattr(subprocess, "CREATE_NO_WINDOW", 0))
        try:
            deadline = time.monotonic() + 15
            while True:
                assert process.poll() is None, "HS2 exited before startup"
                try:
                    with socket.create_connection(("127.0.0.1", port), timeout=0.25):
                        break
                except OSError:
                    if time.monotonic() >= deadline:
                        raise TimeoutError("HS2 startup exceeded 15 seconds")
                    time.sleep(0.05)
            yield port
        except BaseException:
            log.flush()
            log.seek(0)
            print(log.read().decode("utf-8", errors="replace"), file=sys.stderr)
            raise
        finally:
            if process.poll() is None:
                process.terminate()
            try:
                process.wait(timeout=5)
            except subprocess.TimeoutExpired:
                process.kill()
                process.wait(timeout=5)


def successful(response):
    assert response.status.statusCode in (0, 1), response.status
    return response


def rows(rowset):
    names = ("boolVal", "byteVal", "i16Val", "i32Val", "i64Val", "doubleVal", "stringVal")
    if rowset.columns is not None:
        columns = []
        for column in rowset.columns:
            selected = [getattr(column, name, None) for name in names]
            selected = [value for value in selected if value is not None]
            assert len(selected) == 1
            typed = selected[0]
            bitmap = typed.nulls or b""
            columns.append([
                None if index // 8 < len(bitmap) and bitmap[index // 8] & (1 << (index % 8)) else value
                for index, value in enumerate(typed.values)
            ])
        assert len({len(column) for column in columns}) == 1
        return [list(row) for row in zip(*columns)]
    result = []
    for row in rowset.rows:
        cells = []
        for column in row.colVals:
            selected = [getattr(column, name, None) for name in names]
            selected = [value for value in selected if value is not None]
            assert len(selected) == 1
            cells.append(selected[0].value)
        result.append(cells)
    return result


def verify(client, outsider, module, protocol, setup=False):
    session = successful(client.OpenSession(module.TOpenSessionReq(client_protocol=protocol))).sessionHandle

    def close(operation):
        successful(client.CloseOperation(module.TCloseOperationReq(operationHandle=operation)))

    def execute(sql):
        operation = successful(client.ExecuteStatement(module.TExecuteStatementReq(
            sessionHandle=session, statement=sql, runAsync=False))).operationHandle
        close(operation)

    if setup:
        for sql in [
            "CREATE DATABASE meta_a", "CREATE DATABASE meta_b", "CREATE DATABASE metaxb",
            "CREATE TABLE meta_a.sales_one (flag BOOLEAN, tiny TINYINT, small SMALLINT, i INT, "
            "big BIGINT, f FLOAT, d DOUBLE, s STRING) PARTITIONED BY (day STRING)",
            "CREATE TABLE meta_a.salesxone (i INT)",
            "CREATE EXTERNAL TABLE meta_a.remote (id INT) LOCATION 'missing-external-metadata-only'",
        ]:
            execute(sql)

    def metadata(method, request, kind, expected_names):
        request.sessionHandle = session
        response = successful(getattr(client, method)(request))
        operation = response.operationHandle
        assert operation is not None and operation.hasResultSet and operation.operationType == kind
        assert outsider.GetOperationStatus(module.TGetOperationStatusReq(operationHandle=operation)).status.statusCode == 4
        forged = copy.deepcopy(operation)
        forged.operationId.secret = bytes(byte ^ 255 for byte in forged.operationId.secret)
        assert client.GetOperationStatus(module.TGetOperationStatusReq(operationHandle=forged)).status.statusCode == 4
        state = successful(client.GetOperationStatus(module.TGetOperationStatusReq(operationHandle=operation)))
        assert state.operationState == module.TOperationState.FINISHED_STATE and state.hasResultSet
        schema = successful(client.GetResultSetMetadata(module.TGetResultSetMetadataReq(operationHandle=operation))).schema
        assert [column.columnName for column in schema.columns] == expected_names
        assert [column.position for column in schema.columns] == list(range(1, len(expected_names) + 1))

        def fetch(orientation=0, limit=1):
            return successful(client.FetchResults(module.TFetchResultsReq(
                operationHandle=operation, orientation=orientation, maxRows=limit)))

        first = fetch()
        result = rows(first.results)
        more = first.hasMoreRows
        while more:
            page = fetch()
            assert page.results.startRowOffset == len(result)
            chunk = rows(page.results)
            assert chunk, "nonterminal metadata page must advance"
            result.extend(chunk)
            more = page.hasMoreRows
        exhausted = fetch()
        assert rows(exhausted.results) == [] and not exhausted.hasMoreRows
        assert exhausted.results.startRowOffset == len(result)
        rewind = fetch(4)
        assert rewind.results.startRowOffset == 0 and rows(rewind.results) == rows(first.results)
        invalid = client.FetchResults(module.TFetchResultsReq(operationHandle=operation, orientation=2, maxRows=1))
        assert invalid.status.statusCode == 3 and invalid.results is None
        invalid = client.FetchResults(module.TFetchResultsReq(operationHandle=operation, maxRows=-1))
        assert invalid.status.statusCode == 3 and invalid.results is None
        close(operation)
        assert client.FetchResults(module.TFetchResultsReq(operationHandle=operation, maxRows=1)).status.statusCode == 4
        assert client.GetResultSetMetadata(module.TGetResultSetMetadataReq(operationHandle=operation)).status.statusCode == 4
        return schema, result

    _, catalogs = metadata("GetCatalogs", module.TGetCatalogsReq(), 2, ["TABLE_CAT"])
    assert catalogs == []
    _, schemas = metadata("GetSchemas", module.TGetSchemasReq(schemaName=r"meta\_%"), 3, ["TABLE_SCHEM", "TABLE_CATALOG"])
    assert schemas == [["meta_a", ""], ["meta_b", ""]]
    _, table_types = metadata("GetTableTypes", module.TGetTableTypesReq(), 5, ["TABLE_TYPE"])
    assert table_types == [["MATERIALIZED_VIEW"], ["TABLE"], ["VIEW"]]
    table_names = ["TABLE_CAT", "TABLE_SCHEM", "TABLE_NAME", "TABLE_TYPE", "REMARKS", "TYPE_CAT", "TYPE_SCHEM", "TYPE_NAME", "SELF_REFERENCING_COL_NAME", "REF_GENERATION"]
    _, tables = metadata("GetTables", module.TGetTablesReq(schemaName="meta_a", tableName=r"sales\_%", tableTypes=["TABLE"]), 4, table_names)
    assert [row[:4] for row in tables] == [["", "meta_a", "sales_one", "TABLE"]]
    _, tables = metadata("GetTables", module.TGetTablesReq(schemaName="meta_a", tableName="%", tableTypes=["VIEW"]), 4, table_names)
    assert tables == []
    _, tables = metadata("GetTables", module.TGetTablesReq(schemaName="meta_a", tableName=""), 4, table_names)
    assert tables == []
    _, tables = metadata("GetTables", module.TGetTablesReq(schemaName="meta_a", tableName="%", tableTypes=[]), 4, table_names)
    assert [row[2] for row in tables] == ["remote", "sales_one", "salesxone"]

    column_names = ["TABLE_CAT", "TABLE_SCHEM", "TABLE_NAME", "COLUMN_NAME", "DATA_TYPE", "TYPE_NAME", "COLUMN_SIZE", "BUFFER_LENGTH", "DECIMAL_DIGITS", "NUM_PREC_RADIX", "NULLABLE", "REMARKS", "COLUMN_DEF", "SQL_DATA_TYPE", "SQL_DATETIME_SUB", "CHAR_OCTET_LENGTH", "ORDINAL_POSITION", "IS_NULLABLE", "SCOPE_CATALOG", "SCOPE_SCHEMA", "SCOPE_TABLE", "SOURCE_DATA_TYPE", "IS_AUTO_INCREMENT"]
    schema, columns = metadata("GetColumns", module.TGetColumnsReq(schemaName="meta_a", tableName=r"sales\_one", columnName="%"), 6, column_names)
    assert schema.columns[7].typeDesc.types[0].primitiveEntry.type == 1
    assert schema.columns[21].typeDesc.types[0].primitiveEntry.type == 2
    assert [row[3] for row in columns] == ["flag", "tiny", "small", "i", "big", "f", "d", "s", "day"]
    assert [row[4] for row in columns] == [16, -6, 5, 4, -5, 6, 8, 12, 12]
    assert [row[6] for row in columns] == [None, 3, 5, 10, 19, 7, 15, 2147483647, 2147483647]
    assert [row[8] for row in columns] == [0, 0, 0, 0, 0, 7, 15, None, None]
    assert [row[16] for row in columns] == list(range(1, 10))
    assert all(row[0] is None and row[10] == 1 and row[17] == "YES" and row[22] == "NO" for row in columns)
    _, selected = metadata("GetColumns", module.TGetColumnsReq(schemaName="META_A", tableName=r"sales\_one", columnName="d%"), 6, column_names)
    assert [row[3] for row in selected] == ["d", "day"]

    type_names = ["TYPE_NAME", "DATA_TYPE", "PRECISION", "LITERAL_PREFIX", "LITERAL_SUFFIX", "CREATE_PARAMS", "NULLABLE", "CASE_SENSITIVE", "SEARCHABLE", "UNSIGNED_ATTRIBUTE", "FIXED_PREC_SCALE", "AUTO_INCREMENT", "LOCAL_TYPE_NAME", "MINIMUM_SCALE", "MAXIMUM_SCALE", "SQL_DATA_TYPE", "SQL_DATETIME_SUB", "NUM_PREC_RADIX"]
    schema, types = metadata("GetTypeInfo", module.TGetTypeInfoReq(), 1, type_names)
    assert [row[0] for row in types] == ["BOOLEAN", "TINYINT", "SMALLINT", "INT", "BIGINT", "FLOAT", "DOUBLE", "STRING",
                                        "DECIMAL", "DATE", "TIMESTAMP", "ARRAY", "MAP", "STRUCT"]
    assert [row[1] for row in types[8:]] == [3, 91, 93, 2003, 2000, 2002]
    assert schema.columns[6].typeDesc.types[0].primitiveEntry.type == 2
    assert schema.columns[7].typeDesc.types[0].primitiveEntry.type == 0

    owned = successful(client.GetSchemas(module.TGetSchemasReq(sessionHandle=session))).operationHandle
    successful(client.CloseSession(module.TCloseSessionReq(sessionHandle=session)))
    assert client.GetOperationStatus(module.TGetOperationStatusReq(operationHandle=owned)).status.statusCode == 4
    assert client.GetCatalogs(module.TGetCatalogsReq(sessionHandle=session)).status.statusCode == 4
    print(f"PASS Hive 4.2.1 IDL HS2 metadata, protocol {protocol}, typed rows, filters, pagination and handle lifecycle")


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--service", type=Path, default=ROOT / "target/debug" / ("hive-service.exe" if os.name == "nt" else "hive-service"))
    args = parser.parse_args()
    sys.path.insert(0, str(ROOT / "target/idl-client/python"))
    import thriftpy2
    from thriftpy2.protocol import TBinaryProtocolFactory
    from thriftpy2.rpc import make_client
    from thriftpy2.transport import TBufferedTransportFactory
    idl = ROOT / "target/idl-client/TCLIService.thrift"
    source = next(json.loads(line) for line in (ROOT / "compat/4.2.1/sources.jsonl").read_text(encoding="utf-8").splitlines() if json.loads(line)["path"] == "service-rpc/if/TCLIService.thrift")
    assert hashlib.sha256(idl.read_bytes()).hexdigest() == source["sha256"], "pinned IDL hash mismatch"
    module = thriftpy2.load(str(idl), module_name="hs2_metadata421_thrift")
    with tempfile.TemporaryDirectory(prefix="hive-hs2-metadata-") as temporary:
        with server(args.service.resolve(strict=True), Path(temporary)) as port:
            client = make_client(module.TCLIService, "127.0.0.1", port, timeout=5000, proto_factory=TBinaryProtocolFactory(), trans_factory=TBufferedTransportFactory())
            outsider = make_client(module.TCLIService, "127.0.0.1", port, timeout=5000, proto_factory=TBinaryProtocolFactory(), trans_factory=TBufferedTransportFactory())
            try:
                verify(client, outsider, module, 10, setup=True)
                verify(client, outsider, module, 4)
            finally:
                outsider.close()
                client.close()


if __name__ == "__main__":
    main()
