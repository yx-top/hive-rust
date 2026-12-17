#!/usr/bin/env python3
"""Exercise real async HS2 workers using the pinned official Hive 4.2.1 IDL."""
import argparse
from contextlib import contextmanager
import copy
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
def server(binary, root, query_timeout=None):
    with socket.socket() as reservation:
        reservation.bind(("127.0.0.1", 0))
        port = reservation.getsockname()[1]
    with (root / "server.log").open("w+b") as log:
        command = [str(binary), "hiveserver2", "--listen", f"127.0.0.1:{port}",
                   "--metastore", str(root / "catalog.json"), "--warehouse", str(root / "warehouse")]
        if query_timeout is not None:
            command.extend(["--query-timeout-secs", str(query_timeout)])
        process = subprocess.Popen(command,
                                   stdout=log, stderr=subprocess.STDOUT,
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
            print(log.read(4096).decode("utf-8", errors="replace"), file=sys.stderr)
            raise
        finally:
            if process.poll() is None:
                process.terminate()
            try:
                process.wait(timeout=5)
            except subprocess.TimeoutExpired:
                process.kill()
                process.wait(timeout=5)


def ok(response):
    assert response.status.statusCode in (0, 1), response.status
    return response


def verify(client, outsider, module, protocol, location, setup):
    session = ok(client.OpenSession(module.TOpenSessionReq(client_protocol=protocol))).sessionHandle
    second = ok(client.OpenSession(module.TOpenSessionReq(client_protocol=protocol))).sessionHandle

    def execute(sql, owner=session, asynchronous=True, timeout=0):
        return client.ExecuteStatement(module.TExecuteStatementReq(
            sessionHandle=owner, statement=sql, runAsync=asynchronous, queryTimeout=timeout))

    def status(operation):
        return ok(client.GetOperationStatus(module.TGetOperationStatusReq(operationHandle=operation)))

    def wait(operation, expected, seconds=10):
        deadline = time.monotonic() + seconds
        while True:
            result = status(operation)
            if result.operationState not in (0, 1, 7):
                assert result.operationState == expected, result
                assert result.operationCompleted >= result.operationStarted > 0
                return result
            assert time.monotonic() < deadline, "async operation did not reach a terminal state"
            time.sleep(0.01)

    def close(operation):
        ok(client.CloseOperation(module.TCloseOperationReq(operationHandle=operation)))

    def reusable(owner=session):
        deadline = time.monotonic() + 10
        while True:
            response = execute("SELECT 99", owner)
            if response.status.statusCode in (0, 1):
                wait(response.operationHandle, 2)
                close(response.operationHandle)
                return
            assert "active query" in (response.status.errorMessage or ""), response.status
            assert time.monotonic() < deadline, "cancelled worker did not release its session"
            time.sleep(0.01)

    if setup:
        sql = ("CREATE EXTERNAL TABLE async_slow (k INT, v INT) ROW FORMAT DELIMITED "
               "FIELDS TERMINATED BY '\\t' STORED AS TEXTFILE LOCATION "
               "'" + location.replace("\\", "\\\\").replace("'", "\\'") + "'")
        close(ok(execute(sql, asynchronous=False)).operationHandle)

    # Async completion and legacy row-based/new column-based fetching.
    operation = ok(execute("SELECT CAST(42 AS INT), CAST(NULL AS STRING)")).operationHandle
    assert operation.operationType == 0 and operation.hasResultSet
    result = wait(operation, 2)
    assert result.hasResultSet
    schema = ok(client.GetResultSetMetadata(module.TGetResultSetMetadataReq(operationHandle=operation))).schema
    assert len(schema.columns) == 2
    fetched = ok(client.FetchResults(module.TFetchResultsReq(operationHandle=operation, maxRows=1))).results
    if protocol >= 5:
        assert fetched.columns[0].i32Val.values == [42]
        assert fetched.columns[1].stringVal.nulls[0] & 1
    else:
        assert fetched.rows[0].colVals[0].i32Val.value == 42
        assert fetched.rows[0].colVals[1].stringVal.value is None
    close(operation)

    # Runtime SQL failure is attached to the returned operation, not lost in a worker.
    operation = ok(execute("SELECT * FROM definitely_missing_async_table")).operationHandle
    failed = wait(operation, 5)
    assert failed.errorMessage and failed.sqlState == "HY000"
    assert client.FetchResults(module.TFetchResultsReq(operationHandle=operation, maxRows=1)).status.statusCode == 3
    close(operation)

    long_sql = "SELECT COUNT(*) FROM async_slow a JOIN async_slow b ON a.k = b.k"
    started = time.monotonic()
    operation = ok(execute(long_sql)).operationHandle
    assert time.monotonic() - started < 2, "runAsync blocked until the long query completed"
    assert status(operation).operationState == 1
    assert client.FetchResults(module.TFetchResultsReq(operationHandle=operation, maxRows=1)).status.statusCode == 3
    assert client.GetResultSetMetadata(module.TGetResultSetMetadataReq(operationHandle=operation)).status.statusCode == 3
    assert execute("SELECT 1").status.statusCode == 3, "same-session concurrent query was accepted"
    assert outsider.GetOperationStatus(module.TGetOperationStatusReq(operationHandle=operation)).status.statusCode == 4
    forged = copy.deepcopy(operation)
    forged.operationId.secret = bytes(value ^ 255 for value in forged.operationId.secret)
    assert client.CancelOperation(module.TCancelOperationReq(operationHandle=forged)).status.statusCode == 4

    # Another session can enqueue work on the same connection while cancellation stays responsive.
    other = ok(execute("SELECT 7", second)).operationHandle
    ok(client.CancelOperation(module.TCancelOperationReq(operationHandle=operation)))
    wait(operation, 3)
    wait(other, 2)
    close(other)
    close(operation)
    reusable()

    # Server-side queryTimeout uses seconds, independent of the RPC timeout.
    operation = ok(execute(long_sql, timeout=1)).operationHandle
    timed_out = wait(operation, 8)
    assert timed_out.sqlState == "HYT00" and "timed out" in timed_out.errorMessage
    close(operation)
    reusable()

    # Closing a running operation immediately invalidates the handle and stops its worker.
    operation = ok(execute(long_sql)).operationHandle
    close(operation)
    assert client.GetOperationStatus(module.TGetOperationStatusReq(operationHandle=operation)).status.statusCode == 4
    reusable()

    # Result retention is bounded and errors expose no partially fetchable result.
    operation = ok(execute("SELECT a.v FROM async_slow a JOIN async_slow b ON a.k = b.k")).operationHandle
    limited = wait(operation, 5)
    assert "limit" in limited.errorMessage or "exceeds" in limited.errorMessage
    assert client.FetchResults(module.TFetchResultsReq(operationHandle=operation, maxRows=1)).status.statusCode == 3
    close(operation)
    reusable()

    operation = ok(execute(long_sql)).operationHandle
    ok(client.CloseSession(module.TCloseSessionReq(sessionHandle=session)))
    assert client.GetOperationStatus(module.TGetOperationStatusReq(operationHandle=operation)).status.statusCode == 4
    assert execute("SELECT 1").status.statusCode == 4
    reusable(second)
    ok(client.CloseSession(module.TCloseSessionReq(sessionHandle=second)))
    print(f"PASS Hive 4.2.1 async HS2 protocol {protocol}: running/finished/error, cancel, timeout, memory, isolation and close")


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
    source = next(json.loads(line) for line in (ROOT / "compat/4.2.1/sources.jsonl").read_text(encoding="utf-8").splitlines()
                  if json.loads(line)["path"] == "service-rpc/if/TCLIService.thrift")
    assert hashlib.sha256(idl.read_bytes()).hexdigest() == source["sha256"], "pinned IDL hash mismatch"
    module = thriftpy2.load(str(idl), module_name="hs2_async421_thrift")
    with tempfile.TemporaryDirectory(prefix="hive-async-") as temporary:
        root = Path(temporary)
        data = root / "data"
        data.mkdir()
        with (data / "part-00000.tsv").open("w", encoding="utf-8", newline="\n") as stream:
            for index in range(32768):
                stream.write(f"0\t{index}\n")
        with server(args.service.resolve(strict=True), root) as port:
            def client():
                return make_client(module.TCLIService, "127.0.0.1", port, timeout=5000,
                                   proto_factory=TBinaryProtocolFactory(), trans_factory=TBufferedTransportFactory())
            for protocol in (10, 4):
                connection, outsider = client(), client()
                try:
                    verify(connection, outsider, module, protocol, str(data), setup=protocol == 10)
                finally:
                    outsider.close()
                    connection.close()
            # Disconnect with a running operation: Server::drop must cancel and release the catalog.
            connection = client()
            session = ok(connection.OpenSession(module.TOpenSessionReq(client_protocol=10))).sessionHandle
            ok(connection.ExecuteStatement(module.TExecuteStatementReq(sessionHandle=session, runAsync=True,
                statement="SELECT COUNT(*) FROM async_slow a JOIN async_slow b ON a.k = b.k")))
            connection.close()
            connection = client()
            try:
                session = ok(connection.OpenSession(module.TOpenSessionReq(client_protocol=10))).sessionHandle
                operation = ok(connection.ExecuteStatement(module.TExecuteStatementReq(sessionHandle=session, statement="SELECT 1"))).operationHandle
                ok(connection.CloseOperation(module.TCloseOperationReq(operationHandle=operation)))
                ok(connection.CloseSession(module.TCloseSessionReq(sessionHandle=session)))
            finally:
                connection.close()
            assert (data / "part-00000.tsv").is_file()
            print("PASS async disconnect cleanup and external input preservation")
        with server(args.service.resolve(strict=True), root, query_timeout=1) as port:
            connection = make_client(module.TCLIService, "127.0.0.1", port, timeout=5000,
                                     proto_factory=TBinaryProtocolFactory(), trans_factory=TBufferedTransportFactory())
            try:
                session = ok(connection.OpenSession(module.TOpenSessionReq(client_protocol=10))).sessionHandle
                for requested_timeout in (0, 999):
                    operation = ok(connection.ExecuteStatement(module.TExecuteStatementReq(
                        sessionHandle=session, runAsync=True, queryTimeout=requested_timeout,
                        statement="SELECT COUNT(*) FROM async_slow a JOIN async_slow b ON a.k = b.k"))).operationHandle
                    deadline = time.monotonic() + 10
                    while True:
                        result = ok(connection.GetOperationStatus(module.TGetOperationStatusReq(operationHandle=operation)))
                        if result.operationState not in (0, 1, 7):
                            assert result.operationState == 8 and result.sqlState == "HYT00", result
                            break
                        assert time.monotonic() < deadline, "server timeout did not stop the query"
                        time.sleep(0.01)
                    ok(connection.CloseOperation(module.TCloseOperationReq(operationHandle=operation)))
                ok(connection.CloseSession(module.TCloseSessionReq(sessionHandle=session)))
            finally:
                connection.close()
            print("PASS server timeout applies when client timeout is omitted or exceeds server maximum")


if __name__ == "__main__":
    main()
