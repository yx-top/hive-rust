"""Exercise both Rust endpoints with independent Python Thrift clients."""

import argparse
import contextlib
import subprocess
import tempfile
from pathlib import Path

from hmsclient import hmsclient
from pyhive import hive
from pyhive.exc import OperationalError
from TCLIService.ttypes import TOperationState


@contextlib.contextmanager
def start(binary, mode, root):
    command = [
        binary, mode, "--listen", "127.0.0.1:0",
        "--metastore", root / "catalog.json", "--warehouse", root / "warehouse",
    ]
    with subprocess.Popen(command, stdout=subprocess.PIPE, text=True) as process:
        try:
            ready = process.stdout.readline()
            if not ready.startswith("listening 127.0.0.1:"):
                raise RuntimeError(f"{mode} failed to start: {ready}")
            yield int(ready.rsplit(":", 1)[1])
        finally:
            if process.poll() is None:
                process.terminate()
            try:
                process.wait(timeout=5)
            except subprocess.TimeoutExpired:
                process.kill()
                process.wait(timeout=5)


def verify(binary, root):
    with start(binary, "hiveserver2", root) as hs2, start(binary, "metastore", root) as hms:
        with hive.connect(host="127.0.0.1", port=hs2, auth="NOSASL") as conn, \
                hmsclient.HMSClient(host="127.0.0.1", port=hms) as client, \
                conn.cursor() as cursor:
            cursor.execute("CREATE DATABASE metrics")
            cursor.execute("USE metrics")
            cursor.execute(
                "CREATE TABLE events (id BIGINT, label STRING, ok BOOLEAN, amount DOUBLE) "
                "PARTITIONED BY (day STRING) STORED AS TEXTFILE"
            )
            cursor.execute(
                "INSERT INTO events PARTITION (day='2026-12-17') VALUES "
                "(1,'上海',true,1.5), (2,NULL,false,NULL), (4294967297,'north',NULL,4.5)"
            )
            cursor.arraysize = 2
            cursor.execute("SELECT * FROM events ORDER BY id")
            assert cursor.poll().operationState == TOperationState.FINISHED_STATE
            assert [item[:2] for item in cursor.description] == [
                ("id", "BIGINT_TYPE"), ("label", "STRING_TYPE"), ("ok", "BOOLEAN_TYPE"),
                ("amount", "DOUBLE_TYPE"), ("day", "STRING_TYPE"),
            ]
            assert cursor.fetchall() == [
                (1, "上海", True, 1.5, "2026-12-17"),
                (2, None, False, None, "2026-12-17"),
                (4294967297, "north", None, 4.5, "2026-12-17"),
            ]
            try:
                cursor.execute("SELECT missing FROM events")
            except OperationalError:
                pass
            else:
                raise AssertionError("unknown column succeeded")
            cursor.execute("SELECT count(*), sum(amount) FROM events")
            assert cursor.fetchall() == [(3, 6.0)]
            assert client.get_all_databases() == ["default", "metrics"]
            assert client.get_database("metrics").name == "metrics"
            assert client.get_tables("metrics", "ev*") == ["events"]
            table = client.get_table("metrics", "events")
            assert [column.name for column in table.sd.cols] == ["id", "label", "ok", "amount"]
            assert table.sd.serdeInfo.serializationLib.endswith(".LazySimpleSerDe")
            assert table.partitionKeys[0].name == "day"
            assert client.get_partition_names("metrics", "events", -1) == ["day=2026-12-17"]
            partition = client.get_partition("metrics", "events", ["2026-12-17"])
            assert partition.values == ["2026-12-17"]
            assert len(client.get_partitions("metrics", "events", 1)) == 1
            cursor.execute("DROP TABLE events")
            try:
                client.get_table("metrics", "events")
            except hmsclient.NoSuchObjectException:
                pass
            else:
                raise AssertionError("dropped table still visible via HMS")
    print("PASS PyHive NOSASL, typed pagination, errors, and shared HMS metadata")


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--service", type=Path, required=True)
    options = parser.parse_args()
    with tempfile.TemporaryDirectory(prefix="hive-thrift-") as temp:
        verify(options.service.resolve(strict=True), Path(temp))
