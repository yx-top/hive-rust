#!/usr/bin/env python3
"""Run native Hive against an isolated, temporary three-replica HDFS cluster."""
import argparse
import contextlib
import os
from pathlib import Path
import socket
import subprocess
import tempfile
import time


def binary(directory, name):
    executable = directory / (name + (".exe" if os.name == "nt" else ""))
    if not executable.is_file():
        raise RuntimeError(f"missing executable {executable}")
    return str(executable.resolve())


def ports(count):
    with contextlib.ExitStack() as stack:
        sockets = [stack.enter_context(socket.socket()) for _ in range(count)]
        for listener in sockets:
            listener.bind(("127.0.0.1", 0))
        return [listener.getsockname()[1] for listener in sockets]


def wait_ready(process, port):
    deadline = time.monotonic() + 20
    while time.monotonic() < deadline:
        if process.poll() is not None:
            raise RuntimeError(f"service exited with {process.returncode}")
        try:
            with socket.create_connection(("127.0.0.1", port), timeout=0.2):
                return
        except OSError:
            time.sleep(0.1)
    raise RuntimeError(f"service on port {port} did not start")


def run(arguments):
    result = subprocess.run(arguments, capture_output=True, text=True, timeout=45)
    if result.returncode:
        raise RuntimeError(
            f"command failed ({result.returncode}): {' '.join(map(str, arguments))}\n"
            f"{result.stdout}\n{result.stderr}"
        )
    return result.stdout


def verify(hadoop_bin, hive, hadoop_only=False):
    executables = {name: binary(hadoop_bin, name) for name in ["namenode", "datanode", "webhdfs", "hdfs"]}
    if not hadoop_only:
        if hive is None or not hive.is_file():
            raise RuntimeError(f"missing Hive executable {hive}")
        hive = str(hive.resolve())
    nn_port, http_port, *dn_ports = ports(5)
    address = lambda port: f"127.0.0.1:{port}"
    processes = []
    with tempfile.TemporaryDirectory(prefix="hive-hdfs-e2e-") as directory:
        root = Path(directory)
        logs = []
        try:
            def start(name, arguments, port):
                log = open(root / f"{name}.log", "w+", encoding="utf-8")
                logs.append((name, log))
                process = subprocess.Popen(arguments, stdout=log, stderr=log)
                processes.append(process)
                wait_ready(process, port)

            nn = [executables["namenode"], "--bind", address(nn_port), "--data-dir", str(root / "name")]
            for port in dn_ports:
                nn += ["--datanode", address(port)]
            start("namenode", nn, nn_port)
            for index, port in enumerate(dn_ports):
                start(f"datanode-{index}", [executables["datanode"], "--bind", address(port), "--data-dir", str(root / f"data-{index}"), "--namenode", address(nn_port), "--heartbeat-seconds", "1"], port)
            start("webhdfs", [executables["webhdfs"], "--listen", address(http_port), "--namenode", address(nn_port)], http_port)

            def hdfs(user, *arguments):
                return run([executables["hdfs"], "-fs", f"hdfs://{address(nn_port)}", "-user", user, "dfs", *arguments])

            hdfs("hdfs", "-mkdir", "/hive")
            hdfs("hdfs", "-chown", "alice", "/hive")
            local = root / "part.tsv"
            local.write_bytes(b"1\tred\n2\tblue\n3\tgreen\n")
            hidden = root / "hidden.tsv"
            hidden.write_bytes(b"999\thidden\n")
            hdfs("alice", "-put", str(local), "/hive/part-00000")
            hdfs("alice", "-put", str(hidden), "/hive/_hidden")
            hdfs("alice", "-put", str(hidden), "/hive/.hidden")
            assert hdfs("alice", "-cat", "/hive/part-00000") == "1\tred\n2\tblue\n3\tgreen\n"
            if hadoop_only:
                print("PASS three-replica HDFS upload, permissions, and native readback")
                return
            command = [hive, "--metastore", str(root / "metastore.json"), "--warehouse", str(root / "warehouse"), "--user", "alice", "-e"]
            sql = (
                "CREATE EXTERNAL TABLE remote_rows (id INT, color STRING) "
                "ROW FORMAT DELIMITED FIELDS TERMINATED BY '\\t' STORED AS TEXTFILE "
                f"LOCATION 'webhdfs://{address(http_port)}/hive'; "
                "SELECT id, color FROM remote_rows WHERE id >= 2;"
            )
            output = run(command + [sql])
            assert output.strip().splitlines() == ["2\tblue", "3\tgreen"], repr(output)
            def remote_files(directory="/hive"):
                return {
                    line.split()[-1]
                    for line in hdfs("alice", "-ls", directory).splitlines()
                    if line.split() and line.split()[-1].startswith(directory + "/")
                }

            original_files = remote_files()
            run(command + ["INSERT INTO remote_rows VALUES (4, 'gold');"])
            appended_files = remote_files() - original_files
            assert len(appended_files) == 1, appended_files
            appended = appended_files.pop()
            assert appended.startswith("/hive/part-"), appended
            assert remote_files() == original_files | {appended}
            assert hdfs("alice", "-cat", appended) == "4\tgold\n"
            assert hdfs("alice", "-cat", "/hive/part-00000") == "1\tred\n2\tblue\n3\tgreen\n"
            output = run(command + ["SELECT id, color FROM remote_rows WHERE id >= 2 ORDER BY id;"])
            assert output.strip().splitlines() == ["2\tblue", "3\tgreen", "4\tgold"], repr(output)
            overwrite = subprocess.run(
                command + ["INSERT OVERWRITE TABLE remote_rows VALUES (5, 'forbidden');"],
                capture_output=True, text=True, timeout=45,
            )
            assert overwrite.returncode != 0 and overwrite.stderr.strip(), overwrite
            assert remote_files() == original_files | {appended}
            assert hdfs("alice", "-cat", appended) == "4\tgold\n"
            run(command + ["DROP TABLE remote_rows;"])
            assert hdfs("alice", "-cat", "/hive/part-00000") == "1\tred\n2\tblue\n3\tgreen\n"
            assert hdfs("alice", "-cat", appended) == "4\tgold\n"
            assert hdfs("alice", "-cat", "/hive/.hidden") == "999\thidden\n"
            assert hdfs("alice", "-cat", "/hive/_hidden") == "999\thidden\n"
            print("PASS three-replica HDFS upload, WebHDFS scan and append, hidden file filtering, OVERWRITE rejection, and external DROP preservation")

            for storage in ["ORC", "PARQUET"]:
                suffix = storage.lower()
                directory = f"/columnar-{suffix}"
                table = f"remote_{suffix}"
                hdfs("hdfs", "-mkdir", directory)
                hdfs("hdfs", "-chown", "alice", directory)
                create = (
                    f"CREATE EXTERNAL TABLE {table} (id INT, color STRING, active BOOLEAN) "
                    f"STORED AS {storage} LOCATION 'webhdfs://{address(http_port)}{directory}';"
                )
                run(command + [create])
                assert run(command + [f"SELECT COUNT(*) FROM {table};"]) == "0\n"
                assert remote_files(directory) == set()

                def download_bytes(remote, checkpoint):
                    local = root / f"{suffix}-{checkpoint}-{Path(remote).name}"
                    hdfs("alice", "-get", remote, str(local))
                    return local.read_bytes()

                run(command + [f"INSERT INTO {table} VALUES (1, 'red', true), (2, NULL, false);"])
                original_parts = remote_files(directory)
                assert len(original_parts) == 1, original_parts
                assert all(Path(part).name.startswith("part-") for part in original_parts)
                original_bytes = {
                    part: download_bytes(part, "original") for part in original_parts
                }
                for data in original_bytes.values():
                    if storage == "ORC":
                        assert data.startswith(b"ORC"), data[:8]
                    else:
                        assert data.startswith(b"PAR1") and data.endswith(b"PAR1"), data[:8]
                assert run(command + [f"SELECT id, color, active FROM {table} ORDER BY id;"]) == (
                    "1\tred\ttrue\n2\tNULL\tfalse\n"
                )

                run(command + [
                    f"INSERT INTO {table} SELECT id, color, active FROM {table} WHERE id = 1;"
                ])
                published_parts = remote_files(directory)
                added_parts = published_parts - original_parts
                assert len(added_parts) == 1 and len(published_parts) == 2, published_parts
                expected_rows = "1\tred\ttrue\n1\tred\ttrue\n2\tNULL\tfalse\n"
                assert run(command + [f"SELECT id, color, active FROM {table} ORDER BY id;"]) == expected_rows
                published_bytes = {
                    part: download_bytes(part, "appended") for part in published_parts
                }
                for part, data in original_bytes.items():
                    assert published_bytes[part] == data, f"append changed existing {storage} file {part}"
                assert all(Path(part).name.startswith("part-") for part in published_parts)

                run(command + [f"DROP TABLE {table};"])
                assert remote_files(directory) == published_parts
                for part, data in published_bytes.items():
                    assert download_bytes(part, "after-drop") == data, f"DROP changed {storage} file {part}"
                # Re-register the retained files to verify they remain queryable.
                run(command + [create])
                assert run(command + [f"SELECT id, color, active FROM {table} ORDER BY id;"]) == expected_rows
                run(command + [f"DROP TABLE {table};"])
                print(f"PASS {storage} WebHDFS VALUES, INSERT SELECT append, binary file preservation, and DROP/re-register reads")
        except BaseException:
            for name, log in logs:
                log.flush()
                log.seek(0)
                print(f"--- {name} ---\n{log.read()}")
            raise
        finally:
            for process in reversed(processes):
                if process.poll() is None:
                    process.terminate()
            for process in reversed(processes):
                try:
                    process.wait(timeout=5)
                except subprocess.TimeoutExpired:
                    process.kill()
                    process.wait(timeout=5)
            for _, log in logs:
                log.close()


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--hadoop-bin", type=Path, required=True)
    parser.add_argument("--hive", type=Path)
    parser.add_argument("--hadoop-only", action="store_true", help="verify the temporary HDFS cluster without Hive")
    arguments = parser.parse_args()
    if not arguments.hadoop_only and arguments.hive is None:
        parser.error("--hive is required unless --hadoop-only is set")
    verify(arguments.hadoop_bin, arguments.hive, arguments.hadoop_only)


if __name__ == "__main__":
    main()
