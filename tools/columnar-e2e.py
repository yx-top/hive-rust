#!/usr/bin/env python3
"""Cross-check native Hive ORC and Parquet files with the PyArrow client."""
import argparse
from importlib.resources import files
import json
import os
from pathlib import Path
import subprocess
import tempfile

if os.name == "nt" and "TZDIR" not in os.environ:
    # The ORC client loads its IANA database even for schemas without timestamps.
    os.environ["TZDIR"] = str(files("tzdata").joinpath("zoneinfo"))

import pyarrow as pa
import pyarrow.orc as orc
import pyarrow.parquet as parquet


SCHEMA = pa.schema([
    pa.field("id", pa.int32()),
    pa.field("label", pa.string()),
    pa.field("quantity", pa.int32()),
    pa.field("huge", pa.int64()),
    pa.field("ratio", pa.float64()),
    pa.field("active", pa.bool_()),
])
ROWS = [
    {"id": 1, "label": "中文🙂", "quantity": 42, "huge": 9007199254740993, "ratio": 0.125, "active": True},
    {"id": 2, "label": "", "quantity": -17, "huge": -9007199254740993, "ratio": -2.5, "active": False},
    {"id": 3, "label": None, "quantity": None, "huge": None, "ratio": None, "active": None},
    {"id": 4, "label": "café's", "quantity": 0, "huge": 9223372036854775806, "ratio": 1.5, "active": True},
]
SQL_COLUMNS = "id INT, label STRING, quantity INT, huge BIGINT, ratio DOUBLE, active BOOLEAN"
PROJECTION = ", ".join(SCHEMA.names)


def sql_literal(value):
    if value is None:
        return "NULL"
    if isinstance(value, bool):
        return str(value).lower()
    if isinstance(value, str):
        return "'" + value.replace("'", "''") + "'"
    return str(value)


def cell(value):
    if value is None:
        return "NULL"
    if isinstance(value, bool):
        return str(value).lower()
    return str(value)


def expected_output(rows):
    return "".join(
        "\t".join(cell(row[name]) for name in SCHEMA.names) + "\n"
        for row in rows
    )


def read_arrow(path, suffix):
    # Explicit ownership also closes the file if the native reader raises.
    with path.open("rb") as source:
        return orc.read_table(source) if suffix == "orc" else parquet.read_table(source)


def verify(hive):
    hive = hive.resolve()
    if not hive.is_file():
        raise RuntimeError(f"missing Hive executable {hive}")
    with tempfile.TemporaryDirectory(prefix="hive-columnar-e2e-") as directory:
        root = Path(directory)
        catalog = root / "catalog" / "metastore.json"
        warehouse = root / "warehouse"

        def execute(sql):
            result = subprocess.run(
                [str(hive), "--metastore", str(catalog), "--warehouse", str(warehouse), "-e", sql],
                capture_output=True,
                text=True,
                encoding="utf-8",
                timeout=60,
            )
            assert result.returncode == 0, (
                f"Hive failed ({result.returncode})\nSQL {sql}\n"
                f"stdout {result.stdout}\nstderr {result.stderr}"
            )
            return result.stdout

        def managed_file(name, suffix):
            metadata = json.loads(catalog.read_text(encoding="utf-8"))
            location = Path(metadata["databases"]["default"]["tables"][name]["location"])
            path = location / f"data.{suffix}"
            assert path.is_file(), f"missing managed columnar file {path}"
            return path

        def assert_arrow(path, suffix, expected):
            table = read_arrow(path, suffix)
            assert table.column_names == SCHEMA.names, table.schema
            for field in SCHEMA:
                actual = table.schema.field(field.name).type
                if pa.types.is_string(field.type):
                    assert pa.types.is_string(actual) or pa.types.is_large_string(actual), table.schema
                else:
                    assert actual == field.type, table.schema
            actual_rows = sorted(table.to_pylist(), key=lambda row: row["id"])
            assert actual_rows == expected, f"{suffix} rows differ\nactual {actual_rows}\nexpected {expected}"

        for suffix in ["orc", "parquet"]:
            storage = suffix.upper()
            source = root / "external" / suffix
            source.mkdir(parents=True)
            source_file = source / f"part-00000.{suffix}"
            arrow_rows = pa.Table.from_pylist(ROWS, schema=SCHEMA)
            if suffix == "orc":
                orc.write_table(arrow_rows, source_file, compression="uncompressed")
            else:
                parquet.write_table(arrow_rows, source_file, compression="NONE")
            # Check the independently generated fixture before asking Rust to read it.
            assert_arrow(source_file, suffix, ROWS)
            external = f"external_{suffix}"
            location = source.as_posix().replace("'", "''")
            execute(
                f"CREATE EXTERNAL TABLE {external} ({SQL_COLUMNS}) "
                f"STORED AS {storage} LOCATION '{location}';"
            )
            actual = execute(f"SELECT {PROJECTION} FROM {external} ORDER BY id;")
            assert actual == expected_output(ROWS), f"PyArrow -> Hive {suffix}\n{actual!r}"

            managed = f"managed_{suffix}"
            execute(f"CREATE TABLE {managed} ({SQL_COLUMNS}) STORED AS {storage};")
            assert_arrow(managed_file(managed, suffix), suffix, [])
            assert execute(f"SELECT COUNT(*) FROM {managed};") == "0\n"
            for start in [0, 2]:
                batch = ROWS[start:start + 2]
                values = ", ".join(
                    "(" + ", ".join(sql_literal(row[name]) for name in SCHEMA.names) + ")"
                    for row in batch
                )
                execute(f"INSERT INTO {managed} VALUES {values};")
                assert_arrow(managed_file(managed, suffix), suffix, ROWS[:start + 2])
            actual = execute(f"SELECT {PROJECTION} FROM {managed} ORDER BY id;")
            assert actual == expected_output(ROWS), f"Hive round trip {suffix}\n{actual!r}"

            execute(
                f"INSERT OVERWRITE TABLE {managed} SELECT {PROJECTION} "
                f"FROM {managed} WHERE id >= 3;"
            )
            assert_arrow(managed_file(managed, suffix), suffix, ROWS[2:])
            actual = execute(f"SELECT {PROJECTION} FROM {managed} ORDER BY id;")
            assert actual == expected_output(ROWS[2:]), f"Hive overwrite {suffix}\n{actual!r}"

            execute(
                f"INSERT OVERWRITE TABLE {managed} SELECT {PROJECTION} "
                f"FROM {managed} WHERE id < 0;"
            )
            assert_arrow(managed_file(managed, suffix), suffix, [])
            assert execute(f"SELECT COUNT(*) FROM {managed};") == "0\n"
            execute(f"DROP TABLE {external};")
            assert_arrow(source_file, suffix, ROWS)
            print(f"PASS {storage} PyArrow -> Hive and Hive -> PyArrow, two inserts, self-overwrite, empty files, NULL and primitive types")


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--hive", type=Path, required=True)
    arguments = parser.parse_args()
    verify(arguments.hive)


if __name__ == "__main__":
    main()
