"""Independent Arrow C++ reader validation of native ORC and Parquet output.

Requires pyarrow. Does not compile Rust or use the engine's own file reader.
"""
import argparse
import datetime
import decimal
import json
import pathlib
import shutil
import subprocess
import tempfile

import pyarrow as pa
import pyarrow.compute as pc
import pyarrow.orc as orc
import pyarrow.parquet as parquet


def validate(hive, root):
    snapshot = root / "hive-snapshot.exe"
    shutil.copy2(hive, snapshot)
    sql = []
    for fmt in ("ORC", "PARQUET"):
        name = fmt.lower()
        sql.append(f"CREATE TABLE {name} (id INT, d DECIMAL(38,4), day DATE, stamp TIMESTAMP, a ARRAY<STRUCT<x:INT>>, m MAP<STRING,ARRAY<INT>>, n STRUCT<x:INT>) STORED AS {fmt};")
        sql.append(f"""INSERT INTO {name} SELECT 1,
            CAST('-9007199254740993.1250' AS DECIMAL(38,4)), DATE '2024-02-29',
            TIMESTAMP '1960-01-02 03:04:05.123456789',
            CAST('[null,{{"x":null}},{{"x":4}}]' AS ARRAY<STRUCT<x:INT>>),
            CAST('{{"a":[],"b":null,"c":[null,3]}}' AS MAP<STRING,ARRAY<INT>>),
            CAST(NULL AS STRUCT<x:INT>);""")
        sql.append(f"""INSERT INTO {name} SELECT 2,
            CAST('9999999999999999999999999999999999.9999' AS DECIMAL(38,4)),
            DATE '0001-01-01', TIMESTAMP '2024-02-29 23:59:59.123456789',
            CAST('[]' AS ARRAY<STRUCT<x:INT>>),
            CAST('{{}}' AS MAP<STRING,ARRAY<INT>>),NAMED_STRUCT('x',CAST(NULL AS INT));""")
        sql.append(f"INSERT INTO {name} VALUES (3,NULL,NULL,NULL,NULL,NULL,NULL);")
    script = root / "fixture.sql"
    script.write_text("\n".join(sql), encoding="utf-8")
    result = subprocess.run([str(snapshot), "--warehouse", str(root / "warehouse"),
                             "--metastore", str(root / "catalog.json"), "--user", "type-interop",
                             "-f", str(script)], capture_output=True, text=True, timeout=120)
    if result.returncode:
        raise RuntimeError(result.stderr + result.stdout)
    reports = []
    for fmt, reader in (("orc", orc.read_table), ("parquet", parquet.read_table)):
        files = sorted((root / "warehouse").rglob(f"*.{fmt}"))
        assert files, f"missing {fmt} files: {list((root / 'warehouse').rglob('*'))}"
        table = pa.concat_tables([reader(path) for path in files])
        table = table.take(pc.sort_indices(table, sort_keys=[("id", "ascending")]))
        assert pa.types.is_decimal(table.schema.field("d").type), table.schema
        assert table.schema.field("d").type.precision == 38
        assert table.schema.field("d").type.scale == 4
        assert pa.types.is_list(table.schema.field("a").type)
        assert pa.types.is_struct(table.schema.field("a").type.value_type)
        assert pa.types.is_map(table.schema.field("m").type)
        assert pa.types.is_struct(table.schema.field("n").type)
        assert table["d"].to_pylist() == [decimal.Decimal("-9007199254740993.1250"),
            decimal.Decimal("9999999999999999999999999999999999.9999"), None]
        assert table["day"].to_pylist() == [datetime.date(2024,2,29), datetime.date(1,1,1), None]
        expected_ns = []
        for stamp, fraction in [(datetime.datetime(1960,1,2,3,4,5),123456789),
                                (datetime.datetime(2024,2,29,23,59,59),123456789)]:
            seconds = (stamp - datetime.datetime(1970,1,1)).days * 86400 + (stamp - datetime.datetime(1970,1,1)).seconds
            expected_ns.append(seconds * 1000000000 + fraction)
        assert table["stamp"].cast(pa.timestamp("ns")).cast(pa.int64()).to_pylist() == expected_ns + [None]
        assert table["a"].to_pylist() == [[None,{"x":None},{"x":4}],[],None]
        assert table["m"].to_pylist() == [[("a",[]),("b",None),("c",[None,3])],[],None]
        assert table["n"].to_pylist() == [None,{"x":None},None]
        reports.append({"format":fmt,"files":len(files),"rows":table.num_rows,
                        "schema":str(table.schema),"status":"passed"})
    return {"status":"passed","pyarrow":pa.__version__,"formats":reports}


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--hive", type=pathlib.Path, required=True)
    parser.add_argument("--work-dir", type=pathlib.Path, required=True)
    args = parser.parse_args()
    args.work_dir.mkdir(parents=True, exist_ok=True)
    with tempfile.TemporaryDirectory(prefix="expanded-types-", dir=args.work_dir) as folder:
        report = validate(args.hive.resolve(), pathlib.Path(folder))
    output = args.work_dir / "report.json"
    output.write_text(json.dumps(report, indent=2) + "\n", encoding="utf-8")
    print(json.dumps(report, indent=2))


if __name__ == "__main__":
    main()
