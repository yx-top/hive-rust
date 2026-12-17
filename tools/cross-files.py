"""Exchange files between local Apache Hive and Rust HS2 containers.

Run from the Docker harness root with orig/ and native/ mounted at /work in
their respective containers and datasets/ mounted read-only at its host path.
"""
import argparse
import hashlib
import json
from pathlib import Path
import shutil
import tempfile
from pyhive import hive


def verify(root, apache, rust):
    schema = "(id INT, name STRING, v BIGINT, flag BOOLEAN)"
    rows = [(1, "上海", 9007199254740993, True), (2, None, -7, False), (3, "", None, None)]
    report = []
    with tempfile.TemporaryDirectory(dir=root / "datasets", prefix="cross-") as tmp:
        exchange = Path(tmp)
        for fmt in ("TEXTFILE", "ORC", "PARQUET"):
            for producer, consumer, label in [(apache, rust, "hive"), (rust, apache, "rust")]:
                src = f"cross_{label}_{fmt.lower()}_{exchange.name.split('-')[-1]}"
                dst = src + "_copy"
                staged = exchange / src
                staged.mkdir()
                item = {"format": fmt, "producer": label, "status": "failed"}
                report.append(item)
                created = []
                try:
                    if producer is apache:
                        producer.execute(f"CREATE EXTERNAL TABLE {src} {schema} STORED AS {fmt} "
                                         f"LOCATION '/work/{src}' TBLPROPERTIES ('transactional'='false')")
                        data = root / "orig" / src
                    else:
                        producer.execute(f"CREATE TABLE {src} {schema} STORED AS {fmt}")
                        tables = json.loads((root / "native/metastore.json").read_text())["databases"]["default"]["tables"]
                        subdir = Path(tables[src]["location"]).relative_to("/work")
                        data = root / "native" / subdir
                    created.append((producer, src))
                    producer.execute(f"INSERT INTO {src} VALUES "
                                     "(1,'上海',9007199254740993,true),(2,NULL,-7,false),(3,'',NULL,NULL)")
                    hashes = []
                    for file in data.iterdir():
                        if file.is_file() and not file.name.startswith(("_", ".")):
                            copied = Path(shutil.copyfile(file, staged / file.name))
                            digest = hashlib.sha256(copied.read_bytes()).hexdigest()
                            if digest != hashlib.sha256(file.read_bytes()).hexdigest():
                                raise ValueError("file changed during copy")
                            hashes.append(digest)
                    if not hashes:
                        raise ValueError("producer published no data")
                    item["sha256"] = hashes
                    consumer.execute(f"CREATE EXTERNAL TABLE {dst} {schema} STORED AS {fmt} "
                                     f"LOCATION '{staged.as_posix()}' TBLPROPERTIES ('transactional'='false')")
                    created.append((consumer, dst))
                    consumer.execute(f"SELECT * FROM {dst} ORDER BY id")
                    actual = consumer.fetchall()
                    if actual != rows:
                        raise ValueError(f"rows differ: {actual!r}")
                    item.update(status="passed", row_count=len(actual))
                except Exception as exc:
                    item["error"] = str(exc)[:500]
                finally:
                    for cursor, table in reversed(created):
                        cursor.execute(f"DROP TABLE {table}")
                    print(fmt, label, item["status"], item.get("error", "")[:110], flush=True)
    return report


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--output", type=Path, required=True)
    args = parser.parse_args()
    with args.output.open("x", encoding="utf-8") as output, \
            hive.connect(host="127.0.0.1", port=10000, auth="NOSASL") as ref, \
            hive.connect(host="127.0.0.1", port=10001, auth="NOSASL") as native, \
            ref.cursor() as first, native.cursor() as second:
        records = verify(Path.cwd(), first, second)
        json.dump(records, output, indent=2)
        output.write("\n")
    if not all(result["status"] == "passed" for result in records):
        raise SystemExit(1)
