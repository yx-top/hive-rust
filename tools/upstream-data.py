"""Read pinned Apache Hive repository fixtures without transforming input files."""
import argparse
from collections import Counter
import hashlib
from importlib.resources import files
import json
import os
from pathlib import Path
import subprocess
import tempfile
import urllib.error
import urllib.request

if os.name == "nt" and "TZDIR" not in os.environ:
    os.environ["TZDIR"] = str(files("tzdata").joinpath("zoneinfo"))

import pyarrow.orc as orc
import pyarrow.parquet as parquet


ROOT = Path(__file__).resolve().parents[1]
COMMIT = json.loads((ROOT / "compat/4.2.1/manifest.json").read_text(encoding="utf-8"))["commit"]
HASHES = {
    "kv1.txt": "96e5b36ea409132ce366fc459df1644480c57c8979845ea773f39db172499fc4",
    "part.orc": "77714171c3b6605855aa56f8f382f24e4e536332cf50a1598ed138f35b1fb1e4",
    "part.parquet": "1dc71fa4a7d1fda262e36014d85baf03928c0cb341601af9a5d3aed52ac7206f",
}
PART = ("p_partkey INT, p_name STRING, p_mfgr STRING, p_brand STRING, p_type STRING, "
        "p_size INT, p_container STRING, p_retailprice DOUBLE, p_comment STRING")


def fixture(name):
    path = ROOT / "target/fixtures" / name
    if path.exists():
        content = path.read_bytes()
    else:
        url = f"https://raw.githubusercontent.com/apache/hive/{COMMIT}/data/files/{name}"
        try:
            with urllib.request.urlopen(url, timeout=30) as response:
                content = response.read()
        except urllib.error.URLError:
            content = subprocess.check_output(["curl", "--fail", "--silent", "--show-error",
                                               "--max-time", "30", url])
    if hashlib.sha256(content).hexdigest() != HASHES[name]:
        raise ValueError(f"SHA-256 mismatch for {name}")
    if not path.exists():
        path.parent.mkdir(parents=True, exist_ok=True)
        path.write_bytes(content)
    return path


def part_row(row):
    key, name, mfgr, brand, kind, size, container, price, comment = row
    return int(key), name, mfgr, brand, kind, int(size), container, float(price), comment


def verify(hive, directory):
    def query(sql):
        result = subprocess.run([hive, "-e", sql], cwd=directory, timeout=60,
                                capture_output=True, encoding="utf-8")
        if result.returncode:
            raise RuntimeError(result.stderr)
        return [line.split("\t") for line in result.stdout.splitlines()]

    def attach(name, schema, storage, path):
        location = path.as_posix().replace("'", "''")
        query(f"CREATE EXTERNAL TABLE {name} ({schema}) STORED AS {storage} LOCATION '{location}'")

    kv = fixture("kv1.txt")
    attach("kv", "k INT, v STRING", "TEXTFILE", kv)
    expected = Counter(tuple(line.split("\x01")) for line in kv.read_text().splitlines())
    if sum(expected.values()) != 500 or Counter(map(tuple, query("SELECT * FROM kv"))) != expected:
        raise AssertionError("TEXTFILE contents differ")
    print("PASS kv1.txt, all 500 rows including duplicates")
    keys = {}
    for fmt, reader in [("orc", orc), ("parquet", parquet)]:
        path = fixture(f"part.{fmt}")
        attach(f"part_{fmt}", PART, fmt, path)
        with path.open("rb") as file:
            data = reader.read_table(file)
        keys[fmt] = Counter(data.column("p_partkey").to_pylist())
        reference = Counter(part_row(row.values()) for row in data.to_pylist())
        rows = Counter(map(part_row, query(f"SELECT * FROM part_{fmt}")))
        if sum(reference.values()) != 26 or rows != reference:
            raise AssertionError(f"part.{fmt} differs from independent PyArrow read")
        print(f"PASS part.{fmt}, all 26 rows and 9 columns")
    # The key 121152 occurs twice on each side, so the join produces four matches for it.
    expected = {key: n * keys["parquet"][key] for key, n in keys["orc"].items() if key in keys["parquet"]}
    joined = query("SELECT a.p_partkey, COUNT(*) FROM part_orc a JOIN part_parquet b "
                   "ON a.p_partkey=b.p_partkey GROUP BY a.p_partkey")
    if len(joined) != len(expected) or {int(k): int(n) for k, n in joined} != expected:
        raise AssertionError("cross-format join multiplicities differ")
    print(f"PASS ORC and Parquet join, {sum(expected.values())} rows across {len(joined)} keys")


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--hive", type=Path, required=True)
    args = parser.parse_args()
    with tempfile.TemporaryDirectory(prefix="hive-upstream-data-") as temp:
        verify(args.hive.resolve(strict=True), temp)
