"""Refresh pinned Apache Hive source evidence without installing or running Java."""
import base64
import concurrent.futures
import hashlib
import json
from pathlib import Path
import re
import urllib.request

COMMIT = "5399e73aade192795d867ae6be9c6423068024f6"
ROOT = Path(__file__).resolve().parent / "4.2.1"
API = "https://api.github.com/repos/apache/hive/"
EXACT = {
    "parser/src/java/org/apache/hadoop/hive/ql/parse/IdentifiersParser.g",
    "parser/src/java/org/apache/hadoop/hive/ql/parse/HiveParser.g",
    "serde/src/java/org/apache/hadoop/hive/serde2/lazy/LazySimpleSerDe.java",
    "serde/src/java/org/apache/hadoop/hive/serde2/lazy/LazySerDeParameters.java",
    "serde/src/test/org/apache/hadoop/hive/serde2/lazy/TestLazySimpleSerDe.java",
    "service-rpc/if/TCLIService.thrift",
    "standalone-metastore/metastore-common/src/main/thrift/hive_metastore.thrift",
    "standalone-metastore/metastore-server/src/test/java/org/apache/hadoop/hive/metastore/client/TestDatabases.java",
    "standalone-metastore/metastore-server/src/test/java/org/apache/hadoop/hive/metastore/client/TestTablesCreateDropAlterTruncate.java",
    "ql/src/test/queries/clientpositive/create_database.q",
    "ql/src/test/queries/clientpositive/create_table.q",
    "ql/src/test/queries/clientpositive/insert_values_non_partitioned.q",
    "ql/src/test/queries/clientpositive/insert_values_nonascii.q",
    "ql/src/test/queries/clientpositive/insert_values_partitioned.q",
    "ql/src/test/queries/clientpositive/udf_isnull_isnotnull.q",
    "ql/src/test/queries/clientpositive/input_limit.q",
    "ql/src/test/queries/clientpositive/delimiter.q",
}


def get(url):
    request = urllib.request.Request(url, headers={"User-Agent": "hive-rust-baseline"})
    with urllib.request.urlopen(request, timeout=45) as response:
        return response.read()


def inspect(item):
    data = base64.b64decode(json.loads(get(API + "git/blobs/" + item["sha"]))["content"])
    blob = hashlib.sha1(b"blob " + str(len(data)).encode() + b"\0" + data).hexdigest()
    if blob != item["sha"]:
        raise ValueError("Git blob mismatch for " + item["path"])
    text = data.decode("utf-8")
    methods = {
        match.group(1): line_number
        for line_number, line in enumerate(text.splitlines(), 1)
        if (match := re.search(r"public void (test\w+)\(", line))
    }
    return {
        "path": item["path"],
        "blob": blob,
        "sha256": hashlib.sha256(data).hexdigest(),
        "bytes": len(data),
        "url": "https://github.com/apache/hive/blob/" + COMMIT + "/" + item["path"],
        "methods": methods,
        "inspection": "source_fetched_and_hashed",
        "upstream_execution": "not_run",
    }


def main():
    ROOT.mkdir(parents=True, exist_ok=True)
    tree = json.loads(get(API + "git/trees/" + COMMIT + "?recursive=1"))
    if tree.get("truncated"):
        raise ValueError("incomplete source tree")
    files = {item["path"]: item for item in tree["tree"] if item["type"] == "blob"}
    missing = EXACT - files.keys()
    if missing:
        raise ValueError("missing paths: " + str(sorted(missing)))
    with concurrent.futures.ThreadPoolExecutor(max_workers=6) as executor:
        records = list(executor.map(inspect, [files[path] for path in sorted(EXACT)]))
    with (ROOT / "sources.jsonl").open("w", encoding="utf-8", newline="\n") as out:
        for record in records:
            out.write(json.dumps(record, ensure_ascii=False) + "\n")
    modules = sorted(path for path in files if path.endswith("pom.xml"))
    (ROOT / "modules.json").write_text(json.dumps({
        "commit": COMMIT, "source_files": len(files), "tree_truncated": False,
        "maven_projects": modules, "review_status": "inventory_only",
    }, indent=2) + "\n", encoding="utf-8")
    print(f"Pinned {len(records)} sources and inventoried {len(modules)} Maven projects")


if __name__ == "__main__":
    main()
