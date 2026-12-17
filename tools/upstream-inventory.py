"""Inventory the complete pinned Apache Hive source archive, without extraction/network.

python tools/upstream-inventory.py --archive target/upstream/hive.tar.gz
python tools/upstream-inventory.py --archive target/upstream/hive.tar.gz --check
Counts describe files/candidates, never executed tests or individual test cases.
"""
import argparse
from collections import Counter, defaultdict
import gzip
import hashlib
import json
from pathlib import Path, PurePosixPath
import posixpath
import re
import sys
import tarfile
import xml.etree.ElementTree as ET

ROOT = Path(__file__).resolve().parents[1]
REVISION = "5399e73aade192795d867ae6be9c6423068024f6"
ARCHIVE_SHA256 = "7cb48ffc2f6d664e2956e7cad147512b172050890f0b1f9c908cc8ed7bc4654b"
PREFIX = "hive-" + REVISION
DEFAULT_SUMMARY = ROOT / "compat/4.2.1/upstream/inventory.json"
DEFAULT_DETAILS = ROOT / "target/upstream/inventory.jsonl"
CONFIG_EXTENSIONS = {".xml", ".properties", ".conf", ".cfg", ".ini", ".yaml", ".yml", ".json", ".qv", ".template"}


def digest(stream):
    result = hashlib.sha256()
    for block in iter(lambda: stream.read(1024 * 1024), b""):
        result.update(block)
    return result.hexdigest()


def categories(path):
    p = PurePosixPath(path)
    parts, name = p.parts, p.name
    tags = []
    if p.suffix == ".java":
        tags.append("java_source")
        test_tree = any(part in {"test", "tests", "testsrc"} for part in parts[:-1])
        test_name = bool(re.fullmatch(r"(?:Test.*|.*Tests?|.*TestCase|.*IT)\.java", name))
        if test_tree:
            tags.append("java_test_tree_source")
        if test_name:
            tags.append("java_test_name_candidate")
        if test_tree or test_name:
            tags.append("java_test_source_candidate")
    if name.endswith(".q"):
        tags.append("query_q")
    if re.search(r"\.q\.out(?:[._-].*)?$", name):
        tags.append("query_expected_output")
    elif ".q." in name:
        tags.append("query_variant")
        if re.search(r"\.out(?:[._-].*)?$", name):
            tags.append("query_expected_output_variant")
    if name.endswith(".out") or ".out." in name or ".out_" in name:
        tags.append("output_file_candidate")
    if p.suffix.lower() in CONFIG_EXTENSIONS or any(part.lower() in {"conf", "config", "configs"} for part in parts[:-1]):
        tags.append("configuration_candidate")
    if name == "pom.xml":
        tags.append("maven_pom")
    return sorted(tags)


def relative_name(name):
    if "\\" in name or name.startswith("/") or any(part in {".", ".."} for part in name.split("/")):
        raise ValueError("non-canonical archive path: " + name)
    parts = PurePosixPath(name).parts
    if not parts or parts[0] != PREFIX:
        raise ValueError("archive root does not match pinned Hive revision")
    return "/".join(parts[1:])


def inventory(archive, expected_sha256=ARCHIVE_SHA256):
    archive = Path(archive)
    with archive.open("rb") as source:
        archive_hash = digest(source)
    if archive_hash != expected_sha256:
        raise ValueError("archive SHA256 differs from expected pinned archive")
    records, seen, declared, invalid_poms = [], set(), defaultdict(set), []
    # Reading gzip through EOF also verifies its CRC/trailer, beyond tar's end marker.
    with gzip.open(archive, "rb") as compressed:
        with tarfile.open(fileobj=compressed, mode="r|") as source:
            for member in source:
                path = relative_name(member.name)
                if path in seen:
                    raise ValueError("duplicate archive path: " + path)
                seen.add(path)
                if member.isfile():
                    kind = "file"
                elif member.isdir():
                    kind = "directory"
                elif member.issym():
                    kind = "symlink"
                elif member.islnk():
                    kind = "hardlink"
                else:
                    kind = "other"
                record = {"path": path or ".", "type": kind, "mode": member.mode,
                          "size": member.size, "sha256": None, "categories": categories(path) if kind == "file" else []}
                if kind == "file":
                    data = source.extractfile(member)
                    if data is None:
                        raise ValueError("unreadable archive member: " + path)
                    with data:
                        if PurePosixPath(path).name == "pom.xml":
                            content = data.read()
                            record["sha256"] = hashlib.sha256(content).hexdigest()
                            try:
                                pom = ET.fromstring(content)
                            except ET.ParseError:
                                invalid_poms.append(path)
                            else:
                                for module in pom.findall(".//{*}modules/{*}module"):
                                    if module.text and module.text.strip():
                                        resolved = posixpath.normpath(posixpath.join(posixpath.dirname(path), module.text.strip()))
                                        declared[resolved].add(path)
                        else:
                            record["sha256"] = digest(data)
                elif kind in {"symlink", "hardlink"}:
                    record["link_target"] = member.linkname
                records.append(record)
        # A truncated or corrupt gzip trailer must not produce a valid inventory.
        while compressed.read(1024 * 1024):
            pass
    records.sort(key=lambda item: item["path"])
    by_path = {item["path"]: item for item in records}
    totals, by_top, by_pom = Counter(), defaultdict(Counter), defaultdict(Counter)
    pom_dirs = {posixpath.dirname(item["path"]): item["path"] for item in records if "maven_pom" in item["categories"]}
    for item in records:
        totals["entries"] += 1
        totals[{"directory": "directories"}.get(item["type"], item["type"] + "s")] += 1
        if item["type"] != "file":
            continue
        path = item["path"]
        totals["file_bytes"] += item["size"]
        group = path.split("/")[0] if "/" in path else "(root)"
        directory = posixpath.dirname(path)
        while directory not in pom_dirs and directory:
            directory = posixpath.dirname(directory)
        owner = pom_dirs.get(directory, "(no ancestor pom)")
        for counts in (by_top[group], by_pom[owner]):
            counts["files"] += 1
            counts["file_bytes"] += item["size"]
            counts.update(item["categories"])
        totals.update(item["categories"])
    detail_bytes = b"".join((json.dumps(record, ensure_ascii=False, sort_keys=True, separators=(",", ":")) + "\n").encode("utf-8") for record in records)
    summary = {
        "schema_version": 1,
        "source": {"repository": "apache/hive", "release_baseline": "4.2.1", "revision": REVISION,
                   "archive_sha256": archive_hash, "archive_bytes": archive.stat().st_size, "archive_root": PREFIX},
        "scope": "Every archive entry; all regular-file bytes hashed. No tests are executed.",
        "counting_note": "Counts are files or source candidates, not test cases. Categories overlap; helpers, fixtures, disabled variants and profile-specific modules may be included.",
        "classification": {
            "java_test_source_candidate": "Java in any test/tests/testsrc ancestor OR basename Test*.java, *Test.java, *Tests.java, *TestCase.java, *IT.java; a superset, not runnable-test discovery",
            "query_q": "Every basename ending .q, in every module/directory",
            "query_expected_output": "Basenames matching .q.out with optional dot/underscore/hyphen suffix",
            "query_variant": "Other basenames containing .q. (includes auxiliary/disabled variants)",
            "query_expected_output_variant": "Other .q. variants ending .out with optional suffix, including .q.disabled.out",
            "configuration_candidate": "Known XML/properties/conf/cfg/ini/YAML/JSON/qv/template extensions OR any conf/config/configs ancestor",
            "maven_pom": "Every pom.xml, including fixture poms; not automatically an active Maven module",
            "module_grouping": "Top-level directory and nearest ancestor pom.xml; profile module declarations are recorded without evaluating Maven profiles",
        },
        "totals": dict(sorted(totals.items())),
        "top_level_groups": {key: dict(sorted(value.items())) for key, value in sorted(by_top.items())},
        "nearest_pom_groups": {key: dict(sorted(value.items())) for key, value in sorted(by_pom.items())},
        "declared_module_paths": [{"path": path, "declared_by": sorted(parents), "pom_present": posixpath.join(path, "pom.xml") in by_path}
                                  for path, parents in sorted(declared.items())],
        "unparseable_poms": sorted(invalid_poms),
        "details": {"path": "target/upstream/inventory.jsonl", "records": len(records),
                    "sha256": hashlib.sha256(detail_bytes).hexdigest(), "ordering": "archive-relative POSIX path"},
        "rerun": "python tools/upstream-inventory.py --archive target/upstream/hive.tar.gz",
        "verify": "python tools/upstream-inventory.py --archive target/upstream/hive.tar.gz --check",
    }
    return summary, detail_bytes


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--archive", type=Path, default=ROOT / "target/upstream/hive.tar.gz")
    parser.add_argument("--summary", type=Path, default=DEFAULT_SUMMARY)
    parser.add_argument("--details", type=Path, default=DEFAULT_DETAILS)
    parser.add_argument("--check", action="store_true", help="Recompute and compare both outputs without modifying them")
    args = parser.parse_args()
    summary, details = inventory(args.archive)
    summary_bytes = (json.dumps(summary, ensure_ascii=False, indent=2, sort_keys=True) + "\n").encode("utf-8")
    for path, content in [(args.summary, summary_bytes), (args.details, details)]:
        if args.check:
            if not path.is_file() or path.read_bytes() != content:
                raise ValueError("inventory missing or differs: " + str(path))
        else:
            path.parent.mkdir(parents=True, exist_ok=True)
            path.write_bytes(content)
    print(json.dumps({"status": "verified" if args.check else "written", "archive_sha256": summary["source"]["archive_sha256"], "totals": summary["totals"]}, sort_keys=True))


if __name__ == "__main__":
    try:
        main()
    except (OSError, ValueError, tarfile.TarError, EOFError) as error:
        print("Error: " + str(error), file=sys.stderr)
        raise SystemExit(1)
