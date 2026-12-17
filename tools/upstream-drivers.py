"""Offline, evidence-based Hive 4.2.1 QTest driver routing; no Maven/network execution."""
import argparse
from collections import defaultdict
import hashlib
import importlib.util
import json
from pathlib import Path, PurePosixPath
import re
import sys
import tarfile
import xml.etree.ElementTree as ET

ROOT = Path(__file__).resolve().parents[1]
SPEC = importlib.util.spec_from_file_location("driver_inventory", ROOT / "tools/upstream-inventory.py")
upstream = importlib.util.module_from_spec(SPEC)
SPEC.loader.exec_module(upstream)
OUTPUT = ROOT / "compat/4.2.1/upstream/drivers.json"
CONFIG_PATH = "itests/util/src/main/java/org/apache/hadoop/hive/cli/control/CliConfigs.java"
PROPERTIES_PATH = "itests/src/test/resources/testconfiguration.properties"
ABSTRACT_PATH = "itests/util/src/main/java/org/apache/hadoop/hive/cli/control/AbstractCliConfig.java"
SPLIT_PATH = "itests/util/src/main/java/org/apache/hadoop/hive/cli/control/SplitSupport.java"


def strip_comments(text):
    tokens = r'"(?:\\.|[^"\\])*"|\'(?:\\.|[^\'\\])*\'|//[^\n]*|/\*[\s\S]*?\*/'
    return re.sub(tokens, lambda m: re.sub(r"[^\n]", " ", m[0]) if m[0].startswith(("//", "/*")) else m[0], text)


def block(text, opening):
    """Return a balanced Java block; braces inside strings/comments do not count."""
    clean = strip_comments(text)
    masked = re.sub(r'"(?:\\.|[^"\\])*"|\'(?:\\.|[^\'\\])*\'', lambda m: " " * len(m[0]), clean)
    depth = 0
    for index in range(opening, len(masked)):
        if masked[index] == "{":
            depth += 1
        elif masked[index] == "}":
            depth -= 1
            if depth == 0:
                return clean[opening + 1:index], index
    raise ValueError("unbalanced Java block")


def unescape_property(value):
    return re.sub(r"\\u([0-9a-fA-F]{4})|\\(.)", lambda m: chr(int(m[1], 16)) if m[1] else {"t": "\t", "n": "\n", "r": "\r", "f": "\f"}.get(m[2], m[2]), value)


def properties(content):
    """Java Properties.load continuation/separators/escapes; last duplicate wins."""
    result, pending = {}, ""
    for physical in content.decode("latin-1").splitlines():
        line = pending + (physical.lstrip(" \t\f") if pending else physical)
        slash_count = len(line) - len(line.rstrip("\\"))
        if slash_count % 2:
            pending = line[:-1]
            continue
        pending = ""
        line = line.lstrip(" \t\f")
        if not line or line.startswith(("#", "!")):
            continue
        escaped, end = False, len(line)
        for i, char in enumerate(line):
            if not escaped and char in "=: \t\f":
                end = i
                break
            escaped = not escaped if char == "\\" else False
        rest = line[end:].lstrip(" \t\f")
        if rest.startswith(("=", ":")):
            rest = rest[1:].lstrip(" \t\f")
        result[unescape_property(line[:end])] = unescape_property(rest)
    if pending:
        raise ValueError("unterminated properties continuation")
    return result


def property_files(values, keys):
    names = set()
    for key in keys:
        names.update(part.strip() for part in re.split("[, ]", values.get(key, "")) if part.strip())
    return names


def parse_configs(text, props):
    clean = strip_comments(text)
    configs = {}
    for match in re.finditer(r"public\s+static\s+class\s+(\w+)\s+extends\s+AbstractCliConfig\s*\{", clean):
        name = match[1]
        body, _ = block(clean, match.end() - 1)
        constructor = re.search(r"public\s+" + re.escape(name) + r"\s*\(\s*\)\s*\{", body)
        if not constructor:
            configs[name] = {"status": "unresolved", "reason": "constructor not recognized"}
            continue
        ctor, _ = block(body, constructor.end() - 1)
        query = re.findall(r'setQueryDir\("([^"\\]+)"\)', ctor)
        results = re.findall(r'setResultsDir\("([^"\\]+)"\)', ctor)
        include_keys = re.findall(r'includesFrom\(testConfigProps,\s*"([^"\\]+)"\)', ctor)
        exclude_keys = re.findall(r'excludesFrom\(testConfigProps,\s*"([^"\\]+)"\)', ctor)
        include_names = property_files(props, include_keys)
        exclude_names = property_files(props, exclude_keys)
        literal_includes = re.findall(r'includeQuery\("([^"\\]+)"\)', ctor)
        literal_excludes = re.findall(r'excludeQuery\("([^"\\]+)"\)', ctor)
        include_names.update(literal_includes)
        exclude_names.update(literal_excludes)
        unresolved = []
        # The pinned TPCDS constructor uses this finite, unconditional loop.
        loop = re.compile(r'for\s*\(int\s+(\w+)\s*=\s*(\d+);\s*\1\s*<\s*(\d+);\s*\1\+\+\)\s*\{\s*includeQuery\("([^"\\]*)"\s*\+\s*\1\s*\+\s*"([^"\\]*)"\);\s*\}')
        expanded = []
        for match_loop in loop.finditer(ctor):
            start, end = int(match_loop[2]), int(match_loop[3])
            if not 0 <= start <= end <= 10000:
                unresolved.append("unsupported include loop bounds")
            else:
                expanded.extend(match_loop[4] + str(i) + match_loop[5] for i in range(start, end))
        include_names.update(expanded)
        remaining = loop.sub("", ctor)
        if re.search(r"\b(?:if|switch|for|while)\s*\(", remaining):
            unresolved.append("conditional/dynamic constructor needs manual interpretation")
        for call, recognized in [("includesFrom", len(include_keys)), ("excludesFrom", len(exclude_keys)),
                                 ("includeQuery", len(literal_includes)), ("excludeQuery", len(literal_excludes))]:
            if len(re.findall(r"\b" + call + r"\s*\(", remaining)) != recognized:
                unresolved.append("unparsed " + call + " call")
        if len(query) != 1 or len(results) != 1:
            unresolved.append("query/results directories not uniquely literal")
        fields = {"query_directory": query[0] if len(query) == 1 else None,
                  "results_directory": results[0] if len(results) == 1 else None,
                  "include_property_keys": include_keys, "exclude_property_keys": exclude_keys,
                  "include_names": sorted(include_names), "exclude_names": sorted(exclude_names),
                  # Missing/empty includesFrom keys leave the Java set null => no inclusion filter.
                  "include_filter_active": bool(include_names),
                  "missing_property_keys": sorted(set(include_keys + exclude_keys) - props.keys()),
                  "expanded_literal_includes": sorted(set(literal_includes + expanded)),
                  "status": "resolved" if not unresolved else "unresolved",
                  "unresolved_reasons": unresolved,
                  "evidence": {"path": CONFIG_PATH, "line": clean[:match.start()].count("\n") + 1}}
        for setter, field in [("setHiveConfDir", "hive_conf_directory"), ("setInitScript", "init_script"),
                              ("setCleanupScript", "cleanup_script"), ("setMetastoreType", "metastore_type")]:
            values = re.findall(setter + r'\("([^"\\]*)"\)', ctor)
            fields[field] = values[0] if len(values) == 1 else None
        cluster = re.findall(r"setClusterType\(MiniClusterType\.(\w+)\)", ctor)
        fields["cluster_type"] = cluster[0] if len(cluster) == 1 else None
        adapter = re.search(r"super\((\w+)\.class\)", ctor)
        fields["adapter"] = adapter[1] if adapter else None
        # ErasureCoding delegates conf selection to an overloaded helper. Do not
        # label a guessed literal as statically resolved configuration.
        fields["dynamic_hive_conf"] = bool(re.search(r"setHiveConfDir\((?!\s*\")", ctor))
        configs[name] = fields
    return configs


def default_files(config, queries):
    if config["status"] != "resolved":
        return []
    prefix = config["query_directory"] + "/"
    include, exclude = set(config["include_names"]), set(config["exclude_names"])
    return sorted(path for path in queries if path.startswith(prefix) and "/" not in path[len(prefix):]
                  and (not config["include_filter_active"] or PurePosixPath(path).name in include)
                  and PurePosixPath(path).name not in exclude)


def source_files(archive, summary_path, details_path):
    summary = json.loads(Path(summary_path).read_text(encoding="utf-8"))
    details = Path(details_path).read_bytes()
    if summary["source"]["revision"] != upstream.REVISION or summary["source"]["archive_sha256"] != upstream.ARCHIVE_SHA256:
        raise ValueError("inventory source identity differs from pinned archive")
    if hashlib.sha256(details).hexdigest() != summary["details"]["sha256"]:
        raise ValueError("inventory JSONL checksum mismatch; rerun upstream-inventory.py")
    records = [json.loads(line) for line in details.splitlines()]
    if len(records) != summary["details"]["records"]:
        raise ValueError("inventory record count mismatch")
    by_path = {record["path"]: record for record in records}
    with Path(archive).open("rb") as stream:
        if upstream.digest(stream) != upstream.ARCHIVE_SHA256:
            raise ValueError("archive SHA256 mismatch")
    sources = {}
    with tarfile.open(archive, "r:gz") as source:
        for member in source:
            if not member.isfile():
                continue
            path = upstream.relative_name(member.name)
            wanted = path.endswith((".java", "/pom.xml", "testconfiguration.properties")) or path in {"pom.xml", "Jenkinsfile", "itests/bin/generate-cli-splits.sh"}
            if not wanted:
                continue
            content = source.extractfile(member).read()
            if path not in by_path or hashlib.sha256(content).hexdigest() != by_path[path]["sha256"]:
                raise ValueError("source content differs from inventory: " + path)
            if not path.endswith(".java") or b"CliConfigs." in content or path in {CONFIG_PATH, ABSTRACT_PATH, SPLIT_PATH} or path.endswith("/QTestSystemProperties.java"):
                sources[path] = content
    return records, sources


def line_evidence(path, text, needle):
    for number, line in enumerate(text.splitlines(), 1):
        if needle in line:
            return {"path": path, "line": number, "text": line.strip()}
    raise ValueError("expected upstream evidence absent: " + path + " / " + needle)


def build_mapping(records, sources):
    text = {path: value.decode("utf-8") for path, value in sources.items()}
    props = properties(sources[PROPERTIES_PATH])
    configs = parse_configs(text[CONFIG_PATH], props)
    queries = sorted(record["path"] for record in records if "query_q" in record["categories"])
    all_paths = {record["path"] for record in records if record["type"] == "file"}
    root_pom, itests_pom = ET.fromstring(sources["pom.xml"]), ET.fromstring(sources["itests/pom.xml"])
    profile = next((node for node in root_pom.findall("./{*}profiles/{*}profile") if node.findtext("{*}id") == "itests"), None)
    gate_verified = profile is not None and "itests" in [node.text for node in profile.findall("./{*}modules/{*}module")]
    modules = {"itests/" + node.text.strip() for node in itests_pom.findall("./{*}modules/{*}module")}
    drivers, assignments, unknown_refs = [], defaultdict(list), []
    for path, source in sorted(text.items()):
        if "/src/test/" not in path or not path.endswith(".java"):
            continue
        clean = strip_comments(source)
        refs = re.findall(r"new\s+CliConfigs\.(\w+)\s*\(", clean)
        if not refs:
            continue
        clazz = re.search(r"public\s+class\s+(\w+)", clean)
        package = re.search(r"^\s*package\s+([\w.]+)\s*;", clean, re.M)
        module = path.split("/src/test/", 1)[0]
        if len(refs) != 1 or not clazz or not package or refs[0] not in configs:
            unknown_refs.append({"path": path, "reason": "non-unique/unknown config or Java class"})
            continue
        config = configs[refs[0]]
        ident = module + ":" + clazz[1]
        executable = config["status"] == "resolved" and gate_verified and module in modules and module + "/pom.xml" in all_paths
        selected = default_files(config, queries) if executable else []
        for query in selected:
            assignments[query].append(ident)
        nsplit = re.search(r"N_SPLITS\s*=\s*(\d+)", clean)
        conf = {key: value for key, value in config.items() if key not in {"include_names", "exclude_names"}}
        conf["include_name_count"] = len(config.get("include_names", []))
        conf["exclude_name_count"] = len(config.get("exclude_names", []))
        dir_names = {PurePosixPath(query).name for query in queries if PurePosixPath(query).parent.as_posix() == config.get("query_directory")}
        drivers.append({"id": ident, "class": package[1] + "." + clazz[1], "source": path,
                        "configuration_class": refs[0], "configuration": conf,
                        "module": module, "profiles": ["itests"] if gate_verified and module in modules else [],
                        "module_available_profiles": sorted(node.findtext("{*}id") for node in ET.fromstring(sources[module + "/pom.xml"]).findall("./{*}profiles/{*}profile") if node.findtext("{*}id")) if module + "/pom.xml" in sources else [],
                        "routing_status": "resolved" if executable else "unresolved",
                        "default_query_count": len(selected),
                        "missing_include_queries": sorted(set(config.get("include_names", [])) - dir_names),
                        "n_splits": int(nsplit[1]) if nsplit else None,
                        "requires_clean_unsplit_classes": "SplitSupport.process" in clean,
                        "maven_argv_template": ["mvn", "-Pitests", "-pl", module, "-am", "-Dtest=" + package[1] + "." + clazz[1], "-Dqfile=<basename.q>", "clean", "install"] if executable else None,
                        "evidence": {"path": path, "line": clean[:clean.index("new")].count("\n") + 1}})
    by_directory = defaultdict(list)
    for query in queries:
        if query not in assignments:
            by_directory[str(PurePosixPath(query).parent)].append(query)
    unassigned = [{"path": query, "reason": "no statically verified default driver membership; may be auxiliary/nested/unreferenced/configuration-specific"}
                  for query in queries if query not in assignments]
    config_refs = {driver["configuration_class"] for driver in drivers}
    evidence = [line_evidence("Jenkinsfile", text["Jenkinsfile"], needle) for needle in
                ["sw java 21", "-Pitests,qsplits,dist,errorProne", 'install -Dtest=noMatches', 'splits = splitTests', 'maven-surefire-plugin:test']]
    evidence.extend([line_evidence(ABSTRACT_PATH, text[ABSTRACT_PATH], "if (isQFileSpecified())"),
                     line_evidence(ABSTRACT_PATH, text[ABSTRACT_PATH], "shouldForceExclusions()"),
                     line_evidence(SPLIT_PATH, text[SPLIT_PATH], "isSplit0ClassExistsFor(currentClass)"),
                     line_evidence("itests/bin/generate-cli-splits.sh", text["itests/bin/generate-cli-splits.sh"], "git grep SplitSupport.process"),
                     line_evidence("itests/qtest/pom.xml", text["itests/qtest/pom.xml"], "generate-split-tests"),
                     line_evidence("pom.xml", text["pom.xml"], "<qfile>${qfile}</qfile>")])
    driver_poms = {entry["module"] + "/pom.xml" for entry in drivers}
    return {"schema_version": 1, "source": {"revision": upstream.REVISION, "archive_sha256": upstream.ARCHIVE_SHA256},
            "scope": "Statically resolved CliConfigs-backed QTest entrypoints and default membership, no test execution or inferred fallback routing",
            "assumptions": ["No qfile/qfile_regex/run_disabled/group/clustermode system-property overrides", "No qsplits-generated classes on the single-driver classpath", "Run returned Maven argv from a matching Apache Hive source checkout using JDK21", "External services and datasets are not provisioned by this mapper"],
            "counts": {"query_files": len(queries), "assigned_query_files": len(assignments), "unassigned_query_files": len(unassigned), "driver_entries": len(drivers), "resolved_drivers": sum(driver["routing_status"] == "resolved" for driver in drivers), "driver_query_pairs": sum(map(len, assignments.values())), "configuration_classes": len(configs)},
            "jenkins": {"jdk": 21, "profiles": ["itests", "qsplits", "dist", "errorProne"], "compile": "install -Dtest=noMatches", "execution": "generated split classes plus Jenkins splitTests inclusion/exclusion buckets; not equivalent to one TestCliDriver", "evidence": evidence},
            "drivers": drivers,
            "assignments": {key: sorted(value) for key, value in sorted(assignments.items())},
            "unassigned_queries": unassigned,
            "unassigned_by_directory": dict(sorted((key, len(value)) for key, value in by_directory.items())),
            "unresolved_driver_references": unknown_refs,
            "unreferenced_configuration_classes": sorted(set(configs) - config_refs),
            "property_file": {"path": PROPERTIES_PATH, "keys": len(props)},
            "all_testconfiguration_properties": [{"path": path, "keys": len(properties(content)), "used_by_CliConfigs_includes_excludes": path == PROPERTIES_PATH} for path, content in sorted(sources.items()) if path.endswith("testconfiguration.properties")],
            "evidence_sources": [{"path": path, "sha256": hashlib.sha256(sources[path]).hexdigest()} for path in sorted(sources) if path in {"Jenkinsfile", "pom.xml", "itests/pom.xml", CONFIG_PATH, ABSTRACT_PATH, SPLIT_PATH, "itests/bin/generate-cli-splits.sh"} | driver_poms or path.endswith("testconfiguration.properties") or any(driver["source"] == path for driver in drivers)],
            "rerun": "python tools/upstream-drivers.py build", "verify": "python tools/upstream-drivers.py check"}


def select(mapping, query, driver=None):
    known = set(mapping["assignments"]) | {entry["path"] for entry in mapping["unassigned_queries"]}
    if query not in known and "/" not in query:
        matches = sorted(path for path in known if PurePosixPath(path).name == query)
        if len(matches) != 1:
            raise ValueError("query basename missing or ambiguous; use archive-relative path: " + ", ".join(matches))
        query = matches[0]
    if query not in known:
        raise ValueError("query is not an inventoried .q: " + query)
    ids = mapping["assignments"].get(query, [])
    candidates = [entry for entry in mapping["drivers"] if entry["id"] in ids]
    if driver:
        candidates = [entry for entry in candidates if driver in {entry["id"], entry["class"], entry["class"].rsplit(".", 1)[-1]}]
    if not candidates:
        raise ValueError("no verified default driver for query/requested driver; do not guess or force -Dqfile")
    commands = []
    for entry in candidates:
        argv = [item.replace("<basename.q>", PurePosixPath(query).name) for item in entry["maven_argv_template"]]
        expected = entry["configuration"]["results_directory"] + "/" + PurePosixPath(query).name + ".out"
        commands.append({"driver": entry["id"], "module": entry["module"], "profiles": entry["profiles"], "argv": argv,
                         "expected_output_base": expected, "cluster_type": entry["configuration"]["cluster_type"],
                         "hive_conf_directory": entry["configuration"]["hive_conf_directory"], "metastore_type": entry["configuration"]["metastore_type"]})
    return {"query": query, "selection": "all verified default memberships; no arbitrary preferred engine", "commands": commands}


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("action", choices=["build", "check", "select"])
    parser.add_argument("query", nargs="?")
    parser.add_argument("--driver")
    parser.add_argument("--archive", type=Path, default=ROOT / "target/upstream/hive.tar.gz")
    parser.add_argument("--inventory", type=Path, default=upstream.DEFAULT_SUMMARY)
    parser.add_argument("--inventory-details", type=Path, default=upstream.DEFAULT_DETAILS)
    parser.add_argument("--output", type=Path, default=OUTPUT)
    args = parser.parse_args()
    if args.action == "select":
        if not args.query:
            raise ValueError("select requires an archive-relative .q path")
        mapping = json.loads(args.output.read_text(encoding="utf-8"))
        if mapping["source"] != {"revision": upstream.REVISION, "archive_sha256": upstream.ARCHIVE_SHA256}:
            raise ValueError("driver mapping is not the pinned revision")
        print(json.dumps(select(mapping, args.query, args.driver), indent=2, ensure_ascii=False))
        return
    records, sources = source_files(args.archive, args.inventory, args.inventory_details)
    mapping = build_mapping(records, sources)
    content = (json.dumps(mapping, indent=2, ensure_ascii=False, sort_keys=True) + "\n").encode("utf-8")
    if args.action == "check":
        if not args.output.is_file() or args.output.read_bytes() != content:
            raise ValueError("driver mapping missing or differs")
    else:
        args.output.parent.mkdir(parents=True, exist_ok=True)
        args.output.write_bytes(content)
    print(json.dumps({"status": "verified" if args.action == "check" else "written", **mapping["counts"]}, sort_keys=True))


if __name__ == "__main__":
    try:
        main()
    except (OSError, ValueError, KeyError, ET.ParseError, tarfile.TarError) as error:
        print("Error: " + str(error), file=sys.stderr)
        raise SystemExit(1)
