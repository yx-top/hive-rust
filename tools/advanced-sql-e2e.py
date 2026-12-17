#!/usr/bin/env python3
"""Cross-check the compiled Rust Hive CLI against Python's independent SQLite.

No third-party packages, Cargo, JVM, servers, or network access are used. All
tables live in an isolated temporary warehouse. Reproduce a run with:

  python tools/advanced-sql-e2e.py --hive target/debug/hive.exe \
      --rounds 8 --rows 128 --seed 20261217 \
      --output target/advanced-sql/report.json

This checks the common SQL subset's row semantics, including duplicate counts
and order. It does not claim Apache Hive protocol, type, or performance parity.
The deliberately small integer/string inputs have unambiguous TSV encodings;
they exclude the literal string 'NULL', tabs, and embedded newlines.
"""

import argparse
from collections import Counter
from datetime import datetime, timezone
import hashlib
import json
from pathlib import Path
import random
import shutil
import sqlite3
import subprocess
import sys
import tempfile


def sql_value(value):
    if value is None:
        return "NULL"
    if isinstance(value, str):
        return "'" + value.replace("'", "''") + "'"
    return str(value)


def fixture(seed, count):
    rng = random.Random(seed)
    facts = []
    for index in range(count):
        group = None if index % 9 == 0 else f"g{rng.randrange(5)}"
        score = None if index % 7 == 0 else rng.randrange(-6, 7)
        key = None if index % 11 == 0 else rng.randrange(13)
        payload = None if index % 17 == 0 else f"p{rng.randrange(4)}"
        facts.append((index, group, score, key, payload))
    # Duplicate right keys exercise join fan-out. NULL never matches NULL in ON.
    dimension = [(key, f"d{key}") for key in range(9)]
    dimension += [(2, "d2b"), (5, "d5b"), (None, "null-key")]
    rng.shuffle(dimension)

    def insert(table, records):
        return "INSERT INTO " + table + " VALUES " + ",".join(
            "(" + ",".join(map(sql_value, row)) + ")" for row in records
        ) + ";\n"

    return (
        "CREATE TABLE fact (id INT, grp STRING, score INT, fk INT, payload STRING);\n"
        "CREATE TABLE dim (k BIGINT, label STRING);\n"
        + insert("fact", facts) + insert("dim", dimension)
    )


def cases(row_count):
    result = []

    def add(name, sql, oracle_sql=None):
        result.append({"name": name, "sql": sql, "oracle_sql": oracle_sql or sql})

    add("where_null_logic", "SELECT id, score FROM fact WHERE NOT (score > 1 OR fk IS NULL) AND (grp IS NOT NULL OR score < 0) ORDER BY id")
    add("where_arithmetic", "SELECT id, score FROM fact WHERE (score+2)*3 >= 0 AND id%3 != 1 ORDER BY id")
    add("where_three_valued", "SELECT id FROM fact WHERE (score=NULL OR fk=2) AND NOT (grp='g1') ORDER BY id")
    add("where_null_truth", "SELECT id FROM fact WHERE TRUE AND CAST(NULL AS BOOLEAN) ORDER BY id")
    add("inner_join", "SELECT f.id, d.label FROM fact f JOIN dim d ON f.fk=d.k WHERE f.score >= -2 ORDER BY f.id, d.label")
    add("left_join", "SELECT f.id, d.label FROM fact f LEFT JOIN dim d ON f.fk=d.k WHERE f.id%2=0 ORDER BY f.id, d.label")
    add("left_join_missing", "SELECT f.id FROM fact f LEFT JOIN dim d ON f.fk=d.k WHERE d.k IS NULL ORDER BY f.id")
    for direction, nulls in [("ASC", "FIRST"), ("ASC", "LAST"), ("DESC", "FIRST"), ("DESC", "LAST")]:
        for limit in [0, 1, 7, row_count + 3]:
            add(f"topk_{direction.lower()}_nulls_{nulls.lower()}_{limit}",
                f"SELECT id, score, grp FROM fact ORDER BY score {direction} NULLS {nulls}, grp DESC NULLS FIRST, id LIMIT {limit}")
    add("distinct_topk", "SELECT DISTINCT grp, score FROM fact ORDER BY score DESC NULLS LAST, grp ASC NULLS LAST LIMIT 9")
    add("union_all", "SELECT id, score FROM fact WHERE id%2=0 UNION ALL SELECT id, score FROM fact WHERE id%3=0 ORDER BY id, score NULLS LAST")
    add("union_distinct", "SELECT grp, score FROM fact WHERE id%2=0 UNION SELECT grp, score FROM fact WHERE id%3=0 ORDER BY grp NULLS LAST, score DESC NULLS FIRST")
    add("union_explicit_distinct", "SELECT score FROM fact UNION DISTINCT SELECT score FROM fact ORDER BY 1 NULLS LAST",
        "SELECT score FROM fact UNION SELECT score FROM fact ORDER BY 1 NULLS LAST")
    add("union_mixed", "SELECT score FROM fact WHERE id%2=0 UNION ALL SELECT score FROM fact WHERE id%3=0 UNION SELECT score FROM fact WHERE id%5=0 UNION ALL SELECT score FROM fact WHERE id%7=0 ORDER BY 1 NULLS FIRST")
    add("union_null_literal", "SELECT NULL AS value UNION SELECT score FROM fact UNION SELECT NULL ORDER BY value NULLS LAST")
    add("union_global_topk", "SELECT id, score FROM fact WHERE id%2=0 UNION ALL SELECT id, score FROM fact WHERE id%3=0 ORDER BY score DESC NULLS FIRST, id LIMIT 11")
    add("union_local_topk", "SELECT x.id FROM (SELECT id FROM fact ORDER BY score DESC NULLS LAST, id LIMIT 4) x UNION ALL SELECT id FROM fact WHERE id<3 ORDER BY id")
    add("union_parenthesized", "(SELECT id FROM fact ORDER BY id DESC LIMIT 3) UNION SELECT id FROM fact WHERE id<2 ORDER BY id",
        "SELECT id FROM (SELECT id FROM fact ORDER BY id DESC LIMIT 3) UNION SELECT id FROM fact WHERE id<2 ORDER BY id")
    add("union_numeric_width", "SELECT CAST(id AS BIGINT) AS value FROM fact WHERE id<3 UNION SELECT CAST(2147483648 AS BIGINT) ORDER BY value")
    add("cte_chain", "WITH a AS (SELECT id, score, grp FROM fact WHERE fk IS NOT NULL), b AS (SELECT id, score+2 AS score FROM a WHERE grp IS NOT NULL) SELECT id, score FROM b ORDER BY score NULLS LAST, id LIMIT 13")
    add("cte_reuse_join", "WITH a AS (SELECT id, fk FROM fact WHERE id<30), b AS (SELECT k, label FROM dim) SELECT a.id, b.label FROM a LEFT JOIN b ON a.fk=b.k ORDER BY a.id, b.label")
    add("cte_self_join", "WITH a AS (SELECT id, fk FROM fact WHERE id<20) SELECT x.id, y.id FROM a x JOIN a y ON x.fk=y.fk ORDER BY x.id, y.id")
    add("cte_shadow", "WITH fact AS (SELECT 4 AS id UNION ALL SELECT 2 UNION ALL SELECT 4) SELECT id FROM fact ORDER BY id")
    add("cte_nested_scope", "WITH x AS (SELECT 1 AS id) SELECT q.id FROM (WITH x AS (SELECT 2 AS id) SELECT id FROM x) q UNION ALL SELECT id FROM x ORDER BY id")
    add("cte_aggregate_union", "WITH totals AS (SELECT grp, COUNT(*) AS n FROM fact GROUP BY grp) SELECT grp, n FROM totals UNION ALL SELECT grp, n FROM totals WHERE n>10 ORDER BY grp NULLS FIRST, n")
    add("window_row_number", "SELECT id, ROW_NUMBER() OVER (PARTITION BY grp ORDER BY score DESC NULLS LAST, id) AS rn FROM fact ORDER BY id")
    add("window_peer_ranks", "SELECT id, RANK() OVER (PARTITION BY grp ORDER BY score ASC NULLS LAST) AS r, DENSE_RANK() OVER (PARTITION BY grp ORDER BY score ASC NULLS LAST) AS d FROM fact ORDER BY id")
    add("window_different_specs", "SELECT id, ROW_NUMBER() OVER (PARTITION BY grp ORDER BY score DESC NULLS FIRST, id) AS a, ROW_NUMBER() OVER (PARTITION BY fk ORDER BY id DESC) AS b, RANK() OVER (ORDER BY score DESC NULLS LAST, grp NULLS FIRST) AS c FROM fact ORDER BY id")
    # ROW_NUMBER without ORDER BY may attach any permutation of 1..N to the
    # input IDs. Compare the permutation itself, not its unspecified ID mapping.
    add("window_unordered_numbers", "SELECT n FROM (SELECT ROW_NUMBER() OVER () AS n FROM fact) x ORDER BY n")
    add("window_without_order", "SELECT id, RANK() OVER () AS r, DENSE_RANK() OVER (PARTITION BY grp) AS d FROM fact ORDER BY id")
    add("window_filter_first", "SELECT id, ROW_NUMBER() OVER (PARTITION BY grp ORDER BY id DESC) AS rn FROM fact WHERE score IS NOT NULL AND id%3=0 ORDER BY id")
    add("window_scalar", "SELECT id, ROW_NUMBER() OVER (ORDER BY id)+2 AS n FROM fact ORDER BY id")
    add("window_order_only", "SELECT id FROM fact ORDER BY ROW_NUMBER() OVER (ORDER BY score DESC NULLS LAST, id) LIMIT 11")
    add("window_filtered_cte", "WITH ranked AS (SELECT id, grp, ROW_NUMBER() OVER (PARTITION BY grp ORDER BY score DESC NULLS LAST, id) AS rn FROM fact) SELECT id, grp FROM ranked WHERE rn<=2 ORDER BY grp NULLS LAST, id")
    add("window_after_aggregate", "WITH totals AS (SELECT grp, COUNT(*) AS n FROM fact GROUP BY grp) SELECT grp, n, RANK() OVER (ORDER BY n DESC) AS r FROM totals ORDER BY n DESC, grp NULLS FIRST")
    add("window_join_input", "SELECT f.id, d.label, ROW_NUMBER() OVER (PARTITION BY f.grp ORDER BY f.id, d.label) AS rn FROM fact f JOIN dim d ON f.fk=d.k ORDER BY f.id, d.label")
    add("window_union_input", "WITH input AS (SELECT id, score FROM fact WHERE id%2=0 UNION SELECT id, score FROM fact WHERE id%3=0) SELECT id, RANK() OVER (ORDER BY score DESC NULLS FIRST) AS r FROM input ORDER BY id")
    add("window_empty", "SELECT ROW_NUMBER() OVER (ORDER BY id) FROM fact WHERE id<0")
    add("union_empty", "SELECT id FROM fact WHERE id<0 UNION SELECT id FROM fact WHERE id<0 ORDER BY id LIMIT 4")
    add("cte_empty", "WITH empty AS (SELECT id FROM fact WHERE id<0) SELECT id FROM empty ORDER BY id")
    return result


def encode_row(row):
    return ["NULL" if value is None else str(value) for value in row]


def cli(hive, warehouse, metastore, sql, folder, timeout, filename):
    sql_file = folder / filename
    sql_file.write_text(sql, encoding="utf-8")
    try:
        completed = subprocess.run(
            [str(hive), "--warehouse", str(warehouse), "--metastore", str(metastore),
             "--user", "advanced-sql-e2e", "--hiveconf", "hive.cli.print.header=false",
             "-f", str(sql_file)],
            stdout=subprocess.PIPE, stderr=subprocess.PIPE, timeout=timeout,
            encoding="utf-8", errors="strict", check=False,
        )
        return {"code": completed.returncode, "stdout": completed.stdout,
                "stderr": completed.stderr[-8000:]}
    except (subprocess.TimeoutExpired, OSError, UnicodeError) as error:
        return {"code": None, "stdout": "", "stderr": f"{type(error).__name__}: {error}"[:8000]}


def compare(expected, actual):
    if actual == expected:
        return {"passed": True}
    expected_bag = Counter(tuple(row) for row in expected)
    actual_bag = Counter(tuple(row) for row in actual)
    first = next((index for index, pair in enumerate(zip(expected, actual)) if pair[0] != pair[1]), None)
    if first is None and len(expected) != len(actual):
        first = min(len(expected), len(actual))
    return {
        "passed": False, "values_equal_ignoring_order": expected_bag == actual_bag,
        "first_order_difference": first,
        "only_sqlite": [list(row) for row in (expected_bag - actual_bag).elements()][:8],
        "only_rust": [list(row) for row in (actual_bag - expected_bag).elements()][:8],
        "expected_preview": expected[:8], "actual_preview": actual[:8],
    }


def run_round(hive, folder, seed, count, timeout):
    folder.mkdir()
    warehouse, metastore = folder / "warehouse", folder / "catalog.json"
    setup = fixture(seed, count)
    db = sqlite3.connect(":memory:")
    try:
        db.executescript(setup)
        queries = cases(count)
        expected = [[encode_row(row) for row in db.execute(case["oracle_sql"])] for case in queries]
    finally:
        db.close()
    result = {"seed": seed, "rows": count,
              "fixture_sha256": hashlib.sha256(setup.encode()).hexdigest(), "cases": []}
    prepared = cli(hive, warehouse, metastore, setup, folder, timeout, "setup.sql")
    if prepared["code"] != 0:
        result["setup_error"] = prepared
        return result

    markers = [f"__advanced_sql_e2e_case_{index:04d}__" for index in range(len(queries))]
    batch = "\n".join(f"SELECT '{marker}';\n{case['sql']};" for marker, case in zip(markers, queries))
    executed = cli(hive, warehouse, metastore, batch, folder, timeout, "cases.sql")
    actual = [[] for _ in queries]
    error = None
    if executed["code"] == 0:
        active = None
        marker_indices = {marker: index for index, marker in enumerate(markers)}
        observed = []
        for line in executed["stdout"].splitlines():
            if line in marker_indices:
                active = marker_indices[line]
                observed.append(active)
            elif active is not None:
                actual[active].append(line.split("\t"))
            else:
                error = "CLI emitted data before the first query marker"
        if observed != list(range(len(queries))):
            error = "CLI did not emit all query markers exactly once in order"
    else:
        # Query files are read-only, so retrying isolates a failed statement
        # without repeating setup or hiding the subsequent test cases.
        result["batch_error"] = executed["stderr"]
        error = executed["stderr"]

    for index, (case, oracle) in enumerate(zip(queries, expected)):
        entry = {"name": case["name"], "sql": case["sql"],
                 "oracle_sql": case["oracle_sql"], "expected_rows": len(oracle)}
        if error is not None:
            single = cli(hive, warehouse, metastore, case["sql"] + ";", folder, timeout, f"case-{index:04d}.sql")
            if single["code"] != 0:
                entry.update({"passed": False, "error": single["stderr"], "returncode": single["code"]})
                result["cases"].append(entry)
                continue
            actual[index] = [line.split("\t") for line in single["stdout"].splitlines()]
        entry["actual_rows"] = len(actual[index])
        entry.update(compare(oracle, actual[index]))
        result["cases"].append(entry)
    if error is not None and all(case["passed"] for case in result["cases"]):
        result["batch_protocol_error"] = error
    return result


def main():
    parser = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    parser.add_argument("--hive", required=True, type=Path, help="compiled Hive CLI executable; never invokes Cargo")
    parser.add_argument("--rounds", type=int, default=8)
    parser.add_argument("--rows", type=int, default=128)
    parser.add_argument("--seed", type=int, default=20261217)
    parser.add_argument("--timeout", type=float, default=60, help="seconds per CLI invocation")
    parser.add_argument("--output", type=Path, default=Path("target/advanced-sql/report.json"))
    parser.add_argument("--keep-workdir", action="store_true", help="retain isolated SQL fixtures/warehouse for debugging")
    args = parser.parse_args()
    if not 1 <= args.rounds <= 64 or not 1 <= args.rows <= 4096 or not 0 < args.timeout <= 600:
        parser.error("require 1..64 rounds, 1..4096 rows, and timeout in (0, 600]")
    hive = args.hive.resolve()
    if not hive.is_file():
        parser.error(f"compiled CLI not found: {hive}")
    if sqlite3.sqlite_version_info < (3, 30, 0):
        parser.error("SQLite >= 3.30 is required for windows and explicit NULL ordering")
    report = {
        "format_version": 1, "mode": "rust_cli_vs_sqlite_row_semantics",
        "started_utc": datetime.now(timezone.utc).isoformat(),
        "hive_binary": str(hive), "hive_sha256": hashlib.sha256(hive.read_bytes()).hexdigest(),
        "python": sys.version.split()[0], "sqlite": sqlite3.sqlite_version,
        "seed": args.seed, "requested_rounds": args.rounds,
        "limitations": ["Compares row values, multiplicity, and specified order; not column types.",
                        "SQLite is an independent common-subset oracle, not an Apache Hive server.",
                        "Integer/string/NULL fixtures deliberately avoid ambiguous CLI TSV encodings."],
        "rounds": [],
    }
    folder = Path(tempfile.mkdtemp(prefix="hive-advanced-sql-"))
    try:
        for index in range(args.rounds):
            seed = args.seed + index * 104729
            # Vary cardinality as well as values while keeping every round reproducible.
            count = args.rows + index % 3 * max(1, args.rows // 4)
            result = run_round(hive, folder / f"round-{index:02d}", seed, count, args.timeout)
            report["rounds"].append(result)
            passed = sum(case["passed"] for case in result["cases"])
            print(f"round {index + 1}/{args.rounds}: {passed}/{len(result['cases'])} passed, seed={seed}, rows={count}", flush=True)
    except Exception as error:
        report["fatal_error"] = f"{type(error).__name__}: {error}"
    finally:
        entries = [case for result in report["rounds"] for case in result["cases"]]
        failures = [case for case in entries if not case["passed"]]
        infrastructure = bool(report.get("fatal_error")) or any(
            result.get("setup_error") or result.get("batch_protocol_error") for result in report["rounds"]
        ) or len(report["rounds"]) != args.rounds
        report["summary"] = {"total": len(entries), "passed": len(entries) - len(failures),
                             "failed": len(failures), "infrastructure_error": infrastructure}
        report["status"] = "passed" if not failures and not infrastructure else "differences_or_errors"
        report["finished_utc"] = datetime.now(timezone.utc).isoformat()
        if args.keep_workdir:
            report["workdir"] = str(folder)
        else:
            shutil.rmtree(folder)
        args.output.parent.mkdir(parents=True, exist_ok=True)
        args.output.write_text(json.dumps(report, ensure_ascii=False, indent=2) + "\n", encoding="utf-8")
    print(json.dumps({"status": report["status"], **report["summary"], "report": str(args.output.resolve())}))
    return 0 if report["status"] == "passed" else 1


if __name__ == "__main__":
    sys.exit(main())
