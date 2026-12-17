#!/usr/bin/env python3
"""Verify coverage and detect regressions against a pinned qfile probe."""
import argparse
import collections
import gzip
import importlib.util
import json
from pathlib import Path
import re

SPEC = importlib.util.spec_from_file_location("qtest", Path(__file__).with_name("upstream-qtest.py"))
qtest = importlib.util.module_from_spec(SPEC)
SPEC.loader.exec_module(qtest)


def require(value, message):
    if not value:
        raise ValueError(message)


def load(folder, mode, jobs):
    summary = json.loads((folder / "summary.json").read_text(encoding="utf-8"))
    path = folder / "results.jsonl"
    raw = path.read_bytes() if path.exists() else gzip.decompress(path.with_suffix(".jsonl.gz").read_bytes())
    require(summary.get("results_sha256") == qtest.sha(raw), "missing, incomplete or changed details")
    require(summary["mode"] == mode and summary["pattern"] == ".*"
            and summary["commit"] == qtest.REVISION and summary["archive_sha256"] == qtest.ARCHIVE_HASH
            and summary["total_qfiles"] == qtest.TOTAL and summary["official_java_qtest_executed"] is False,
            "expected unfiltered Rust probe for pinned commit")
    require(summary["status"] in ("observations_only", "gaps") and
            re.fullmatch("[a-f0-9]{64}", summary["cli_sha256"]), "invalid execution summary")
    lines = raw.splitlines()
    require(len(lines) == len(jobs) == summary["selected"] == summary["processed"] > 0,
            "incomplete case list")
    statuses = {}
    for (meta, sql, expected), line in zip(jobs, lines, strict=True):
        record = json.loads(line)
        key = (meta["path"], meta.get("block"))
        require(key not in statuses and all(record.get(k) == v for k, v in meta.items())
                and record.get("block") == key[1] and record["sql_sha256"] == qtest.sha(sql),
                f"case identity mismatch {key}")
        require(record.get("expected_sha256") == (qtest.sha(expected) if expected is not None else None),
                f"case expected output mismatch {key}")
        digest = record["stdout_sha256"]
        require(re.fullmatch("[a-f0-9]{64}", digest), f"invalid stdout hash {key}")
        status = qtest.verdict(meta, expected, record["return_code"], digest,
                               record.get("stderr_prefix", "").encode("utf-8"))
        require(status == record["status"], f"case verdict mismatch {key}")
        statuses[key] = status
    require(dict(collections.Counter(statuses.values())) == summary["outcomes"], "inconsistent summary")
    return summary, statuses


def compare(before, after):
    require(before.keys() == after.keys(), "missing or added cases")
    regressions, gains = [], []
    for key, status in before.items():
        current = after[key]
        if current == status:
            continue
        if (status == "stdout_match" or current in ("timeout", "process_failure", "negative_unexpected_success")
                or (status == "positive_success_unverified" and current == "positive_execution_error")):
            regressions.append([*key, status, current])
        if current == "stdout_match":
            gains.append([*key, status, current])
    return {"regressions": regressions, "new_stdout_matches": gains}


def main():
    p = argparse.ArgumentParser(description=__doc__)
    p.add_argument("--archive", type=Path, default=qtest.ROOT / "target/upstream/hive.tar.gz")
    p.add_argument("--mode", choices=("files", "statements"), default="files")
    p.add_argument("--current", required=True, type=Path)
    p.add_argument("--baseline", type=Path)
    p.add_argument("--output", type=Path)
    args = p.parse_args()
    scripts, refs, _ = qtest.read_source(args.archive)
    jobs = list(qtest.list_jobs(scripts, refs, args.mode, re.compile(".*")))
    summary, current = load(args.current, args.mode, jobs)
    report = {"check": "probe_integrity", "mode": args.mode, "cli_sha256": summary["cli_sha256"],
              "cases_checked": len(current), "outcomes": summary["outcomes"],
              "compatibility_certified": False}
    if args.baseline:
        prior, baseline = load(args.baseline, args.mode, jobs)
        report.update(check="probe_regressions", baseline_cli_sha256=prior["cli_sha256"],
                      **compare(baseline, current))
    if args.output:
        with args.output.open("x", encoding="utf-8") as fp:
            json.dump(report, fp, ensure_ascii=False, indent=2)
            fp.write("\n")
    print(json.dumps(report, ensure_ascii=True))
    return int(bool(report.get("regressions")))


if __name__ == "__main__":
    raise SystemExit(main())
