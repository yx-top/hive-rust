#!/usr/bin/env python3
"""Run only six reviewed, local-only upstream negative cases. Check failure categories."""
import argparse
import importlib.util
import json
import os
from pathlib import Path
import re
import subprocess
import tempfile

SPEC = importlib.util.spec_from_file_location("qtest", Path(__file__).with_name("upstream-qtest.py"))
qtest = importlib.util.module_from_spec(SPEC)
SPEC.loader.exec_module(qtest)

# Match the official diagnostic and the target diagnostic independently.
NUMERIC = (r"\[Error 10029\].*Invalid numerical constant", r"\[Error 10029\].*(?:DECIMAL|numerical constant)")
MAP = (r"Cannot support comparison of map<>", r"MIN/MAX do not support MAP")
DIAGNOSTICS = {
    "decimal_precision": NUMERIC,
    "decimal_precision_1": NUMERIC,
    "default_partition_name": (r"\[Error 10111\].*reserved substring", r"\[Error 10111\].*reserved substring"),
    "udf_greatest_error_2": (r"greatest requires at least 2 arguments", r"invalid argument count for greatest"),
    "udf_min": MAP,
    "udf_max": MAP,
}


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--archive", type=Path, default=qtest.ROOT / "target/upstream/hive.tar.gz")
    parser.add_argument("--cli", required=True, type=Path)
    parser.add_argument("--output", required=True, type=Path)
    args = parser.parse_args()
    scripts, refs, data = qtest.read_source(args.archive)
    binary = args.cli.resolve(strict=True)
    cases = []
    env = {k: v for k, v in os.environ.items() if not k.upper().startswith(("HIVE", "HADOOP", "WEBHDFS"))}
    for name, (original, native) in DIAGNOSTICS.items():
        stem = "clientnegative/" + name + ".q"
        path = "ql/src/test/queries/" + stem
        script = scripts[path]
        golden = refs["ql/src/test/results/" + stem + ".out"]
        diagnostic = golden.decode().strip().splitlines()[-1]
        with tempfile.TemporaryDirectory() as tmp:
            work = Path(tmp)
            if qtest.fixture_names(script) == {"src"}:
                fixture = work / "kv1.txt"
                fixture.write_bytes(data["kv1.txt"])
                location = fixture.as_posix().replace("'", "''")
                setup = ("CREATE EXTERNAL TABLE src (key STRING, value STRING) STORED AS TEXTFILE "
                         f"LOCATION '{location}'")
                subprocess.run([binary, "-e", setup], cwd=work, env=env, timeout=20, check=True)
            (work / "input.q").write_bytes(script)
            result = subprocess.run([binary, "-f", "input.q"], cwd=work, env=env, timeout=20, capture_output=True)
            error = result.stderr.decode(errors="replace").strip()
            matched = (result.returncode == 1 and error.startswith("Error: ")
                       and bool(re.search(original, diagnostic)) and bool(re.search(native, error)))
            cases.append({"path": path, "source_sha256": qtest.sha(script), "reference_sha256": qtest.sha(golden),
                          "reference": diagnostic, "observed": error[:500], "exit": result.returncode,
                          "category_matched": matched})
    report = {"mode": "negative_category_only", "cli_sha256": qtest.sha(binary.read_bytes()),
              "archive_sha256": qtest.ARCHIVE_HASH, "cases": cases,
              "matched": sum(c["category_matched"] for c in cases)}
    with args.output.open("x", encoding="utf-8") as fp:
        json.dump(report, fp, indent=2)
        fp.write("\n")
    print(report["matched"], "/", len(cases))
    return int(report["matched"] != len(cases))


if __name__ == "__main__":
    raise SystemExit(main())
