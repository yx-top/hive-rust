#!/usr/bin/env python3
"""Offline compatibility probe for Apache Hive qfiles, distinct from Java QTest."""
import argparse
import base64
import collections
import datetime
import hashlib
import io
import json
from pathlib import Path
import re
import subprocess
import tarfile
import tempfile
import uuid

ROOT = Path(__file__).resolve().parents[1]
REVISION = "5399e73aade192795d867ae6be9c6423068024f6"
ARCHIVE_HASH = "7cb48ffc2f6d664e2956e7cad147512b172050890f0b1f9c908cc8ed7bc4654b"
TOTAL = 5230
FIXTURES = {"src": "kv1.txt", "src1": "kv3.txt"}
MASK = b"#### A masked pattern was here ####"
HASH_PATTERN = re.compile(rb"[0-9a-f]{64}")


def sha(data):
    return hashlib.sha256(data).hexdigest()


def read_source(path):
    scripts, references, data = {}, {}, {}
    with path.open("rb") as fp:
        digest = hashlib.sha256()
        for chunk in iter(lambda: fp.read(1024 * 1024), b""):
            digest.update(chunk)
        if digest.hexdigest() != ARCHIVE_HASH:
            raise ValueError("unexpected Hive archive SHA-256, refusing to run SQL")
        fp.seek(0)
        with tarfile.open(fileobj=fp, mode="r|gz") as archive:
            for member in archive:
                if not member.isfile():
                    continue
                prefix, name = member.name.split("/", 1)
                if prefix != "hive-" + REVISION:
                    raise ValueError("wrong source revision")
                if name.endswith(".q"):
                    if name in scripts:
                        raise ValueError("duplicate query")
                    scripts[name] = archive.extractfile(member).read()
                elif name.endswith(".q.out"):
                    references[name] = archive.extractfile(member).read()
                elif name in ("data/files/" + x for x in FIXTURES.values()):
                    data[name.split("/")[-1]] = archive.extractfile(member).read()
    if len(scripts) != TOTAL or set(data) != set(FIXTURES.values()):
        raise ValueError("pinned test set or fixture mismatch")
    return scripts, references, data


def reference_paths(scripts, references):
    # Match the same module and polarity. Never cherry-pick a driver profile.
    lookup = collections.defaultdict(list)
    for path in references:
        module, sep, sub = path.partition("/src/test/results/")
        if not sep:
            continue
        suite = sub.split("/")[0]
        if sub.startswith("compiler/errors/"):
            suite = "negative"
        lookup[module, suite, sub.split("/")[-1][:-4]].append(path)
    for path in scripts:
        module, _, sub = path.partition("/src/test/queries/")
        yield path, sorted(lookup[module, sub.split("/")[0], sub.split("/")[-1]])


def fixture_names(script):
    return {name.decode("ascii", "replace").strip().lower()
            for spec in re.findall(rb"(?im)^[ \t]*--![ \t]*qt:dataset:([^\r\n]*)", script)
            for name in spec.split(b",")}


def hook_query(block):
    """Accept only QUERY blocks with identical PRE/POST SQL and plain row data."""
    query, sep, tail = block.partition(b"\nPREHOOK: type: QUERY\n")
    if not sep or not re.match(rb"(?i)^(select|with)\b", query) or b";" in query:
        return
    pre, sep, rows = tail.partition(b"POSTHOOK: query: " + query + b"\nPOSTHOOK: type: QUERY\n")
    if not sep:
        return
    while rows.startswith((b"POSTHOOK: Input: ", b"POSTHOOK: Output: ", MASK + b"\n")):
        _, _, rows = rows.partition(b"\n")
    if any(token in rows for token in (b"PREHOOK:", b"POSTHOOK:", b"####", b"FAILED:", b"Warning:")):
        return
    if b"####" in query or b"\x24{" in query:
        return
    return query, rows


def query_blocks(golden):
    blocks = re.split(rb"(?m)^PREHOOK: query: ", golden)
    if blocks[0].strip():
        return []
    return [hook_query(block) for block in blocks[1:]]


def expected_output(sql, blocks):
    if (not blocks or not all(blocks) or fixture_names(sql) - FIXTURES.keys()
            or re.search(rb"(?im)^[ \t]*--!(?![ \t]*qt:dataset:)|^[ \t]*--[ \t]*(?:SORT|HASH|MASK)", sql)):
        return None
    text = re.sub(rb"(?m)^[ \t]*--[^\n]*\n?", b"", sql).strip()
    for query, rows in blocks:
        if not text.startswith(query):
            return None
        text = text[len(query):].lstrip()
        if text and not text.startswith(b";"):
            return None
        text = text[1:].lstrip()
    if text:
        return None
    return b"".join(rows for _, rows in blocks)


def list_jobs(scripts, refs, mode, pattern):
    for name, candidates in sorted(reference_paths(scripts, refs)):
        if not pattern.search(name):
            continue
        sql = scripts[name]
        negative = bool(re.search(r"/queries/(client)?negative/", name))
        ref = candidates[0] if len(candidates) == 1 else None
        golden = refs.get(ref, b"")
        blocks = query_blocks(golden) if ref and not negative else []
        meta = {"path": name, "source_sha256": sha(sql), "negative": negative,
                "fixtures": sorted(fixture_names(sql)), "references": len(candidates)}
        if ref:
            meta.update(reference=ref, reference_sha256=sha(golden))
        if mode == "files":
            yield meta, sql, expected_output(sql, blocks)
        elif not negative and not fixture_names(sql) - FIXTURES.keys():
            # Diagnostic fragments, never credited as a verdict for the entire file.
            for index, block in enumerate(blocks, 1):
                if not block:
                    continue
                query, rows = block
                if not rows or query not in sql or len(rows) > 1024 * 1024:
                    continue
                yield dict(meta, block=index), query + b";\n", rows


def put(tar, name, contents):
    entry = tarfile.TarInfo(name)
    entry.size, entry.mode = len(contents), 0o400
    tar.addfile(entry, io.BytesIO(contents))


def package(stream, jobs, fixtures):
    with tarfile.open(fileobj=stream, mode="w") as tar:
        for name, data in fixtures.items():
            put(tar, name, data)
        for n, (meta, sql, _) in enumerate(jobs):
            put(tar, f"{n:06d}.q", sql)
            setup = "".join(
                f"CREATE EXTERNAL TABLE {table} (key STRING, value STRING) "
                f"STORED AS TEXTFILE LOCATION '/tmp/{FIXTURES[table]}';\n"
                for table in meta["fixtures"] if table in FIXTURES)
            if setup:
                put(tar, f"{n:06d}.init", setup.encode())
    stream.seek(0)


# Only numeric filenames are generated. All mutations are confined to tmpfs.
WORKER = r"""
set -euo pipefail
cd /tmp
umask 077
tar -xf - --no-same-owner
sha256sum /usr/local/bin/hive
ulimit -c 0
ulimit -f 4096
for f in /tmp/??????.q; do
    id=$(basename "$f" .q)
    mkdir /tmp/case
    cd /tmp/case
    rc=0
    if [[ -e "/tmp/$id.init" ]]; then
        timeout -k 1 5 /usr/local/bin/hive -f "/tmp/$id.init" >init.out 2>init.err
        [[ ! -s init.out && ! -s init.err ]]
    fi
    timeout -k 1 "$1" /usr/local/bin/hive -f "$f" >out 2>err || rc=$?
    hash=$(sha256sum out)
    printf '%s %d %s ' "$id" "$rc" "${hash%% *}"
    head -c 320 err | base64 -w0
    printf ' '
    head -c 200 out | base64 -w0
    printf '\n'
    cd /tmp
    rm -rf -- /tmp/case
done
"""


def verdict(meta, expected, rc, digest, stderr):
    if rc == 124:
        return "timeout"
    if rc not in (0, 1) or b"panicked at" in stderr:
        return "process_failure"
    if rc and not stderr.startswith(b"Error: "):
        return "process_failure"
    if meta["negative"]:
        return "negative_error_unverified" if rc else "negative_unexpected_success"
    if rc:
        return "positive_execution_error"
    if stderr:
        return "unexpected_stderr"
    if expected is None:
        return "positive_success_unverified"
    if sha(expected) != digest:
        return "stdout_difference"
    return "stdout_match" if expected else "empty_output_unverified"


def classify(meta, sql, expected, line, index):
    seq, code, digest, err, sample = line.rstrip(b"\r\n").split(b" ")
    if int(seq) != index or not HASH_PATTERN.fullmatch(digest):
        raise ValueError("missing or invalid worker record")
    err, sample = base64.b64decode(err, validate=True), base64.b64decode(sample, validate=True)
    status = verdict(meta, expected, int(code), digest.decode(), err)
    info = dict(meta, status=status, sql_sha256=sha(sql), return_code=int(code),
                stdout_sha256=digest.decode())
    if expected is not None:
        info["expected_sha256"] = sha(expected)
    if err:
        info["stderr_prefix"] = err.decode("utf-8", "replace").strip()
    if status == "stdout_difference":
        info["actual_prefix"] = sample.decode("utf-8", "replace")
        info["expected_prefix"] = expected[:200].decode("utf-8", "replace")
    return info


def utc():
    return datetime.datetime.now(datetime.timezone.utc).isoformat()


def run(args):
    scripts, refs, fixtures = read_source(args.archive)
    jobs = list(list_jobs(scripts, refs, args.mode, re.compile(args.pattern)))
    if not jobs:
        raise ValueError("no queries selected")
    image = subprocess.check_output(["docker", "image", "inspect", "--format={{.Id}}", args.image],
                                    text=True, timeout=45).strip()
    if not re.fullmatch("sha256:[0-9a-f]{64}", image):
        raise ValueError("invalid Docker image ID")
    args.output.mkdir(parents=True, exist_ok=False)
    path = args.output / "results.jsonl"
    report = {"version": 1, "mode": args.mode, "started": utc(), "commit": REVISION,
              "archive_sha256": ARCHIVE_HASH, "image": image, "pattern": args.pattern,
              "official_java_qtest_executed": False, "total_qfiles": TOTAL, "selected": len(jobs),
              "fixture_sha256": {name: sha(value) for name, value in fixtures.items()},
              "timeout_seconds": args.timeout, "status": "incomplete"}
    summary = args.output / "summary.json"
    summary.write_text(json.dumps(report, indent=2) + "\n", encoding="utf-8")
    name = "hive-rust-qfiles-" + uuid.uuid4().hex
    command = ["docker", "run", "--rm", "--name", name, "--network", "none", "--user", "10001:10001",
               "--read-only", "--cap-drop=ALL", "--security-opt=no-new-privileges", "--cpus=2",
               "--memory=1536m", "--pids-limit=64", "--no-healthcheck", "--workdir=/tmp",
               "--tmpfs=/tmp:rw,noexec,nosuid,nodev,size=384m,mode=1777", "--entrypoint=/bin/bash",
               "-i", image, "-c", WORKER, "qfiles", str(args.timeout)]
    counts = collections.Counter()
    examples = collections.defaultdict(list)
    errors = collections.Counter()
    print(f"Running {len(jobs)} {args.mode}", flush=True)
    with tempfile.TemporaryFile() as stream, path.open("xb") as details:
        package(stream, jobs, fixtures)
        with subprocess.Popen(command, stdin=stream, stdout=subprocess.PIPE) as child:
            try:
                digest = child.stdout.readline().split()
                if len(digest) != 2 or not HASH_PATTERN.fullmatch(digest[0]):
                    raise RuntimeError("invalid CLI hash or Docker failed to start")
                report["cli_sha256"] = digest[0].decode()
                for index, job in enumerate(jobs):
                    record = classify(*job, child.stdout.readline(), index)
                    status = record["status"]
                    counts[status] += 1
                    if len(examples[status]) < 5:
                        examples[status].append(record["path"] + ("#" + str(record["block"])
                                                if "block" in record else ""))
                    if status == "positive_execution_error":
                        errors[record.get("stderr_prefix", "")[:100]] += 1
                    details.write((json.dumps(record, ensure_ascii=False) + "\n").encode())
                    if (index + 1) % 500 == 0:
                        details.flush()
                        print(f"{index + 1}/{len(jobs)}", flush=True)
                if child.stdout.read(1) or child.wait(timeout=30) != 0:
                    raise RuntimeError("unexpected container termination or extra output")
            finally:
                if child.poll() is None:
                    subprocess.run(["docker", "rm", "-f", name], timeout=35, check=False)
                    child.kill()
    report.update(completed=utc(), processed=sum(counts.values()), outcomes=dict(counts),
                  status="observations_only" if counts["stdout_match"] == len(jobs) else "gaps",
                  results_sha256=sha(path.read_bytes()), examples=dict(examples),
                  common_execution_errors=errors.most_common(12))
    summary.write_text(json.dumps(report, indent=2, ensure_ascii=False) + "\n", encoding="utf-8")
    print(json.dumps(counts))
    return int(report["status"] == "gaps")


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--archive", type=Path, default=ROOT / "target/upstream/hive.tar.gz")
    parser.add_argument("--image", required=True, help="local Linux service image with /usr/local/bin/hive")
    parser.add_argument("--output", type=Path, required=True, help="new directory")
    parser.add_argument("--mode", choices=("files", "statements"), default="files")
    parser.add_argument("--pattern", default=".*", help="regex over pinned archive paths")
    parser.add_argument("--timeout", type=int, choices=range(1, 61), default=5, metavar="SECONDS")
    args = parser.parse_args()
    return run(args)


if __name__ == "__main__":
    raise SystemExit(main())
