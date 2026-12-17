"""Run unchanged, pinned Apache Hive Java tests in a private Linux checkout.

Requires Python 3.12+, JDK 21 and Maven. Results describe upstream Java tests,
not compatibility of the Rust service. No test rewriting or Rust test substitution.
"""
import argparse
import hashlib
import json
import os
from pathlib import Path
try:
    import pwd
except ImportError:
    pwd = None  # Portable report summarization also works on Windows.
import re
import shutil
import signal
import subprocess
import sys
import tarfile
import tempfile
import time
import xml.etree.ElementTree as ET

COMMIT = "5399e73aade192795d867ae6be9c6423068024f6"
ARCHIVE_SHA256 = "7cb48ffc2f6d664e2956e7cad147512b172050890f0b1f9c908cc8ed7bc4654b"
NS = {"p": "http://maven.apache.org/POM/4.0.0"}


def digest(path):
    checksum = hashlib.sha256()
    with path.open("rb") as stream:
        for chunk in iter(lambda: stream.read(1024 * 1024), b""):
            checksum.update(chunk)
    return checksum.hexdigest()


def extract(archive, target):
    if digest(archive) != ARCHIVE_SHA256:
        raise ValueError("source archive SHA-256 differs from the pinned official commit archive")
    target.mkdir()
    with tarfile.open(archive, "r:gz") as source:
        members = source.getmembers()
        roots = {Path(item.name).parts[0] for item in members}
        if roots != {"hive-" + COMMIT}:
            raise ValueError("unexpected archive root")
        # Python's data filter rejects traversal, external links and special files.
        source.extractall(target, filter="data")
    return target / ("hive-" + COMMIT)


def inventory(source):
    poms = []
    for path in sorted(source.rglob("pom.xml")):
        xml = ET.parse(path).getroot()
        poms.append({"path": str(path.relative_to(source)),
                     "artifact": xml.findtext("p:artifactId", namespaces=NS),
                     "modules": [item.text for item in xml.findall("p:modules/p:module", NS)],
                     "profiles": [item.text for item in xml.findall("p:profiles/p:profile/p:id", NS)]})
    return {"poms": poms, "java_test_source_files": sum(1 for _ in source.rglob("Test*.java")),
            "ci_files": ["Jenkinsfile", ".github/workflows/build.yml"],
            "compiler_java": "21", "itests_activation": "-Pitests"}


def collect(source):
    reports, failures, bad = [], [], []
    total = dict(tests=0, failures=0, errors=0, skipped=0)
    for parent in ("surefire-reports", "failsafe-reports"):
        for path in sorted(source.rglob("TEST-*.xml")):
            if path.parent.name != parent:
                continue
            try:
                xml = ET.parse(path).getroot()
                suites = [xml] if xml.tag == "testsuite" else xml.findall("testsuite")
                counts = {key: sum(int(item.get(key, "0")) for item in suites) for key in total}
                for key in total:
                    total[key] += counts[key]
                reports.append({"path": str(path.relative_to(source)), "sha256": digest(path), **counts})
                for suite in suites:
                    for case in suite.findall("testcase"):
                        for kind in ("failure", "error"):
                            failure = case.find(kind)
                            if failure is not None:
                                failures.append({"class": case.get("classname"), "test": case.get("name"),
                                                 "kind": kind, "message": failure.get("message", "")[:2000]})
            except (ET.ParseError, ValueError) as error:
                bad.append({"path": str(path.relative_to(source)), "error": str(error)})
    return {"totals": total, "xml_reports": reports, "failed_testcases": failures,
            "unreadable_reports": bad}


def version(argv, env):
    result = subprocess.run(argv, env=env, stdout=subprocess.PIPE, stderr=subprocess.STDOUT, text=True, timeout=30)
    if result.returncode:
        raise RuntimeError("runtime version check failed: " + result.stdout[-3000:])
    return result.stdout.strip()


def reactor_lines(log_text):
    return [line for line in log_text.splitlines()
            if re.search(r'^\[INFO\] .+\s(?:SUCCESS|FAILURE|SKIPPED)(?: \[[^]]+\])?$', line)
            and not line.startswith("[INFO] BUILD ")]


def summarize(argv):
    parser = argparse.ArgumentParser(description="Publish portable upstream Java execution evidence; no logs or credentials")
    parser.add_argument("reports", nargs="+", type=Path)
    parser.add_argument("--output", required=True, type=Path)
    args = parser.parse_args(argv)
    result = {"schema": 1, "upstream_commit": COMMIT, "archive_sha256": ARCHIVE_SHA256,
              "rust_compatibility_proven": False, "default_reactor_pass_established": False,
              "itests_reactor_pass_established": False, "runs": []}
    for path in args.reports:
        report = json.loads(path.read_text())
        if report.get("upstream_commit") != COMMIT or report.get("archive_sha256") != ARCHIVE_SHA256:
            raise ValueError("report belongs to another source version")
        keys = ("status", "mode", "java_version", "maven_version", "exit_code", "totals", "seconds",
                "resource_limits", "runner_sha256", "maven_log_sha256", "xml_reports", "unexecuted_scopes",
                "test_selector", "qfile_selector", "selected_driver_executed", "reactor_summary", "resume_from")
        run = {key: report[key] for key in keys if key in report}
        run["name"] = path.parent.name
        run["retained_report"] = "target/upstream-java/" + path.parent.name + "/report.json"
        if report.get("status") not in ("passed", "inventory_only"):
            tail = report.get("maven_tail", "")
            run["failure_stage"] = ("official Java testcase failure" if report.get("failed_testcases") else
                                    "Maven core extension resolution before Java tests"
                                    if "Extension com.gradle:develocity-maven-extension" in tail
                                    else "Maven run incomplete; inspect retained log for exact build/test failure")
            run.setdefault("unexecuted_scopes", []).append("requested run incomplete; unexecuted downstream tests remain unverified")
        run["failed_testcases"] = [{key: case.get(key) for key in ("class", "test", "kind")}
                                   for case in report.get("failed_testcases", [])]
        log = path.parent / "maven.log"
        if log.is_file() and digest(log) == report.get("maven_log_sha256"):
            run["reactor_summary"] = reactor_lines(log.read_text(errors="replace"))
            run["reactor_module_statuses"] = {status.lower(): sum(bool(re.search(r'\s' + status + r'(?: \[[^]]+\])?$', line))
                                                                 for line in run["reactor_summary"])
                                               for status in ("SUCCESS", "FAILURE", "SKIPPED")}
        # Remove private filesystem paths while retaining exact runtime versions.
        for key in ("java_version", "maven_version"):
            if key in run:
                run[key] = "\n".join(line for line in run[key].splitlines()
                                     if not line.startswith("NOTE: Picked up ")
                                     and not any(term in line.lower() for term in ("maven home:", "runtime:", "java home:")))
        result["runs"].append(run)
        if report.get("status") == "passed" and not report.get("test_selector") and not report.get("resume_from"):
            if report.get("mode") in ("reactor", "itests", "jenkins"):
                result["default_reactor_pass_established"] = True
            if report.get("mode") in ("itests", "jenkins"):
                result["itests_reactor_pass_established"] = True
    repeated = {}
    for run in result["runs"]:
        for case in run["failed_testcases"]:
            repeated.setdefault((case["class"], case["test"]), set()).add(run["name"])
    result["reproduced_test_failures"] = [{"class": key[0], "test": key[1], "runs": sorted(names)}
                                          for key, names in sorted(repeated.items()) if len(names) > 1]
    args.output.parent.mkdir(parents=True, exist_ok=True)
    temporary = args.output.with_suffix(args.output.suffix + ".tmp")
    temporary.write_text(json.dumps(result, indent=2) + "\n")
    os.replace(temporary, args.output)
    print(json.dumps({"summary": str(args.output), "runs": len(result["runs"])}, indent=2))
    return 0


def main():
    p = argparse.ArgumentParser(description=__doc__)
    p.add_argument("--archive", type=Path, required=True)
    p.add_argument("--output", type=Path, required=True, help="new directory for log, JSON and XML reports")
    p.add_argument("--work-root", type=Path, default=Path("/tmp"))
    p.add_argument("--java-home", type=Path, required=True)
    p.add_argument("--maven", type=Path, required=True)
    p.add_argument("--mode", choices=("inventory", "module", "reactor", "itests", "qtest", "jenkins"), default="module")
    p.add_argument("--modules", default="storage-api", help="comma-separated relative Maven module paths")
    p.add_argument("--test", help="Surefire class/method selector; never implied to run all tests")
    p.add_argument("--qfile", help="official qtest file selector; requires --mode qtest")
    p.add_argument("--driver", default="TestMiniLlapLocalCliDriver")
    p.add_argument("--qtest-module", default="itests/qtest")
    p.add_argument("--timeout", type=int, default=1800)
    p.add_argument("--cpus", type=int, choices=range(1, 5), default=2)
    p.add_argument("--maven-heap-mb", type=int, default=2048)
    p.add_argument("--repository", type=Path, help="optional dedicated dependency cache, never ~/.m2")
    p.add_argument("--offline", action="store_true")
    p.add_argument("--resume-from", help="Maven reactor resume selector, e.g. :hive-common; use the same dedicated repository")
    p.add_argument("--keep-work", action="store_true")
    args = p.parse_args()
    if not sys.platform.startswith("linux") or sys.version_info < (3, 12):
        p.error("requires Linux and Python 3.12+; use WSL on Windows")
    if args.timeout < 1 or not 256 <= args.maven_heap_mb <= 4096:
        p.error("timeout must be positive; Maven heap must be 256–4096 MiB")
    if any(char.isspace() for char in str(args.work_root.resolve())):
        p.error("work root must not contain whitespace (Maven JVM option parsing)")
    if args.qfile and args.mode != "qtest":
        p.error("--qfile requires --mode qtest")
    args.output = args.output.resolve()
    args.output.mkdir(parents=True, exist_ok=False)
    args.work_root.mkdir(parents=True, exist_ok=True)
    work = Path(tempfile.mkdtemp(prefix="hive-official-java-", dir=args.work_root))
    work.chmod(0o700)
    report = {"status": "running", "upstream_commit": COMMIT, "archive_sha256": ARCHIVE_SHA256,
              "mode": args.mode, "rust_compatibility_test": False, "source_modified": False,
              "work": str(work), "test_selector": args.test, "qfile_selector": args.qfile,
              "resume_from": args.resume_from, "unexecuted_scopes": []}
    report["runner_sha256"] = digest(Path(__file__))
    shutil.copy2(__file__, args.output / "runner.py")
    process = None
    exit_code = 1
    start = time.monotonic()
    try:
        source = extract(args.archive.resolve(strict=True), work / "source")
        report["inventory"] = inventory(source)
        # Do not inherit cloud/Kerberos/database credentials, service endpoints,
        # build-scan keys, Java flags or workstation Hive/Hadoop configuration.
        permitted = {"PATH", "LANG", "LC_ALL", "LC_CTYPE", "HTTP_PROXY", "HTTPS_PROXY", "NO_PROXY",
                     "http_proxy", "https_proxy", "no_proxy", "SSL_CERT_FILE", "SSL_CERT_DIR"}
        env = {key: value for key, value in os.environ.items() if key in permitted}
        java_home = args.java_home.resolve(strict=True)
        maven = args.maven.resolve(strict=True)
        private_home = work / "home"
        private_home.mkdir()
        private_tmp = work / "tmp"
        private_tmp.mkdir()
        env.update(JAVA_HOME=str(java_home), HOME=str(private_home),
                   PATH=str(java_home / "bin") + ":" + env.get("PATH", ""),
                   MAVEN_SKIP_RC="true", TZ="US/Pacific", TMPDIR=str(private_tmp),
                   USER=pwd.getpwuid(os.getuid()).pw_name)
        # Java child JVMs inherit the processor bound, while Surefire keeps the
        # upstream module's heap and required --add-opens configuration.
        env["JDK_JAVA_OPTIONS"] = f"-XX:ActiveProcessorCount={args.cpus} -Djava.io.tmpdir={private_tmp}"
        env["MAVEN_OPTS"] = (f"-Xmx{args.maven_heap_mb}m -XX:ActiveProcessorCount={args.cpus} "
                             f"-Duser.home={private_home}")
        report["java_version"] = version([str(java_home / "bin/java"), "-version"], env)
        if not re.search(r'version "21[.\"]', report["java_version"]):
            raise ValueError("pinned Hive compiler requires JDK 21")
        report["maven_version"] = version([str(maven), "--version"], env)
        repository = args.repository.resolve() if args.repository else work / "repository"
        repository.mkdir(parents=True, exist_ok=True)
        # Ignore machine/user Maven mirrors, credentials, extensions and profiles.
        settings = work / "settings.xml"
        settings.write_text('<settings xmlns="http://maven.apache.org/SETTINGS/1.2.0"/>')
        command = [str(maven), "-B", "-e", "-ntp", "-T", "1", "-s", str(settings), "-gs", str(settings),
                   "-Dmaven.repo.local=" + str(repository), "-DforkCount=1", "-Dstyle.color=never",
                   "-Dscan=false", "-Ddevelocity.scan.uploadInBackground=false"]
        if args.offline:
            command.append("-o")
        modules = args.modules.split(",")
        for module in modules:
            if not module or Path(module).is_absolute() or ".." in Path(module).parts:
                raise ValueError("module selectors must be relative paths")
            if not (source / module / "pom.xml").is_file():
                raise ValueError("module pom missing: " + module)
        if args.mode == "module":
            command += ["-pl", args.modules, "-am"]
            report["unexecuted_scopes"] = ["remaining reactor modules", "itests profile"]
        elif args.mode == "reactor":
            report["unexecuted_scopes"] = ["itests profile"]
        elif args.mode == "itests":
            command += ["-Pitests"]
        elif args.mode == "jenkins":
            command += ["-Pitests,qsplits,dist,errorProne"]
            report["jenkins_difference"] = "unsharded install with tests; not Jenkins bucket replay, settings or Docker image"
            # Official qsplits invokes git grep. A commit archive has no index;
            # provide an isolated index of the verified unchanged files without
            # writing .git into the source or fabricating an upstream commit.
            gitdir = work / "source-index.git"
            env.update(GIT_DIR=str(gitdir), GIT_WORK_TREE=str(source))
            subprocess.run(["git", "init", "--bare", str(gitdir)], env=env, check=True,
                           stdout=subprocess.PIPE, stderr=subprocess.PIPE)
            subprocess.run(["git", "add", "--all"], cwd=source, env=env, check=True,
                           stdout=subprocess.PIPE, stderr=subprocess.PIPE)
            report["qsplits_git_index"] = "private external index; no fabricated commit"
        elif args.mode == "qtest":
            if Path(args.qtest_module).is_absolute() or ".." in Path(args.qtest_module).parts or not (source / args.qtest_module / "pom.xml").is_file():
                raise ValueError("qtest module must name an existing relative module")
            command += ["-Pitests", "-pl", args.qtest_module, "-am", "-Dtest=" + args.driver,
                        "-Dsurefire.failIfNoSpecifiedTests=false"]
            if args.qfile:
                command += ["-Dqfile=" + args.qfile]
            report["unexecuted_scopes"] = ["other qtest drivers", "other integration test modules"]
        if args.test:
            if args.mode == "qtest":
                raise ValueError("use --driver for qtest, not --test")
            command.append("-Dtest=" + args.test)
            report["unexecuted_scopes"].append("tests outside explicit class/method selector")
        if args.resume_from:
            command += ["--resume-from", args.resume_from]
            report["unexecuted_scopes"].append("reactor modules preceding resume point were not rerun in this invocation")
        # install provides test-jars to downstream integration modules; unlike CI
        # build-only commands, skipTests/failure.ignore are deliberately absent.
        command += ["install"]
        report["command"] = command
        report["resource_limits"] = {"maven_threads": 1, "surefire_fork_count": 1,
                                      "java_active_processors": args.cpus,
                                      "maven_heap_mb": args.maven_heap_mb, "timeout_seconds": args.timeout,
                                      "test_heap": "unchanged upstream POM; storage-api uses 3 GiB"}
        if args.mode == "inventory":
            report["status"] = "inventory_only"
            report["unexecuted_scopes"] = ["all Java tests"]
            exit_code = 0
        else:
            log = args.output / "maven.log"
            allowed = sorted(os.sched_getaffinity(0))[:args.cpus]
            def child_limits():
                os.sched_setaffinity(0, allowed)
                os.nice(10)
            with log.open("xb") as output:
                process = subprocess.Popen(command, cwd=source, env=env, stdout=output, stderr=subprocess.STDOUT,
                                           start_new_session=True, preexec_fn=child_limits)
                try:
                    code = process.wait(timeout=args.timeout)
                except (subprocess.TimeoutExpired, KeyboardInterrupt) as error:
                    report["status"] = "timed_out" if isinstance(error, subprocess.TimeoutExpired) else "interrupted"
                    os.killpg(process.pid, signal.SIGTERM)
                    try:
                        process.wait(timeout=10)
                    except subprocess.TimeoutExpired:
                        os.killpg(process.pid, signal.SIGKILL)
                        process.wait()
                    code = process.returncode
                finally:
                    # Some tests spawn local mini-service descendants. Reap the
                    # owned process group even if Maven itself already exited.
                    try:
                        os.killpg(process.pid, signal.SIGTERM)
                    except ProcessLookupError:
                        pass
            report["exit_code"] = code
            summary = collect(source)
            report.update(summary)
            driver_ran = True
            if args.mode == "qtest":
                driver_suites = [item for item in summary["xml_reports"]
                                 if Path(item["path"]).name.endswith("." + args.driver + ".xml")
                                 or Path(item["path"]).name == "TEST-" + args.driver + ".xml"]
                driver_ran = sum(item["tests"] - item["skipped"] for item in driver_suites) > 0
                report["selected_driver_executed"] = driver_ran
            report["maven_log_sha256"] = digest(log)
            resolution_errors = []
            for path in repository.rglob("*.lastUpdated"):
                for line in path.read_text(errors="replace").splitlines():
                    if ".error=" in line and not line.endswith(".error="):
                        resolution_errors.append({"path": str(path.relative_to(repository)), "error": line[:3000]})
            report["dependency_resolution_errors"] = resolution_errors[:100]
            log_text = log.read_text(errors="replace")
            report["maven_tail"] = log_text[-12000:]
            report["reactor_summary"] = reactor_lines(log_text)
            report["reactor_progress"] = [line for line in log_text.splitlines()
                                           if re.search(r'Building .*\[\d+/\d+\]', line)]
            for item in summary["xml_reports"]:
                dest = args.output / "xml" / item["path"]
                dest.parent.mkdir(parents=True, exist_ok=True)
                shutil.copy2(source / item["path"], dest)
            if report["status"] == "running":
                report["status"] = ("passed" if code == 0 and summary["totals"]["tests"] > summary["totals"]["skipped"]
                                    and summary["totals"]["failures"] == summary["totals"]["errors"] == 0
                                    and not summary["unreadable_reports"] and driver_ran else "failed")
            exit_code = 0 if report["status"] == "passed" else 1
            if exit_code:
                report["unexecuted_scopes"].append("requested Maven run did not complete successfully; remaining tests unverified")
    except Exception as error:
        report.update(status="failed", error=str(error))
    finally:
        report["seconds"] = round(time.monotonic() - start, 3)
        report["work_retained"] = args.keep_work
        (args.output / "report.json").write_text(json.dumps(report, indent=2) + "\n")
        if not args.keep_work:
            shutil.rmtree(work)
    print(json.dumps({"status": report["status"], "report": str(args.output / "report.json"),
                      "totals": report.get("totals"), "error": report.get("error")}, indent=2))
    return exit_code


if __name__ == "__main__":
    sys.exit(summarize(sys.argv[2:]) if sys.argv[1:2] == ["summarize"] else main())
