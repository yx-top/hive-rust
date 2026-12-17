# Pinned Apache Hive Java test execution

`tools/upstream-java.py` runs the unchanged Apache Hive **4.2.1 Java source** at
commit `5399e73aade192795d867ae6be9c6423068024f6`. This is an upstream execution
channel, not evidence that those Java tests pass against the Rust service. It
does not rewrite Java tests, replace expected output, or treat the Rust test
suite as an upstream test result.

## Source and environment

The runner requires Linux, Python 3.12+, **JDK 21**, and Maven. On Windows use WSL.
It verifies the exact GitHub commit archive SHA-256
`7cb48ffc2f6d664e2956e7cad147512b172050890f0b1f9c908cc8ed7bc4654b`, then extracts a
new private checkout per invocation. The supplied archive and shared upstream
checkout remain read-only inputs. Obtain the archive from:

```
https://github.com/apache/hive/archive/5399e73aade192795d867ae6be9c6423068024f6.tar.gz
```

The root and storage-api POMs set compiler source/target to 21. The pinned
`.github/workflows/build.yml` installs JDK 21 and runs
`mvn clean install -DskipTests -Pitests`, which is a build without tests.
The pinned `Jenkinsfile` also selects Java 21, activates
`itests,qsplits,dist,errorProne`, builds with `install -Dtest=noMatches`, then
splits test execution into 22 buckets using inclusion files and direct
Surefire execution after setup goals. `qsplits` calls `git grep`; because a
commit archive has no Git index, the runner's Jenkins mode creates an external
private index of the verified source files. It creates no fabricated commit and
does not change source files. Ordinary qtest mode deliberately omits `qsplits`
and starts from a fresh checkout, avoiding stale generated split classes that
can make the unsplit driver's parameter list empty. Jenkins uses a dedicated development
image, settings/mirror, and up to 12 GiB per executor. A local Maven run does not
reproduce that complete CI infrastructure.

Use an existing trusted Linux JDK/Maven installation or privately unpack verified
distribution archives. This workspace acceptance used Ubuntu 24 OpenJDK
`21.0.13.1+2-1~24.04.1` debs and Apache Maven 3.9.11, without system installation.
Deb package SHA-256 values were checked against `apt-cache show`; the Maven
archive SHA-512 was checked against Maven Central's published checksum.
Private runtime download metadata is `/tmp/hive-java-runtime/provenance.json`.
The JDK and Maven paths in examples are local prerequisites, not bundled tools.

When privately unpacking Ubuntu JDK packages, relocate their `/etc/java-21-openjdk`
configuration symlinks into the private extracted tree. Its default `cacerts`
symlink may point at an absent system Java truststore. Populate a private
truststore with the host's **public CA certificates**, without changing the
system truststore. An empty truststore causes Maven's
`InvalidAlgorithmParameterException: the trustAnchors parameter must be non-empty`.

Maven requires dependency-network access or a fully populated dedicated local
repository. Some integration tests need native Hadoop binaries, databases,
mini-clusters, Tez/LLAP, Kerberos, cloud services or Docker; enabling the profile
does not provision those prerequisites. The runner never starts a remote server,
installs system packages, or requests privileged containers. Tests themselves can
start local services; run the complete suite on a dedicated test machine with
appropriate network isolation if those modules are needed.

## Reproducible commands

From the `hive-rust` root in Linux/WSL, with the archive already present:

```sh
JDK=/tmp/hive-java-runtime/jdk-root/usr/lib/jvm/java-21-openjdk-amd64
MVN=/tmp/hive-java-runtime/apache-maven-3.9.11/bin/mvn
python3 tools/upstream-java.py \
  --archive target/upstream/hive.tar.gz \
  --java-home "$JDK" --maven "$MVN" \
  --mode module --modules storage-api \
  --repository /tmp/hive-java-repository \
  --output target/upstream-java/storage-api-new
```

Each `--output` must be a new directory. The report contains exact Maven argv,
runtime versions, source identity, executed/skipped/failed test totals,
Surefire/Failsafe XML SHA-256 values, failing testcase names, reactor summary,
log tail and unexecuted scopes. Full `maven.log` and XML files are retained beside
`report.json`. A nonzero Maven exit, timeout, malformed report, zero executed
tests, or a qtest driver with no executed test cannot be reported as passed.
An upstream skip is counted separately; it is never silently converted to a pass.

Publish compact evidence without private temporary paths or full logs:

```sh
python3 tools/upstream-java.py summarize \
  target/upstream-java/storage-api-03/report.json \
  target/upstream-java/itests-01/report.json \
  --output compat/4.2.1/upstream/java-execution.json
```

The summary preserves runtime versions, scope, totals, failure stage, skipped or
unfinished scopes, log hashes and every Surefire/Failsafe XML hash. Later runs
also retain an exact copy/hash of the runner used. Include all relevant reports
when regenerating the summary; it does not infer aggregate full-suite success
from partial runs.

Use the same arguments with these modes:

| Mode | Maven selection | What it requests |
| --- | --- | --- |
| `inventory` | no build | Every discovered POM, ordinary modules/profiles and Java test-source count |
| `module --modules storage-api,classification` | `-pl … -am install` | Selected modules and their reactor prerequisites |
| `reactor` | `install` | Entire default Maven reactor, without the optional itests profile |
| `itests` | `-Pitests install` | Entire reactor plus all modules activated by itests |
| `jenkins` | `-Pitests,qsplits,dist,errorProne install` | Jenkins profile set in a single local run; not Jenkins image/settings/bucket replay |
| `qtest --driver TestMiniLlapLocalCliDriver --qfile sample.q` | `-Pitests -pl itests/qtest -am -Dtest=… -Dqfile=… install` | One official generated/parameterized driver and optional qfile filter |

For example, the full official reactor plus integration modules:

```sh
python3 tools/upstream-java.py \
  --archive target/upstream/hive.tar.gz \
  --java-home "$JDK" --maven "$MVN" \
  --mode itests --timeout 43200 \
  --repository /tmp/hive-java-repository \
  --output target/upstream-java/itests-new
```

`--test ClassName` narrows module/reactor/itests execution and is recorded as a
partial selection. Qtest uses `--driver` instead. `--qtest-module` selects a
different official module, for example `itests/qtest-iceberg`; choose a driver
actually defined by that module. The driver/qfile mapping must come from pinned
`CliConfigs`, `testconfiguration.properties` and the module POM, rather than
assuming every `.q` belongs to `TestCliDriver`. The root Surefire POM forwards
`qfile`/`qfile_regex`; integration test sources and drivers live in the itests
modules. Qtest permits no-match prerequisite modules using
`surefire.failIfNoSpecifiedTests=false`, then independently requires a report
from the selected driver with at least one non-skipped testcase.

Use `python tools/upstream-drivers.py select
ql/src/test/queries/clientpositive/union22.q` to inspect the pinned default
membership before choosing `--driver`. The mapping tool preserves multiple
valid entries and unassigned cases; passing `-Dqfile` forcibly can bypass a
driver's normal include/exclude lists and is not evidence of correct default
coverage.

The default timeout is 1800 seconds. `--cpus` defaults to 2 (maximum 4), Maven
uses `-T 1`, and Surefire uses one fork. CPU affinity and low process priority
are inherited by child JVMs; `ActiveProcessorCount` also limits Java's reported
CPU count. Maven heap defaults to 2 GiB; module test JVM heap remains upstream
(storage-api specifies 3 GiB). These controls limit contention, but are not a
container memory limit. Use a sufficiently provisioned dedicated runner for
the complete integration suite. `--keep-work` preserves the checkout for
diagnosis; otherwise temporary source/home/repository are cleaned on exit.
`--repository` can preserve a dedicated dependency cache between runs, and
`--offline` requires that cache to be complete.

After a concrete reactor failure, preserve its report and dedicated repository.
Retry with a new output directory, the same `--repository`, and Maven's
`--resume-from :artifact-id` (taken from the failed reactor entry). Earlier
successful `install` steps already placed required artifacts/test-jars in that
repository. Each retry still extracts a pristine source tree; generated split
classes or stale Surefire XML cannot contaminate new test counts. Its report
explicitly marks preceding reactor modules as not rerun. Assess the original
and resumed reports together; a successful resumed suffix alone does not prove
that every upstream module passed.

The runner uses private home and Maven settings, ignores user/system Maven
settings, clears ambient Java/Maven flags and Hive/Hadoop configuration paths,
and removes Develocity access-key variables. Build-scan publishing is disabled;
the pinned source extensions remain in place. It never enables `skipTests`,
test failure ignoring, or overwriting qtest expected output.

## Actual local execution evidence

Execution results are recorded below. Failure before
Java test execution is an environment/build failure with zero tests, not a
passing test batch. Full reactor/integration completion must be assessed from
the corresponding report and must not be inferred from a smaller module run.

- `target/upstream-java/storage-api-01/report.json`: actual Maven attempt,
  **failed before tests**, zero tests. The privately unpacked JDK initially had
  an empty/missing Java truststore; Maven could not resolve its pinned
  Develocity extension. The dedicated repository's `.lastUpdated` file
  recorded `trustAnchors parameter must be non-empty`. The private runtime
  truststore was repaired before subsequent attempts. The second attempt
  (`storage-api-02`) also failed with zero tests because its initial PKCS12
  truststore required a password to expose certificates. Recreating that private
  truststore as JKS resolved HTTPS (a direct Java HTTPS probe read the official
  extension POM successfully).
- `target/upstream-java/storage-api-03/report.json`: **passed**. The complete
  unmodified `storage-api` module compiled and ran **210 Java tests, 0 failures,
  0 errors, 0 skipped**, followed by successful Maven `install` (BUILD SUCCESS).
  Surefire XML and the complete Maven log are retained. Maven reported 6 minutes
  15 seconds, including cold dependency downloads; this is not a performance
  benchmark. The remaining default reactor and integration modules were not
  covered by this module result.
- `target/upstream-java/itests-01/report.json`: the genuine `-Pitests install`
  reactor requested 78 projects and **failed naturally at project 8**, before
  its configured deadline. Seven projects succeeded, one failed and 70 downstream
  projects were skipped by Maven. Across completed Surefire XML there were
  **301 tests, 1 failure, 0 errors and 2 skipped**. The single failure was
  `org.apache.hadoop.hive.metastore.utils.RetryTest.testRetryFailureWithDelayMoreThanTimeout`,
  at original `RetryTest.java:119`: the test asserts wall-clock elapsed time is
  at least 180000 ms. Its cause has not been established; the upstream test and
  assertion are preserved. This is a Java test failure, not a dependency
  resolution failure or a passing integration suite. The two skipped cases are
  upstream metrics tests. All remaining integration modules, including the
  official qtest drivers, remain unverified by this run.
- `target/upstream-java/itests-02/report.json`: a second pristine checkout,
  the same verified JDK/Maven and dedicated dependency repository, with
  `--resume-from :hive-standalone-metastore-common --timeout 43200`, reproduced
  the **same original timing assertion failure**. The resumed module ran
  **77 tests, 1 failure, 0 errors and 2 skipped**; its 14 XML reports are retained.
  The resumed reactor has one failed project and 70 downstream skipped projects.
  It failed naturally in approximately 6 minutes 16 seconds of Maven execution,
  rather than reaching its deadline. Earlier seven successful projects were not
  rerun. No assertion, input, expected result or upstream source was changed or
  skipped to bypass this blocker. Both failures are preserved in the portable
  `compat/4.2.1/upstream/java-execution.json` evidence. Full default reactor,
  itests and qtest success remains **not established**. Retrying a further suffix
  while omitting the failing module would not establish an all-tests pass.
