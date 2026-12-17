# Existing Hive HS2 delegation and concurrent load checks

## Tez and LLAP through an existing Apache Hive service

`tools/hs2-delegate.py` submits a query to an existing HiveServer2 endpoint. It
does not implement Tez, LLAP daemons, DAG scheduling, or a replacement Hive
execution engine. No local query fallback exists. A connection, authentication,
setting, readback, or query failure produces a failed report and nonzero exit.

```bash
python tools/hs2-delegate.py \
  --host hive.example --port 10000 --username analyst \
  --database analytics --engine tez \
  --ca /run/certs/hive-ca.pem \
  --sql "SELECT region, COUNT(*) FROM events GROUP BY region" \
  --timeout-secs 120 --output delegated-tez.json
```

TLS certificate and hostname verification is enabled by default. System trust
is used unless `--ca` is supplied. `--client-cert` and `--client-key` support
mTLS endpoints or gateways. `--allow-loopback-plaintext` is restricted to local
tests and cannot carry LDAP credentials or connect to a remote hostname.

Default authentication is NOSASL: its username is informational, so use server
access policy and mTLS where appropriate. `--auth LDAP` reads its password from
`HIVE_HS2_PASSWORD`, or the variable named by `--password-env`; no argv password
is accepted. `--auth KERBEROS` uses the configured SASL/GSSAPI credential
environment with service name `hive`. SASL modes require `thrift_sasl` and the
corresponding SASL dependencies. These authentication adapters were not tested
against company infrastructure. No company endpoint was contacted.

Before the user query, `--engine tez` sets and independently reads back:

```text
hive.execution.engine=tez
hive.llap.execution.mode=none
```

`--engine llap` sets the execution engine to `tez` and LLAP mode to `all`, and
verifies both values. Mismatched, missing, duplicate, or unsupported readbacks
fail before the user query. `--engine default` leaves server settings untouched.
Reports include backend DBMS identity, verified settings, typed result cells,
execute/fetch timings, and explicit `fallback_performed: false`.

Settings do not prove that a query launched a Tez DAG or used LLAP daemons; Hive
can optimize queries into fetch tasks. Every report therefore has
`engine_runtime_verified: false`. Actual runtime verification requires server
Tez/LLAP counters or logs. The client accepts one query and conservatively
rejects write keywords; server authorization remains necessary for UDF effects.
Results are bounded at 10000 rows and approximately 4 MiB of encoded cells.
The timeout applies to each initialization/query and fetch phase, rather than
the entire multi-step workflow.

The client uses PyHive and Apache Thrift, preferring dependencies already in
`target/clients`. Local validation:

```bash
python tools/hs2-delegate-e2e.py --service target/debug/hive-service
```

This exercises real Rust HS2 queries behind an ephemeral TLS proxy, query
timings, trust and hostname rejection, unsupported engine settings, and errors
without fallback. A separate SET/readback control fixture covers Tez/LLAP
configuration parsing and executes no DAG. No local Apache Hive + Tez/LLAP
runtime was available: actual Tez DAG/LLAP scheduling remains an explicit gap.

## Concurrent reads, writes, and session isolation

```bash
python tools/hs2-load.py \
  --service target/debug/hive-service \
  --concurrency 32 64 --writers 8 --rounds 3 \
  --output load-report.json
```

Each level receives a separate temporary service, random loopback port, catalog,
warehouse, and random test databases. Admission allows the requested clients
plus an administrator. Writers insert unique rows into a shared table while
all sessions read aggregate snapshots and verify their own database sentinel.
Writers also check their acknowledged writes. Final validation checks count,
sum, distinct IDs, and every `(id, writer)` row. Owned tables/databases are
dropped after clients finish, and the temporary service is stopped.

`--host` and `--port` explicitly select an existing service; generated test
namespaces are still isolated. Remote services require `--tls`; CA and optional
mTLS certificate options are available. This workload creates and drops owned
objects, so use an authorized test account. The load client currently uses
NOSASL; the delegation client separately provides SASL adapters.

Reports contain failures, exact data verification, completed operation counts,
latency p50/p95/p99/max, throughput, namespace, and cleanup status. Setup, final
checks, and cleanup are excluded from per-client operation latencies. Limits are
256 concurrent clients, 100 rounds, and 10000 inserted rows for exact validation.

Local 32- and 64-client runs passed with zero failed clients: 240 and 432 measured
operations, respectively. Both retained exactly 24 unique inserted rows with ID
sum 300. These are short checks on a local debug build, small data, and an
uncontrolled shared machine. They exercise correctness and contention; they do
not establish production capacity, sustained-load stability, or comparative
Tez/LLAP performance.
