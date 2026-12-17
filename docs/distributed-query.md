# Native shard aggregate coordinator

`tools/cluster-query.py` is a real coordinator and independently runnable worker
implementation in the Python standard library. Workers launch the native Rust
`hive` CLI in separate processes, using isolated catalogs and warehouses. The
coordinator uploads immutable physical TEXTFILE shards, schedules them across
workers, and merges their partial aggregates. It is separate from Hive's Tez and
LLAP engines; neither Tez nor LLAP is implemented by this tool.

The supported SQL subset is one table, `COUNT`, `SUM`, `MIN`, `MAX`, and `AVG`,
optional selected grouping columns, `WHERE`, and `GROUP BY`. `AVG` merges
`SUM` and non-NULL `COUNT`, so differently sized shards and NULLs are weighted
correctly. SQL outside this subset is rejected. There is no distributed join,
DISTINCT exchange, ORDER BY/LIMIT, arbitrary UDF execution, durable coordinator
recovery, speculative execution, or automatic node provisioning.

## Business data manifest

The dataset is independent of the performance fixtures. A manifest describes a
table and its actual input schema:

```json
{
  "format_version": 1,
  "table": "events",
  "columns": [
    {"name": "region", "type": "STRING"},
    {"name": "amount", "type": "BIGINT"},
    {"name": "active", "type": "BOOLEAN"}
  ],
  "directory": "data",
  "delimiter": "\t",
  "null_value": "\\N",
  "files": [{"path": "part-00000.tsv", "sha256": "optional SHA-256 of the original bytes"}]
}
```

Paths may be absolute; relative directory paths resolve against the manifest,
and relative file paths resolve against the directory. Omit `files` to include
all nonhidden regular files in the directory, excluding the manifest itself.
Omit the `sha256` property when an input hash is not pinned. Each original file's
actual hash is recorded in the report, and concurrent size/mtime changes or
pinned hash mismatches abort the snapshot. Inputs are read without modification.
The physical text format is one record per line, with one-character delimiters;
multiline CSV/JSON, ORC, and Parquet are not supported by this initial splitter.

Supported column types are BOOLEAN, TINYINT, SMALLINT, INT, BIGINT, FLOAT, DOUBLE,
and STRING. Identifiers use ASCII letters/digits/underscore. Aggregates preserve
NULL semantics. Tagged worker results distinguish SQL NULL from a string named
`NULL`; malformed or ambiguous output is rejected. Floating aggregation uses
the workers' floating partial sums; its rounding can differ from a serial scan,
as with other distributed floating aggregations. Integer overflow and nonfinite
floating results fail the whole query.

## Start a local cluster

```bash
python tools/cluster-query.py run \
  --dataset events.json \
  --sql "SELECT region, COUNT(*), SUM(amount), AVG(amount) FROM events WHERE active = TRUE GROUP BY region" \
  --cli target/release/hive --local-workers 3 \
  --shard-bytes 1048576 --retries 2 \
  --task-timeout-secs 30 --timeout-secs 120 \
  --output result.json
```

On Windows, use `target/release/hive.exe`. Local workers bind random loopback
ports and receive separate random bearer tokens stored in owned scratch files.
The report is created exclusively and replaced atomically as progress changes.
Only a fully successful query has `result_published: true` and a `rows` field.
Progress reports contain task identities and counts, never partial aggregate
values. A failed query returns a nonzero process exit code.

## Independently start workers on other machines

Create a random token file outside source control, distribute it securely, and
use a certificate whose SAN matches the hostname in the coordinator URL:

```bash
python tools/cluster-query.py worker \
  --listen 0.0.0.0:9443 --cli /opt/hive-rust/hive \
  --work-dir /var/tmp/hive-shards --token-file /run/secrets/worker-token \
  --tls-cert /run/certs/worker.pem --tls-key /run/certs/worker.key \
  --timeout-secs 30
```

Non-loopback listeners require TLS. Every HTTP operation requires its bearer
token. Add `--client-ca` to require mTLS as well. Tokens must contain 32..256
URL-safe random characters. Certificates and keys are ordinary PEM files.
The coordinator never disables certificate or hostname verification.

Worker configuration is a JSON list:

```json
[
  {
    "url": "https://worker-a.example:9443",
    "token_file": "/run/secrets/worker-a-token",
    "ca_file": "/run/certs/ca.pem"
  },
  {
    "url": "https://worker-b.example:9443",
    "token_file": "/run/secrets/worker-b-token",
    "ca_file": "/run/certs/ca.pem",
    "client_cert": "/run/certs/coordinator.pem",
    "client_key": "/run/certs/coordinator.key"
  }
]
```

Use `run --worker-config workers.json` instead of local workers. Configuration
file paths should be absolute. System certificate trust is used if `ca_file`
is omitted. Independently owned workers remain running after a query; local
workers and their CLI children are reclaimed by the coordinator. Input shards
are uploaded, so remote workers need neither the source filesystem nor shared
metastore access.

## Failure and resource boundaries

Each task binds its identity to SHA-256 hashes of the plan and input shard.
The coordinator accepts one successful completion for each shard and publishes
only after the exact shard set is complete. Network/process failures remove a
node from scheduling and retry its shard on a surviving node. Worker execution
timeouts also retry within the configured retry budget. Authentication,
SQL, malformed data, and resource errors fail the query rather than silently
returning fewer rows. Tasks are read-only against uploaded copies, so retries do
not repeat business writes. Successful shards are not counted twice.

Defaults and hard limits include at most 32 workers, 4096 shards, 8 MiB per shard,
1 GiB total input by default (configurable up to 8 GiB), 20000 output groups,
32 MiB retained coordinator group state, and a 4 MiB final result. Result and
error output are bounded. Both worker execution and coordinator query deadlines
are enforced; the coordinator deadline includes snapshotting, local worker
startup, scheduling, and merge. A separate process watchdog kills a native CLI
if its worker crashes or the task deadline expires. Cleanup has a bounded grace
period after the execution deadline. On coordinator failure, independently managed remote work remains
bounded by its worker task deadline; a durable cross-node cancellation or resume
protocol is not provided.

## Verification

```bash
python tools/cluster-e2e.py --cli target/debug/hive
```

The test starts three real workers on random ports, executes native SQL against
custom-schema data, checks exact integer/NULL/string results and weighted
averages, kills worker processes and verifies retries, then kills all remaining
nodes after partial progress and checks that no partial values are published.
It tests authorization, coordinator deadlines, an independently started TLS
worker, rejected untrusted certificates and hostname mismatches, atomic report
publication, and preservation of original source bytes. OpenSSL is required
only to generate an ephemeral test certificate. No company endpoint is used.
