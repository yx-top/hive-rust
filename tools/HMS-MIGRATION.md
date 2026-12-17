# HMS metadata migration

`hms-migrate.py` reads Apache Hive 4.2.1 HMS Thrift metadata, produces an offline
plan, creates missing Rust HMS metadata, and verifies every supported field. It
uses Python 3.9+ standard library and the adjacent `linux-e2e.py` BinaryProtocol
codec. It never submits SQL, modifies the source, copies files, drops objects,
alters existing objects, or deletes data.

The source implementation uses the current Hive 4.2.1 `get_table_req` API and
`GetTableResult`, not the removed legacy `get_table` method. Database, partition
listing, and partition-by-name APIs use their official field IDs. The target
uses the Rust HMS create/read APIs. PostgreSQL/MySQL direct database access is
not needed and is not implemented.

## Supported scope

- Explicitly selected databases, tables, and all their partitions up to an
  explicit per-table export limit. A limit overflow fails; it never silently
  truncates a migration.
- TEXTFILE/LazySimpleSerDe, ORC/OrcSerde, and Parquet/ParquetHiveSerDe, with
  matching canonical input/output classes.
- BOOLEAN, TINYINT, SMALLINT, INT, BIGINT, FLOAT, DOUBLE, STRING columns and
  partition keys, including column comments. Other types fail planning.
- Names, ownership metadata, timestamps, retention, table/database/partition
  properties, effective supported SerDe properties, partition values, and
  data locations.
- Local/file locations and `webhdfs://` data locations. `--location-map` can
  explicitly alias an HDFS location to a WebHDFS gateway representing the same
  data. URI credentials/query strings/fragments are rejected. The tool does not
  configure Hadoop credentials or test data accessibility.

Plans reject ACID, views, non-native/non-hive catalogs, temporary tables,
bucketing/sorting, skew/subdirectories, nonempty StorageDescriptor parameters,
nonempty privilege sets, custom SerDes, unsupported nonempty fields, and
partition-specific schema/format/SerDe changes. The exporter explicitly reads
`get_all_table_constraints` and rejects nonempty constraints. An HMS lacking
that API fails instead of assuming constraints are absent.

Column statistics, functions, roles/grants, connectors, resource plans,
transactions, notifications, and physical data migration are outside this
definition-migration scope. Statistics APIs are not exported. Nonempty inline
column statistics and unsupported capabilities in the returned objects are
rejected. This tool does not claim to clone an entire HMS database.

Some representations normalize during migration: absent/default fields,
`serialization.format=1`, file URIs versus absolute local paths, informational
SerDe names, and nonconflicting table/SerDe property maps. Server-generated table
IDs are not portable. These rules appear in the plan. Source wire objects remain
in the sealed snapshot, so their original representation can be inspected.

Rust managed tables cannot adopt an arbitrary existing data location. Managed
source tables therefore fail planning unless `--externalize-managed` is given.
That explicit option registers them as external tables, preserves their data
locations, and records each ownership change in the plan. It does not transfer
file ownership or provide managed-table deletion semantics.

Databases receive a location below `--target-root`; the root is interpreted on
the destination host, using lexical POSIX/Windows absolute-path rules rather
than resolving paths on the migration client. It must be a dedicated writable
root controlled by the operator, disjoint from all source directories. Database
roots with different managed/external locations cannot round-trip through the
current Rust model and fail planning. Check the destination root for symlinks
and mount aliases on that host; a remote Thrift client cannot inspect them.

## Reviewable workflow

Use isolated source fixtures and a dedicated empty destination first. Quiesce
source metadata changes during export and destination metadata changes during
apply/verify. Endpoint examples below describe operator-provided test services;
the tools do not discover or contact any other service.

```sh
python3 tools/hms-migrate.py export \
  --source-host 127.0.0.1 --source-port 19083 \
  --database migration_fixture --output snapshot.json

python3 tools/hms-migrate.py plan \
  --snapshot snapshot.json --target-root /isolated/rust-migration \
  --externalize-managed --output plan.json

# Inspect plan.json, including changes, external locations and all models.
python3 tools/hms-migrate.py apply \
  --target-host 127.0.0.1 --target-port 29083 \
  --plan plan.json --journal migration.jsonl

python3 tools/hms-migrate.py verify \
  --target-host 127.0.0.1 --target-port 29083 --plan plan.json
```

For an explicit location alias, add, for example:

```sh
--location-map hdfs://fixture-namenode/warehouse=webhdfs://fixture-gateway:9870/warehouse
```

`export` requires at least one `--database`; repeat it to select more. It reads
the selected metadata twice and requires identical snapshots. This detects
changes between reads but is not a transactional point-in-time HMS snapshot.
The default partition limit is 10,000 per table; `--partition-limit` accepts
1..32766. Responses/individual encoded objects are bounded at 1 MiB by the
independent codec. Larger exports fail explicitly and require a future paged
exporter or narrower selection, rather than accepting incomplete metadata.

All snapshot/plan outputs are exclusively created. Each has a canonical content
SHA-256 checked on load; these checks detect accidental corruption, not a
maliciously replaced document. Plan wire objects, semantic models, identities,
and object hashes must agree before apply.

The default transport is unframed BinaryProtocol/NOSASL. For certificate-based
TLS use the corresponding `--source-ca/--source-cert/--source-key` or
`--target-ca/--target-cert/--target-key` options. Hostname and CA verification stay
enabled; an administrative destination certificate is required for writes.
Private keys are loaded from files and are never placed in snapshots/plans or
reports. SASL/Kerberos source transport is not implemented by this utility.

## Idempotence and recovery

Apply preflights all existing objects before creating anything. A differing
existing object is a conflict, never an instruction to overwrite it. An exact
existing object is verified and reused. Missing parents are created before
their tables/partitions. Every created object is immediately read back and its
supported semantic projection must equal the plan.

The append-only JSONL journal binds to the plan checksum and fsyncs creation
intent and verified completion records. After interruption, rerun the same
`apply` command with the same plan and journal. It re-reads live objects instead
of trusting prior completion records. This also covers a successful create
whose response was lost. A partial final journal append is truncated only after
validating the plan header; malformed complete lines or another plan's journal
fail. A checksum/metadata mismatch requires investigation; the tool never
automatically rolls back by deleting objects or data.

Do not run concurrent apply processes against one destination or share a
journal between migrations. There is no distributed migration transaction or
rollback. A race after preflight can produce a conflict, in which case rerun
after removing the competing metadata writer.

## Isolated verification

```sh
python3 tools/hms-migrate-e2e.py --binary target/debug/hive-service
```

The test requires the already cached official IDLs and `thriftpy2`/`ply` in
`target/idl-client/python` (or the normal Python path). It validates the HMS
IDL's pinned SHA-256, constructs a Python server from the unchanged official
Hive 4.2.1 schema, and launches two independent Rust HMS binary snapshots with
isolated catalogs. It never runs cargo, installs packages, downloads resources,
or contacts a business endpoint.

Coverage includes TEXTFILE/ORC/Parquet, explicit managed-to-external conversion,
Unicode/slash partition values, full CLI export/plan/apply/verify, conflict
preflight, interrupted application, torn journal recovery, strict readback,
idempotent reapply with unchanged catalog bytes, negative unsupported-feature
cases, and hashes proving source data sentinels were not modified.

This source fixture exercises the actual official Thrift schema and API. It is
not an Apache Java HMS process. A real Apache HMS execution is a separate
deployment validation and is not claimed by the fixture report. Reports and
isolated artifacts are retained under `target/hms-migrate-e2e-*`.
