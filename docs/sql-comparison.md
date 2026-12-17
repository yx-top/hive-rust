# Strict SQL comparison

`tools/compare-sql.py` requires identical values and PyHive column type codes
for successful statements. Numeric row encoding normalizes numeric widths, but
the separate type check still fails INT/BIGINT, NULL/STRING and similar
metadata differences. Unordered results use multisets, including duplicate
counts; ordered results must preserve order. There is no type-difference waiver.

Negative cases require each endpoint to produce its own expected SQL category:
parse error, unknown column, or unknown function. An unrelated SQL error,
transport error, connection failure or timeout cannot satisfy a negative case.
SQLState must also be present and identical. Historical Hive errors
use 42000 and Rust errors use HY000, so these three negative cases fail strict
review even though their categories agree.

Offline review does not connect to either service or require PyHive:

```powershell
python tools/compare-sql.py --review compat/4.2.1/sql-comparison.json --output target/sql-strict-review.json
```

It preserves the original report and recomputes all verdicts from saved evidence.
The historical 33/33 report becomes 26/33: `null`, `division`,
`coalesce`, and `numeric_functions` fail type equality; the three negative cases fail SQLState equality. No rows differ.
Offline review cannot reverify historical files or rerun the server.

Replay only the local Rust endpoint against saved original Hive outcomes:

```powershell
python tools/compare-sql.py --reference compat/4.2.1/sql-comparison.json --dataset LOCAL_MANIFEST --dataset-proof compat/4.2.1/upstream/sql-dataset-hash-evidence.json --rust-port 10001 --output target/sql-local-replay.json
```

Only numeric loopback addresses are accepted in replay mode. No original Hive
connection is made. The tool validates the saved SQL against the built-in suite,
then generates a fresh random table prefix rather than executing saved table
identifiers. It creates only EXTERNAL tables with purge disabled, and finally
issues idempotent DROP TABLE IF EXISTS for both intended names, including when
a CREATE response is lost. File and manifest SHA-256 are checked before/after
execution. External data is retained. Cleanup failure makes the run fail.

The original SQL report contains only a manifest hash and row count. The pilot
report binds that same manifest hash to the original two file hashes and sizes.
`--dataset-proof` checks this binding and compares local bytes, allowing safe
relocation without printing private source paths in the new evidence. A wrong
proof or changed bytes fails before a connection is made. A matching original
manifest also suffices. `--allow-relocated-dataset` permits exploratory replay
without proof, but such a run cannot receive `passed` status; content provenance
remains unverified. A proof is saved evidence, not a new original-server run.

Output creation is exclusive: existing reports are never overwritten. Exit 0
means passed; differences, unverified provenance, and incomplete runs return 1.
The local service must already be started by the operator. Use a binary copy
and isolated catalog/warehouse for acceptance testing.

Tests:

```powershell
python -m unittest discover -s tools -p test_compare_sql.py
```

The 13 regression tests cover strict metadata, exact ordering/multisets,
negative SQL categories, timeout/transport rejection, saved SQL/prefix tampering,
and relocation-independent hash evidence. The 2026-12-17 local replay used a
copied prior binary, verified both file hashes against the pilot evidence,
completed setup and cleanup. With the final SQLState policy the historical
evidence yields 26/33: four type differences and three SQLState differences.
This report is not a claim about subsequent binaries.

The reusable `compat/4.2.1/upstream/sql-dataset-hash-evidence.json` extracts
that binding without private absolute paths.
`compat/4.2.1/upstream/sql-comparison-strict-review.json` records the final
historical verdict with both type and SQLState checks enabled.

The service now maps typed SQL parse failures and the existing engine leaf
diagnostics for unknown columns/functions to Hive SQLState 42000, including
asynchronous operation status. Other errors retain HY000; I/O errors are not
reclassified from surrounding text. Cancellation and deadline states remain
HY008 and HYT00. This mapping identifies error categories, never test statement
text or particular missing identifiers.
