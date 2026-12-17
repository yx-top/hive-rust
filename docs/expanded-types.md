# DECIMAL, temporal and nested types

The native engine accepts `DECIMAL(p,s)` (precision 1–38), `DATE`, `TIMESTAMP`,
`ARRAY<T>`, `MAP<K,V>` and `STRUCT<field:T,...>` in table definitions and casts.
Map keys must be primitive and non-null; duplicate keys after conversion fail.
Type declarations are limited to 16 nested levels, 256 struct fields and 8 KiB.

```sql
CREATE TABLE events (
  amount DECIMAL(24,4),
  day DATE,
  stamp TIMESTAMP,
  labels MAP<STRING,INT>,
  detail STRUCT<id:INT,tags:ARRAY<STRING>>
) STORED AS PARQUET;

INSERT INTO events
SELECT CAST('9007199254740993.1250' AS DECIMAL(24,4)),
       DATE '2024-02-29', TIMESTAMP '2024-02-29 12:34:56.123456789',
       MAP('source',1), NAMED_STRUCT('id',7,'tags',ARRAY('a','b'));

SELECT amount + CAST('0.0001' AS DECIMAL(5,4)),
       detail.id, detail.tags[0], labels['source'], SIZE(labels)
FROM events;
```

Decimal values use exact signed integer coefficients, including values above the
floating point exact integer range. Scale reduction and decimal `ROUND` use
HALF_UP, including negative values. Decimal `ROUND` requires a constant integer
scale in −38…38. Arithmetic, `SUM`, `AVG`, comparison and casts preserve decimals;
mixing with FLOAT/DOUBLE explicitly promotes to DOUBLE. Overflowing casts and
division by zero produce NULL. Checked intermediate arithmetic can report overflow
even when a later scale reduction could make the final mathematical value fit.
Decimal `DIV` requires explicit integer casts.

Dates cover years 0001–9999. Timestamps have up to nine fractional second digits
and have no timezone. `TO_DATE`, `DATE_ADD`, `DATE_SUB`, `DATEDIFF`, `YEAR`, `MONTH`
and `DAY`/`DAYOFMONTH` operate on these values. Array indexes start at zero; missing
indexes and map keys return NULL. `ARRAY_CONTAINS` returns NULL when its array or
search value is NULL.
JSON text may be cast to a declared nested type. Use `INSERT SELECT` for expression
constructors; `INSERT VALUES` accepts scalar literals.

TEXTFILE writes nested values with Hive control-character collection/map
separators. Nested strings containing these separators or the null marker, and
ambiguous single-empty-element arrays, are rejected. ORC and Parquet store native
decimal, temporal and nested fields, preserving empty collections separately from
NULL. The ORC extended writer emits standard uncompressed DIRECT/RLEv1 stripes;
it currently omits statistics and row indexes. The Arrow columnar path requires
timestamps to fit signed 64-bit nanoseconds (approximately 1677–2262). Use TEXTFILE
for timestamps outside that range. ORC cannot exactly encode fractional values
in the last second before the Unix epoch when the fraction exceeds 999999 ns;
the writer rejects that interval and recommends Parquet or TEXTFILE.

HiveServer2 publishes native recursive type descriptions, including decimal
precision/scale qualifiers. Decimal, date, timestamp and nested result cells use
the protocol string slot, with exact decimal text and JSON for collections.
Nulls use the protocol null bitmap. Hive Metastore schema type strings preserve
the complete parameterized type.

Targeted validation: `cargo test -p hive-exec --test expanded_types`,
`cargo test -p hive-metastore --test data_types`, and the HiveServer2
`extended_type_descriptors_and_exact_string_results` test.
`tools/expanded-types-e2e.py --hive target/debug/hive.exe --work-dir target/type-interop`
uses PyArrow's independent Arrow C++ readers to validate physical ORC and Parquet
schema and exact values without invoking the engine's file reader.
