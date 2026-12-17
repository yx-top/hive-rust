//! Hive Metastore structs and result fields from Hive 4.2.1.
//! IDL pinned to apache/hive commit 5399e73aade192795d867ae6be9c6423068024f6.
use anyhow::{Context, Result, bail, ensure};
use hive_metastore::{Catalog, Column, Database, Partition, StorageFormat, Table, partition_name};
use hive_thrift::{Fields, Value};
use std::{collections::BTreeMap, fmt, path::Path};

mod write;

pub fn mutates(method: &str) -> bool {
    write::supports(method)
}

const STRING: i8 = 11;
const STRUCT: i8 = 12;

#[derive(Debug)]
struct DeclaredError {
    field: i16,
    message: String,
}
impl fmt::Display for DeclaredError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        self.message.fmt(f)
    }
}
impl std::error::Error for DeclaredError {}

pub fn supports(method: &str) -> bool {
    write::supports(method)
        || matches!(
            method,
            "get_all_databases"
                | "get_databases"
                | "get_databases_req"
                | "get_database"
                | "get_database_req"
                | "get_all_tables"
                | "get_tables"
                | "get_tables_by_type"
                | "get_table"
                | "get_table_req"
                | "get_table_objects_by_name_req"
                | "get_fields"
                | "get_schema"
                | "get_fields_with_environment_context"
                | "get_schema_with_environment_context"
                | "get_fields_req"
                | "get_schema_req"
                | "get_partition_names"
                | "fetch_partition_names_req"
                | "get_partitions"
                | "get_partitions_req"
                | "get_partition"
                | "get_partition_req"
                | "get_partition_by_name"
                | "get_catalog"
                | "get_catalogs"
                | "partition_name_to_vals"
                | "partition_name_to_spec"
        )
}

pub fn dispatch(warehouse: &Path, metastore: &Path, method: &str, args: &Fields) -> Result<Fields> {
    if write::supports(method) {
        return write::dispatch(warehouse, metastore, method, args);
    }
    ensure!(
        supports(method),
        "unsupported read-only HMS method {method}"
    );
    match execute(warehouse, metastore, method, args) {
        Ok(value) => Ok(Fields::from([(0, value)])),
        Err(error) => {
            let field = error
                .downcast_ref::<DeclaredError>()
                .map(|error| error.field)
                .unwrap_or_else(|| meta_field(method));
            Ok(Fields::from([(
                field,
                object([(1, Value::string(format!("{error:#}")))]),
            )]))
        }
    }
}

fn execute(warehouse: &Path, metastore: &Path, method: &str, args: &Fields) -> Result<Value> {
    if method == "partition_name_to_vals" || method == "partition_name_to_spec" {
        let specification = parse_partition_name(string(args, 1)?)?;
        return Ok(if method == "partition_name_to_vals" {
            strings(specification.iter().map(|(_, value)| value.as_str()))
        } else {
            string_map(
                specification
                    .iter()
                    .map(|(key, value)| (key.as_str(), value.as_str())),
            )
        });
    }
    let catalog = Catalog::open_read_cancellable(metastore, warehouse, || Ok(()))?;
    match method {
        "get_catalogs" => return Ok(object([(1, strings(["hive"]))])),
        "get_catalog" => {
            let request = request(args)?;
            ensure_catalog(Some(string(request, 1)?), 1)?;
            return Ok(object([(
                1,
                object([
                    (1, Value::string("hive")),
                    (3, Value::string(location(warehouse)?)),
                ]),
            )]));
        }
        "get_all_databases" | "get_databases" | "get_databases_req" => {
            let pattern = if method == "get_databases" {
                Some(string(args, 1)?)
            } else if method.ends_with("_req") {
                let request = request(args)?;
                ensure_catalog(optional_string(request, 1)?, 1)?;
                optional_string(request, 2)?
            } else {
                None
            };
            let matcher = pattern.map(pattern_regex).transpose()?;
            let databases: Vec<_> = catalog
                .databases
                .values()
                .filter(|db| {
                    matcher
                        .as_ref()
                        .is_none_or(|matcher| matcher.is_match(&db.name))
                })
                .collect();
            return if method == "get_databases_req" {
                Ok(object([(
                    1,
                    Value::List(
                        STRUCT,
                        databases
                            .into_iter()
                            .map(database_value)
                            .collect::<Result<_>>()?,
                    ),
                )]))
            } else {
                Ok(strings(databases.iter().map(|db| db.name.as_str())))
            };
        }
        "get_database" | "get_database_req" => {
            let name = if method.ends_with("_req") {
                let request = request(args)?;
                ensure_catalog(optional_string(request, 2)?, 1)?;
                string(request, 1)?
            } else {
                string(args, 1)?
            };
            return database_value(database(&catalog, name, method)?);
        }
        _ => {}
    }
    let (fields, db_field, table_field, catalog_field) = match method {
        "get_table_req" | "get_table_objects_by_name_req" => (request(args)?, 1, 2, Some(4)),
        "get_fields_req"
        | "get_schema_req"
        | "get_partition_req"
        | "get_partitions_req"
        | "fetch_partition_names_req" => (request(args)?, 2, 3, Some(1)),
        _ => (args, 1, 2, None),
    };
    if let Some(field) = catalog_field {
        ensure_catalog(optional_string(fields, field)?, missing_field(method, true))?;
    }
    let db = database(&catalog, string(fields, db_field)?, method)?;
    match method {
        "get_all_tables" | "get_tables" | "get_tables_by_type" => {
            let matcher = if method != "get_all_tables" {
                Some(pattern_regex(string(args, 2)?)?)
            } else {
                None
            };
            let table_type = if method == "get_tables_by_type" {
                Some(string(args, 3)?)
            } else {
                None
            };
            return Ok(strings(
                db.tables
                    .values()
                    .filter(|table| {
                        matcher
                            .as_ref()
                            .is_none_or(|matcher| matcher.is_match(&table.name))
                            && table_type.is_none_or(|expected| {
                                expected.eq_ignore_ascii_case(if table.external {
                                    "EXTERNAL_TABLE"
                                } else {
                                    "MANAGED_TABLE"
                                })
                            })
                    })
                    .map(|table| table.name.as_str()),
            ));
        }
        "get_table_objects_by_name_req" => {
            let names = fields
                .get(&2)
                .map(string_list)
                .transpose()?
                .unwrap_or_default();
            let tables = names
                .into_iter()
                .filter_map(|name| db.tables.get(&name.to_ascii_lowercase()))
                .map(|table| table_value(db, table))
                .collect::<Result<_>>()?;
            return Ok(object([(1, Value::List(STRUCT, tables))]));
        }
        _ => {}
    }
    let table_name = string(fields, table_field)?;
    let table = db
        .tables
        .get(&table_name.to_ascii_lowercase())
        .ok_or_else(|| {
            declared(
                missing_field(method, false),
                format!("table {}.{table_name} does not exist", db.name),
            )
        })?;
    match method {
        "get_table" => table_value(db, table),
        "get_table_req" => Ok(object([(1, table_value(db, table)?)])),
        "get_fields"
        | "get_schema"
        | "get_fields_with_environment_context"
        | "get_schema_with_environment_context"
        | "get_fields_req"
        | "get_schema_req" => {
            let mut columns = table.columns.clone();
            if method.starts_with("get_schema") {
                columns.extend(table.partition_keys.clone());
            }
            let value = commented_columns(&columns, table);
            Ok(if method.ends_with("_req") {
                object([(1, value)])
            } else {
                value
            })
        }
        "get_partition_names"
        | "fetch_partition_names_req"
        | "get_partitions"
        | "get_partitions_req" => {
            let max_field = if method.ends_with("_req") { 4 } else { 3 };
            let maximum = match fields.get(&max_field) {
                Some(Value::I16(value)) if *value >= 0 => *value as usize,
                Some(Value::I16(_)) | None => usize::MAX,
                _ => bail!("max_parts must be i16"),
            };
            let selected = table.partitions.iter().take(maximum);
            if method == "get_partition_names" || method == "fetch_partition_names_req" {
                Ok(strings(
                    selected
                        .map(|part| partition_name(table, &part.values))
                        .collect::<Vec<_>>()
                        .iter()
                        .map(String::as_str),
                ))
            } else {
                let value = Value::List(
                    STRUCT,
                    selected
                        .map(|part| partition_value(db, table, part))
                        .collect::<Result<_>>()?,
                );
                Ok(if method.ends_with("_req") {
                    object([(1, value)])
                } else {
                    value
                })
            }
        }
        "get_partition" | "get_partition_req" | "get_partition_by_name" => {
            let values = if method == "get_partition_by_name" {
                let specification = parse_partition_name(string(args, 3)?)?;
                ensure!(
                    specification.len() == table.partition_keys.len(),
                    "partition key count does not match table"
                );
                table
                    .partition_keys
                    .iter()
                    .zip(specification)
                    .map(|(key, (name, value))| {
                        ensure!(
                            key.name.eq_ignore_ascii_case(&name),
                            "partition key does not match table"
                        );
                        Ok(value)
                    })
                    .collect::<Result<Vec<_>>>()?
            } else {
                string_list(
                    fields
                        .get(&if method.ends_with("_req") { 4 } else { 3 })
                        .context("missing partition values")?,
                )?
                .into_iter()
                .map(str::to_owned)
                .collect()
            };
            let partition = table
                .partitions
                .iter()
                .find(|part| part.values == values)
                .ok_or_else(|| declared(2, "partition does not exist"))?;
            let value = partition_value(db, table, partition)?;
            Ok(if method.ends_with("_req") {
                object([(1, value)])
            } else {
                value
            })
        }
        _ => bail!("unsupported read-only HMS method {method}"),
    }
}

fn request(args: &Fields) -> Result<&Fields> {
    args.get(&1).context("missing request struct")?.fields()
}
fn string(fields: &Fields, id: i16) -> Result<&str> {
    fields
        .get(&id)
        .with_context(|| format!("missing string field {id}"))?
        .as_str()
}
fn optional_string(fields: &Fields, id: i16) -> Result<Option<&str>> {
    fields.get(&id).map(Value::as_str).transpose()
}
fn string_list(value: &Value) -> Result<Vec<&str>> {
    match value {
        Value::List(STRING, values) => values.iter().map(Value::as_str).collect(),
        _ => bail!("expected list<string>"),
    }
}
fn object<const N: usize>(fields: [(i16, Value); N]) -> Value {
    Value::Struct(Fields::from(fields))
}
fn strings<'a>(values: impl IntoIterator<Item = &'a str>) -> Value {
    Value::List(STRING, values.into_iter().map(Value::string).collect())
}
fn string_map<'a>(values: impl IntoIterator<Item = (&'a str, &'a str)>) -> Value {
    Value::Map(
        STRING,
        STRING,
        values
            .into_iter()
            .map(|(key, value)| (Value::string(key), Value::string(value)))
            .collect(),
    )
}
fn declared(field: i16, message: impl Into<String>) -> anyhow::Error {
    DeclaredError {
        field,
        message: message.into(),
    }
    .into()
}
fn meta_field(method: &str) -> i16 {
    match method {
        "get_database"
        | "get_database_req"
        | "get_catalog"
        | "get_partitions"
        | "get_partitions_req"
        | "get_partition_names"
        | "fetch_partition_names_req" => 2,
        _ => 1,
    }
}
fn missing_field(method: &str, database: bool) -> i16 {
    if method.starts_with("get_fields") || method.starts_with("get_schema") {
        if database { 3 } else { 2 }
    } else if matches!(
        method,
        "get_database"
            | "get_database_req"
            | "get_catalog"
            | "get_partitions"
            | "get_partitions_req"
            | "get_partition_names"
            | "fetch_partition_names_req"
    ) {
        1
    } else if method == "get_table_objects_by_name_req" && database {
        3
    } else if matches!(
        method,
        "get_tables" | "get_all_tables" | "get_tables_by_type"
    ) {
        1
    } else {
        2
    }
}
fn ensure_catalog(name: Option<&str>, missing: i16) -> Result<()> {
    if name.is_some_and(|name| !name.eq_ignore_ascii_case("hive")) {
        return Err(declared(missing, "catalog does not exist"));
    }
    Ok(())
}
fn database<'a>(catalog: &'a Catalog, name: &str, method: &str) -> Result<&'a Database> {
    let name = if let Some(prefixed) = name.strip_prefix('@') {
        let (cat, db) = prefixed
            .split_once('#')
            .context("invalid catalog-prefixed database name")?;
        ensure_catalog(Some(cat), missing_field(method, true))?;
        db
    } else {
        name
    };
    catalog.database(name).ok_or_else(|| {
        declared(
            missing_field(method, true),
            format!("database {name} does not exist"),
        )
    })
}
fn pattern_regex(pattern: &str) -> Result<regex::Regex> {
    regex::RegexBuilder::new(&format!("^(?:{})$", pattern.trim().replace('*', ".*")))
        .case_insensitive(true)
        .build()
        .context("invalid Hive name pattern")
}

fn column_values(columns: &[Column]) -> Value {
    Value::List(
        STRUCT,
        columns
            .iter()
            .map(|column| {
                object([
                    (1, Value::string(&column.name)),
                    (
                        2,
                        Value::string(column.data_type.as_sql().to_ascii_lowercase()),
                    ),
                    (3, Value::string("")),
                ])
            })
            .collect(),
    )
}
fn commented_columns(columns: &[Column], table: &Table) -> Value {
    let mut value = column_values(columns);
    if let Value::List(_, values) = &mut value {
        for (value, column) in values.iter_mut().zip(columns) {
            if let Value::Struct(fields) = value {
                if let Some(comment) = table.metadata.column_comments.get(&column.name) {
                    fields.insert(3, Value::string(comment));
                }
            }
        }
    }
    value
}
fn database_value(database: &Database) -> Result<Value> {
    let location = Value::string(location(&database.location)?);
    Ok(object([
        (1, Value::string(&database.name)),
        (2, Value::string(&database.metadata.description)),
        (3, location.clone()),
        (
            4,
            string_map(
                database
                    .metadata
                    .parameters
                    .iter()
                    .map(|(k, v)| (k.as_str(), v.as_str())),
            ),
        ),
        (6, Value::string(&database.metadata.owner_name)),
        (7, Value::I32(database.metadata.owner_type)),
        (9, Value::I32(database.metadata.create_time)),
        (8, Value::string("hive")),
        (10, location),
    ]))
}
fn storage_descriptor(table: &Table, path: &Path) -> Result<Value> {
    let (serde_class, input_format, output_format) = match table.format {
        StorageFormat::TextFile => (
            "org.apache.hadoop.hive.serde2.lazy.LazySimpleSerDe",
            "org.apache.hadoop.mapred.TextInputFormat",
            "org.apache.hadoop.hive.ql.io.HiveIgnoreKeyTextOutputFormat",
        ),
        StorageFormat::Orc => (
            "org.apache.hadoop.hive.ql.io.orc.OrcSerde",
            "org.apache.hadoop.hive.ql.io.orc.OrcInputFormat",
            "org.apache.hadoop.hive.ql.io.orc.OrcOutputFormat",
        ),
        StorageFormat::Parquet => (
            "org.apache.hadoop.hive.ql.io.parquet.serde.ParquetHiveSerDe",
            "org.apache.hadoop.hive.ql.io.parquet.MapredParquetInputFormat",
            "org.apache.hadoop.hive.ql.io.parquet.MapredParquetOutputFormat",
        ),
    };
    let mut serde_parameters = BTreeMap::from([("serialization.format", "1")]);
    for (key, value) in &table.properties {
        if table.format == StorageFormat::TextFile
            && (key.starts_with("serialization.")
                || matches!(
                    key.as_str(),
                    "field.delim"
                        | "collection.delim"
                        | "mapkey.delim"
                        | "escape.delim"
                        | "line.delim"
                ))
        {
            serde_parameters.insert(key.as_str(), value.as_str());
        }
    }
    let serde = object([
        (1, Value::string(&table.name)),
        (2, Value::string(serde_class)),
        (3, string_map(serde_parameters)),
    ]);
    Ok(object([
        (1, commented_columns(&table.columns, table)),
        (2, Value::string(location(path)?)),
        (3, Value::string(input_format)),
        (4, Value::string(output_format)),
        (5, Value::Bool(false)),
        (6, Value::I32(-1)),
        (7, serde),
        (8, strings([])),
        (9, Value::List(STRUCT, vec![])),
        (10, string_map([])),
        (12, Value::Bool(false)),
    ]))
}
fn table_value(database: &Database, table: &Table) -> Result<Value> {
    let mut properties = table.properties.clone();
    if table.external {
        properties.insert("EXTERNAL".into(), "TRUE".into());
    }
    Ok(object([
        (1, Value::string(&table.name)),
        (2, Value::string(&database.name)),
        (3, Value::string(&table.metadata.owner)),
        (4, Value::I32(table.metadata.create_time)),
        (5, Value::I32(table.metadata.last_access_time)),
        (6, Value::I32(table.metadata.retention)),
        (7, storage_descriptor(table, &table.location)?),
        (8, commented_columns(&table.partition_keys, table)),
        (
            9,
            string_map(
                properties
                    .iter()
                    .map(|(key, value)| (key.as_str(), value.as_str())),
            ),
        ),
        (
            12,
            Value::string(if table.external {
                "EXTERNAL_TABLE"
            } else {
                "MANAGED_TABLE"
            }),
        ),
        (14, Value::Bool(false)),
        (17, Value::string("hive")),
        (19, Value::I64(-1)),
    ]))
}
fn partition_value(database: &Database, table: &Table, partition: &Partition) -> Result<Value> {
    Ok(object([
        (1, strings(partition.values.iter().map(String::as_str))),
        (2, Value::string(&database.name)),
        (3, Value::string(&table.name)),
        (4, Value::I32(partition.metadata.create_time)),
        (5, Value::I32(partition.metadata.last_access_time)),
        (6, storage_descriptor(table, &partition.location)?),
        (
            7,
            string_map(
                partition
                    .metadata
                    .parameters
                    .iter()
                    .map(|(k, v)| (k.as_str(), v.as_str())),
            ),
        ),
        (9, Value::string("hive")),
        (10, Value::I64(-1)),
    ]))
}
fn location(path: &Path) -> Result<String> {
    let raw = path.to_str().context("location is not UTF-8")?;
    if raw.contains("://") {
        return Ok(raw.to_owned());
    }
    let absolute = if path.is_absolute() {
        path.to_owned()
    } else {
        std::env::current_dir()?.join(path)
    };
    let raw = absolute
        .to_str()
        .context("location is not UTF-8")?
        .trim_start_matches("\\\\?\\")
        .replace('\\', "/");
    let escaped: String = raw
        .bytes()
        .map(|byte| {
            if byte.is_ascii_alphanumeric() || b"/-._~:".contains(&byte) {
                char::from(byte).to_string()
            } else {
                format!("%{byte:02X}")
            }
        })
        .collect();
    Ok(if escaped.starts_with('/') {
        format!("file://{escaped}")
    } else {
        format!("file:///{escaped}")
    })
}
fn unescape_partition(value: &str) -> Result<String> {
    let mut bytes = Vec::new();
    let mut rest = value.as_bytes();
    while let Some((&first, remaining)) = rest.split_first() {
        if first == b'%' {
            ensure!(remaining.len() >= 2, "invalid partition escape");
            bytes.push(u8::from_str_radix(
                std::str::from_utf8(&remaining[..2])?,
                16,
            )?);
            rest = &remaining[2..];
        } else {
            bytes.push(first);
            rest = remaining;
        }
    }
    Ok(String::from_utf8(bytes)?)
}
fn parse_partition_name(name: &str) -> Result<Vec<(String, String)>> {
    if name.is_empty() {
        return Ok(vec![]);
    }
    name.split('/')
        .map(|component| {
            let (key, value) = component
                .split_once('=')
                .context("partition name must contain key=value components")?;
            Ok((unescape_partition(key)?, unescape_partition(value)?))
        })
        .collect()
}

#[cfg(test)]
mod tests {
    use super::*;
    use hive_metastore::DataType;

    fn fixture() -> tempfile::TempDir {
        let dir = tempfile::tempdir().unwrap();
        let mut catalog = Catalog::open(
            dir.path().join("catalog.json"),
            dir.path().join("warehouse"),
        )
        .unwrap();
        catalog
            .register_table(
                "default",
                Table {
                    metadata: Default::default(),
                    name: "events".into(),
                    format: StorageFormat::TextFile,
                    columns: vec![Column {
                        name: "id".into(),
                        data_type: DataType::BigInt,
                    }],
                    location: dir.path().join("external data"),
                    properties: BTreeMap::from([("field.delim".into(), "\t".into())]),
                    external: true,
                    partition_keys: vec![Column {
                        name: "day".into(),
                        data_type: DataType::String,
                    }],
                    partitions: vec![Partition {
                        metadata: Default::default(),
                        values: vec!["today/now".into()],
                        location: dir.path().join("partition"),
                    }],
                },
                false,
            )
            .unwrap();
        dir
    }
    fn call(dir: &Path, method: &str, args: Fields) -> Fields {
        dispatch(
            &dir.join("warehouse"),
            &dir.join("catalog.json"),
            method,
            &args,
        )
        .unwrap()
    }

    #[test]
    fn modern_table_response_contains_real_storage_descriptor() {
        let dir = fixture();
        let response = call(
            dir.path(),
            "get_table_req",
            Fields::from([(
                1,
                object([(1, Value::string("default")), (2, Value::string("events"))]),
            )]),
        );
        let result = response[&0].fields().unwrap();
        let table = result[&1].fields().unwrap();
        assert_eq!(table[&12].as_str().unwrap(), "EXTERNAL_TABLE");
        let storage = table[&7].fields().unwrap();
        assert!(storage[&2].as_str().unwrap().contains("external%20data"));
        assert_eq!(
            storage[&3].as_str().unwrap(),
            "org.apache.hadoop.mapred.TextInputFormat"
        );
        let serde = storage[&7].fields().unwrap();
        assert_eq!(
            serde[&2].as_str().unwrap(),
            "org.apache.hadoop.hive.serde2.lazy.LazySimpleSerDe"
        );
    }

    #[test]
    fn binary_storage_descriptors_use_the_matching_hive_classes() {
        let dir = fixture();
        let catalog = Catalog::open(
            dir.path().join("catalog.json"),
            dir.path().join("warehouse"),
        )
        .unwrap();
        let mut table = catalog.table("default", "events").unwrap().clone();
        for (format, serde_class, input, output) in [
            (
                StorageFormat::Orc,
                "org.apache.hadoop.hive.ql.io.orc.OrcSerde",
                "org.apache.hadoop.hive.ql.io.orc.OrcInputFormat",
                "org.apache.hadoop.hive.ql.io.orc.OrcOutputFormat",
            ),
            (
                StorageFormat::Parquet,
                "org.apache.hadoop.hive.ql.io.parquet.serde.ParquetHiveSerDe",
                "org.apache.hadoop.hive.ql.io.parquet.MapredParquetInputFormat",
                "org.apache.hadoop.hive.ql.io.parquet.MapredParquetOutputFormat",
            ),
        ] {
            table.format = format;
            let value = storage_descriptor(&table, &table.location).unwrap();
            let storage = value.fields().unwrap();
            assert_eq!(storage[&3].as_str().unwrap(), input);
            assert_eq!(storage[&4].as_str().unwrap(), output);
            let serde = storage[&7].fields().unwrap();
            assert_eq!(serde[&2].as_str().unwrap(), serde_class);
            assert_eq!(serde[&3], string_map([("serialization.format", "1")]));
        }
    }

    #[test]
    fn exceptions_use_declared_method_field_ids() {
        let dir = fixture();
        assert!(
            call(
                dir.path(),
                "get_database",
                Fields::from([(1, Value::string("absent"))])
            )
            .contains_key(&1)
        );
        assert!(
            call(
                dir.path(),
                "get_fields",
                Fields::from([(1, Value::string("absent")), (2, Value::string("events"))])
            )
            .contains_key(&3)
        );
        assert!(
            call(
                dir.path(),
                "get_fields",
                Fields::from([(1, Value::string("default")), (2, Value::string("absent"))])
            )
            .contains_key(&2)
        );
        assert!(
            call(
                dir.path(),
                "get_partition_names",
                Fields::from([(1, Value::string("default")), (2, Value::string("absent"))])
            )
            .contains_key(&1)
        );
    }

    #[test]
    fn partition_names_roundtrip_and_schema_includes_partition_columns() {
        let dir = fixture();
        let args = Fields::from([(1, Value::string("default")), (2, Value::string("events"))]);
        let names = call(dir.path(), "get_partition_names", args.clone());
        assert_eq!(string_list(&names[&0]).unwrap(), ["day=today%2Fnow"]);
        let partition = call(
            dir.path(),
            "get_partition_by_name",
            Fields::from([
                (1, Value::string("default")),
                (2, Value::string("events")),
                (3, Value::string("day=today%2Fnow")),
            ]),
        );
        assert_eq!(
            string_list(&partition[&0].fields().unwrap()[&1]).unwrap(),
            ["today/now"]
        );
        let schema = call(dir.path(), "get_schema", args);
        assert!(matches!(&schema[&0], Value::List(STRUCT, fields) if fields.len() == 2));
    }
}
