//! Metadata writes operate on typed objects and shared storage APIs, never SQL text.
use super::*;
use hive_exec::metadata;
use hive_metastore::{DataType, DatabaseMetadata, PartitionMetadata, TableMetadata};
use std::{collections::BTreeSet, path::PathBuf};

pub(super) fn supports(method: &str) -> bool {
    matches!(
        method,
        "create_database"
            | "create_database_req"
            | "drop_database"
            | "drop_database_req"
            | "alter_database"
            | "alter_database_req"
            | "create_table"
            | "create_table_req"
            | "create_table_with_environment_context"
            | "create_table_with_constraints"
            | "drop_table"
            | "drop_table_req"
            | "drop_table_with_environment_context"
            | "add_partition"
            | "add_partition_with_environment_context"
            | "add_partitions"
            | "add_partitions_req"
            | "append_partition"
            | "append_partition_req"
            | "append_partition_with_environment_context"
            | "append_partition_by_name"
            | "append_partition_by_name_with_environment_context"
            | "drop_partition"
            | "drop_partition_req"
            | "drop_partition_by_name"
            | "drop_partition_with_environment_context"
            | "drop_partition_by_name_with_environment_context"
            | "drop_partitions_req"
    )
}

pub(super) fn dispatch(
    warehouse: &Path,
    metastore: &Path,
    method: &str,
    args: &Fields,
) -> Result<Fields> {
    let result = execute(warehouse, metastore, method, args);
    Ok(match result {
        Ok(Some(value)) => Fields::from([(0, value)]),
        Ok(None) => Fields::new(),
        Err(error) => Fields::from([(
            error
                .downcast_ref::<DeclaredError>()
                .map_or_else(|| meta_exception(method), |e| e.field),
            object([(1, Value::string(format!("{error:#}")))]),
        )]),
    })
}
fn meta_exception(method: &str) -> i16 {
    if method.starts_with("drop_table") || method.starts_with("drop_partition") {
        2
    } else if method.starts_with("alter_database") {
        1
    } else {
        3
    }
}
fn invalid(message: impl Into<String>) -> anyhow::Error {
    declared(2, message)
}
fn struct_at(fields: &Fields, id: i16) -> Result<&Fields> {
    fields
        .get(&id)
        .with_context(|| format!("missing struct field {id}"))?
        .fields()
}
fn integer(fields: &Fields, id: i16, default: i32) -> Result<i32> {
    fields
        .get(&id)
        .map(|v| {
            v.as_i32()
                .with_context(|| format!("expected i32 field {id}"))
        })
        .unwrap_or(Ok(default))
}
fn boolean(fields: &Fields, id: i16, default: bool) -> Result<bool> {
    fields
        .get(&id)
        .map(|v| {
            v.as_bool()
                .with_context(|| format!("expected bool field {id}"))
        })
        .unwrap_or(Ok(default))
}
fn text(fields: &Fields, id: i16) -> Result<String> {
    Ok(optional_string(fields, id)?.unwrap_or("").to_owned())
}
fn list(fields: &Fields, id: i16) -> Result<&[Value]> {
    match fields.get(&id) {
        None => Ok(&[]),
        Some(Value::List(_, values)) => Ok(values),
        _ => bail!("expected list field {id}"),
    }
}
fn texts(fields: &Fields, id: i16) -> Result<Vec<String>> {
    list(fields, id)?
        .iter()
        .map(|v| {
            v.as_str()
                .map(str::to_owned)
                .context("expected string list")
        })
        .collect()
}
fn map(fields: &Fields, id: i16) -> Result<BTreeMap<String, String>> {
    let Some(value) = fields.get(&id) else {
        return Ok(BTreeMap::new());
    };
    let Value::Map(_, _, pairs) = value else {
        bail!("expected string map field {id}")
    };
    let mut result = BTreeMap::new();
    for (key, value) in pairs {
        let key = key.as_str().context("expected string map key")?.to_owned();
        let value = value
            .as_str()
            .context("expected string map value")?
            .to_owned();
        ensure!(result.insert(key, value).is_none(), "duplicate map key");
    }
    Ok(result)
}
fn db_name(raw: &str) -> Result<String> {
    if let Some(rest) = raw.strip_prefix('@') {
        let (cat, db) = rest
            .split_once('#')
            .context("invalid catalog-prefixed database name")?;
        ensure!(cat.eq_ignore_ascii_case("hive"), "unknown catalog {cat}");
        Ok(db.to_ascii_lowercase())
    } else {
        Ok(raw.to_ascii_lowercase())
    }
}
fn local_path(raw: &str) -> Result<PathBuf> {
    let raw = if let Some(raw) = raw.strip_prefix("file://") {
        let mut value = String::new();
        let bytes = raw.as_bytes();
        let mut decoded = Vec::new();
        let mut i = 0;
        while i < bytes.len() {
            if bytes[i] == b'%' {
                ensure!(i + 2 < bytes.len(), "invalid file URI escape");
                let high = char::from(bytes[i + 1])
                    .to_digit(16)
                    .context("invalid file URI escape")?;
                let low = char::from(bytes[i + 2])
                    .to_digit(16)
                    .context("invalid file URI escape")?;
                decoded.push((high * 16 + low) as u8);
                i += 3;
            } else {
                decoded.push(bytes[i]);
                i += 1;
            }
        }
        value.push_str(&String::from_utf8(decoded)?);
        #[cfg(windows)]
        if value.starts_with('/') && value.as_bytes().get(2) == Some(&b':') {
            value.remove(0);
        }
        value
    } else {
        raw.to_owned()
    };
    ensure!(
        !raw.contains("://") && !raw.is_empty(),
        "database requires a local location"
    );
    Ok(std::path::absolute(raw)?)
}
fn create_db(catalog: &mut Catalog, f: &Fields) -> Result<()> {
    ensure_catalog(optional_string(f, 8)?, 3)?;
    ensure!(integer(f, 11, 1)? == 1, "remote databases are unsupported");
    let name = db_name(string(f, 1)?)?;
    if catalog.database(&name).is_some() {
        return Err(declared(1, "database already exists"));
    }
    let location = optional_string(f, 10)?
        .filter(|s| !s.is_empty())
        .or(optional_string(f, 3)?.filter(|s| !s.is_empty()))
        .map(local_path)
        .transpose()?;
    let metadata = DatabaseMetadata {
        description: text(f, 2)?,
        parameters: map(f, 4)?,
        owner_name: text(f, 6)?,
        owner_type: integer(f, 7, 1)?,
        create_time: integer(f, 9, 0)?,
    };
    catalog.transaction::<_, anyhow::Error>(|cat| {
        cat.create_database(&name, location.as_deref(), false)
            .map_err(|e| invalid(e.to_string()))?;
        cat.database_mut(&name)
            .context("database disappeared")?
            .metadata = metadata;
        Ok(())
    })
}
fn columns(f: &Fields, id: i16, comments: &mut BTreeMap<String, String>) -> Result<Vec<Column>> {
    list(f, id)?
        .iter()
        .map(|value| {
            let column = value.fields().context("expected FieldSchema")?;
            let name = string(column, 1)?.to_ascii_lowercase();
            let data_type = DataType::parse(string(column, 2)?).map_err(anyhow::Error::msg)?;
            if let Some(comment) = optional_string(column, 3)? {
                comments.insert(name.clone(), comment.to_owned());
            }
            Ok(Column { name, data_type })
        })
        .collect()
}
fn descriptor(f: &Fields) -> Result<(StorageFormat, BTreeMap<String, String>)> {
    ensure!(
        !boolean(f, 5, false)? && integer(f, 6, -1)? <= 0,
        "compression and bucketing are unsupported"
    );
    ensure!(
        list(f, 8)?.is_empty() && list(f, 9)?.is_empty(),
        "bucket and sort columns are unsupported"
    );
    ensure!(
        !boolean(f, 12, false)? && !f.contains_key(&11),
        "skewed storage is unsupported"
    );
    let serde = struct_at(f, 7)?;
    let class = string(serde, 2)?;
    let (format, input, output) = match class {
        "org.apache.hadoop.hive.serde2.lazy.LazySimpleSerDe" => (
            StorageFormat::TextFile,
            "org.apache.hadoop.mapred.TextInputFormat",
            "org.apache.hadoop.hive.ql.io.HiveIgnoreKeyTextOutputFormat",
        ),
        "org.apache.hadoop.hive.ql.io.orc.OrcSerde" => (
            StorageFormat::Orc,
            "org.apache.hadoop.hive.ql.io.orc.OrcInputFormat",
            "org.apache.hadoop.hive.ql.io.orc.OrcOutputFormat",
        ),
        "org.apache.hadoop.hive.ql.io.parquet.serde.ParquetHiveSerDe" => (
            StorageFormat::Parquet,
            "org.apache.hadoop.hive.ql.io.parquet.MapredParquetInputFormat",
            "org.apache.hadoop.hive.ql.io.parquet.MapredParquetOutputFormat",
        ),
        other => bail!("unsupported SerDe {other}"),
    };
    ensure!(
        optional_string(f, 3)?.is_none_or(|s| s == input)
            && optional_string(f, 4)?.is_none_or(|s| s == output),
        "inconsistent storage format classes"
    );
    Ok((format, map(serde, 3)?))
}
fn create_table(catalog: &mut Catalog, f: &Fields) -> Result<()> {
    ensure_catalog(optional_string(f, 17)?, 3)?;
    let db = db_name(string(f, 2)?)?;
    let name = string(f, 1)?.to_ascii_lowercase();
    if catalog.database(&db).is_none() {
        return Err(declared(4, "database does not exist"));
    }
    if catalog.table(&db, &name).is_some() {
        return Err(declared(1, "table already exists"));
    }
    let parsed = (|| -> Result<_> {
        ensure!(
            !boolean(f, 14, false)?,
            "temporary HMS tables are unsupported"
        );
        ensure!(
            !f.contains_key(&10) && !f.contains_key(&11),
            "views are unsupported"
        );
        let external = match optional_string(f, 12)?.unwrap_or("MANAGED_TABLE") {
            "MANAGED_TABLE" => false,
            "EXTERNAL_TABLE" => true,
            other => bail!("unsupported table type {other}"),
        };
        let sd = struct_at(f, 7)?;
        let (format, serde_parameters) = descriptor(sd)?;
        let mut metadata = TableMetadata {
            owner: text(f, 3)?,
            create_time: integer(f, 4, 0)?,
            last_access_time: integer(f, 5, 0)?,
            retention: integer(f, 6, 0)?,
            ..Default::default()
        };
        let partition_keys = columns(f, 8, &mut metadata.column_comments)?;
        let columns = columns(sd, 1, &mut metadata.column_comments)?;
        let mut properties = map(f, 9)?;
        for (key, value) in serde_parameters {
            properties.insert(key, value);
        }
        let location = optional_string(sd, 2)?
            .filter(|s| !s.is_empty())
            .map(storage_location)
            .transpose()?;
        let table = Table {
            metadata,
            name,
            columns,
            format,
            location: PathBuf::new(),
            properties,
            external,
            partition_keys,
            partitions: vec![],
        };
        Ok((table, location))
    })()
    .map_err(|e| invalid(format!("{e:#}")))?;
    metadata::create_table(catalog, &db, parsed.0, parsed.1).map_err(|e| invalid(format!("{e:#}")))
}
fn partition_values(
    catalog: &Catalog,
    db: &str,
    table: &str,
    name: Option<&str>,
    values: Option<Vec<String>>,
    missing: i16,
) -> Result<Vec<String>> {
    let table = catalog
        .table(db, table)
        .ok_or_else(|| declared(missing, "table does not exist"))?;
    ensure!(!table.partition_keys.is_empty(), "table is not partitioned");
    let values = if let Some(name) = name {
        ensure!(
            values.is_none(),
            "specify partition name or values, not both"
        );
        let spec = parse_partition_name(name)?;
        ensure!(
            spec.len() == table.partition_keys.len(),
            "partition key count mismatch"
        );
        spec.into_iter()
            .zip(&table.partition_keys)
            .map(|((key, value), column)| {
                ensure!(
                    key.eq_ignore_ascii_case(&column.name),
                    "partition keys out of order"
                );
                Ok(value)
            })
            .collect::<Result<Vec<_>>>()?
    } else {
        values.context("missing partition values")?
    };
    ensure!(
        values.len() == table.partition_keys.len(),
        "partition value count mismatch"
    );
    Ok(values)
}
fn storage_location(raw: &str) -> Result<String> {
    if raw.starts_with("file://") {
        Ok(local_path(raw)?
            .to_str()
            .context("location is not UTF-8")?
            .to_owned())
    } else {
        Ok(raw.to_owned())
    }
}
fn typed_partition_value(value: &str, column: &Column) -> Result<hive_sql::Value> {
    use hive_sql::Value as Sql;
    let parsed = match column.data_type {
        DataType::String => Sql::String(value.to_owned()),
        DataType::Boolean => Sql::Boolean(value.parse().context("invalid BOOLEAN partition")?),
        DataType::TinyInt | DataType::SmallInt | DataType::Int | DataType::BigInt => {
            Sql::Integer(value.parse().context("invalid integer partition")?)
        }
        DataType::Float => Sql::Float(f64::from(
            value.parse::<f32>().context("invalid FLOAT partition")?,
        )),
        DataType::Double => Sql::Float(value.parse().context("invalid DOUBLE partition")?),
        DataType::Decimal { precision, scale } => Sql::Decimal(
            hive_sql::Decimal::parse(value, precision, scale)
                .context("invalid DECIMAL partition")?,
        ),
        DataType::Date => Sql::date(value).context("invalid DATE partition")?,
        DataType::Timestamp => Sql::timestamp(value).context("invalid TIMESTAMP partition")?,
        _ => bail!("complex partition keys are unsupported"),
    };
    ensure!(
        parsed.to_string() == value,
        "partition value must have canonical {} representation",
        column.data_type.as_sql()
    );
    Ok(parsed)
}
fn add_partition(catalog: &mut Catalog, f: &Fields, if_not_exists: bool) -> Result<Value> {
    ensure_catalog(optional_string(f, 9)?, 3)?;
    let db = db_name(string(f, 2)?)?;
    let table = string(f, 3)?.to_ascii_lowercase();
    let values = partition_values(catalog, &db, &table, None, Some(texts(f, 1)?), 1)?;
    let original = catalog.table(&db, &table).context("table disappeared")?;
    if let Some(part) = original.partitions.iter().find(|p| p.values == values) {
        if !if_not_exists {
            return Err(declared(2, "partition already exists"));
        }
        return partition_value(
            catalog.database(&db).context("database disappeared")?,
            original,
            part,
        );
    }
    let location = if let Some(sd) = f.get(&6).map(Value::fields).transpose()? {
        let (format, parameters) = descriptor(sd)?;
        ensure!(
            format == original.format,
            "partition storage format differs from table"
        );
        if sd.contains_key(&1) {
            ensure!(
                columns(sd, 1, &mut BTreeMap::new())? == original.columns,
                "partition columns differ from table"
            );
        }
        for (key, value) in parameters {
            ensure!(
                original.properties.get(&key).is_some_and(|s| s == &value)
                    || (key == "serialization.format" && value == "1"),
                "partition SerDe differs from table"
            );
        }
        optional_string(sd, 2)?
            .filter(|s| !s.is_empty())
            .map(storage_location)
            .transpose()?
    } else {
        None
    };
    let part_metadata = PartitionMetadata {
        parameters: map(f, 7)?,
        create_time: integer(f, 4, 0)?,
        last_access_time: integer(f, 5, 0)?,
    };
    let spec = original
        .partition_keys
        .iter()
        .zip(&values)
        .map(|(column, value)| Ok((column.name.clone(), typed_partition_value(value, column)?)))
        .collect::<Result<Vec<_>>>()?;
    metadata::add_partition(catalog, &db, &table, spec, location, if_not_exists)
        .map_err(|e| declared(1, format!("{e:#}")))?;
    let stored = catalog
        .table_mut(&db, &table)
        .context("table disappeared")?;
    let part = stored
        .partitions
        .iter_mut()
        .find(|p| p.values == values)
        .context("partition disappeared")?;
    part.metadata = part_metadata;
    let table = catalog.table(&db, &table).context("table disappeared")?;
    partition_value(
        catalog.database(&db).context("database disappeared")?,
        table,
        table
            .partitions
            .iter()
            .find(|p| p.values == values)
            .context("partition disappeared")?,
    )
}

fn execute(
    warehouse: &Path,
    metastore: &Path,
    method: &str,
    args: &Fields,
) -> Result<Option<Value>> {
    let mut catalog = Catalog::open(metastore, warehouse)?;
    if method.starts_with("create_database") {
        create_db(&mut catalog, request(args)?)?;
        return Ok(None);
    }
    if method.starts_with("create_table") {
        let f = if method == "create_table_req" {
            struct_at(request(args)?, 1)?
        } else {
            request(args)?
        };
        if method == "create_table_with_constraints" {
            for id in 2..=7 {
                ensure!(
                    list(args, id)?.is_empty(),
                    "table constraints are unsupported"
                );
            }
        }
        if method == "create_table_req" {
            for id in 3..=8 {
                ensure!(
                    list(request(args)?, id)?.is_empty(),
                    "table constraints are unsupported"
                );
            }
        }
        create_table(&mut catalog, f)?;
        return Ok(None);
    }
    if method.starts_with("drop_table") {
        let (db, name, delete) = if method == "drop_table_req" {
            let r = request(args)?;
            ensure_catalog(optional_string(r, 1)?, 2)?;
            (
                db_name(string(r, 2)?)?,
                string(r, 3)?,
                boolean(r, 4, false)?,
            )
        } else {
            (
                db_name(string(args, 1)?)?,
                string(args, 2)?,
                boolean(args, 3, false)?,
            )
        };
        if catalog.table(&db, name).is_none() {
            return Err(declared(1, "table does not exist"));
        }
        if delete {
            metadata::drop_table(&mut catalog, &db, name, false)?;
        } else {
            catalog.drop_table(&db, name, false)?;
        }
        return Ok(None);
    }
    if method.starts_with("drop_database") {
        let (db, delete, cascade, ignore) = if method == "drop_database_req" {
            let r = request(args)?;
            ensure_catalog(optional_string(r, 2)?, 3)?;
            ensure!(!boolean(r, 6, false)?, "soft delete is unsupported");
            (
                db_name(string(r, 1)?)?,
                boolean(r, 4, false)?,
                boolean(r, 5, false)?,
                boolean(r, 3, false)?,
            )
        } else {
            (
                db_name(string(args, 1)?)?,
                boolean(args, 2, false)?,
                boolean(args, 3, false)?,
                false,
            )
        };
        let Some(database) = catalog.database(&db) else {
            if ignore {
                return Ok(None);
            }
            return Err(declared(1, "database does not exist"));
        };
        if db == "default" || (!cascade && !database.tables.is_empty()) {
            return Err(declared(2, "database cannot be dropped"));
        }
        let names: Vec<_> = database.tables.keys().cloned().collect();
        for name in names {
            if delete {
                metadata::drop_table(&mut catalog, &db, &name, false)?;
            } else {
                catalog.drop_table(&db, &name, false)?;
            }
        }
        catalog.drop_database(&db, ignore)?;
        return Ok(None);
    }
    if method.starts_with("alter_database") {
        let args = if method.ends_with("_req") {
            request(args)?
        } else {
            args
        };
        let db = db_name(string(args, 1)?)?;
        let f = struct_at(args, 2)?;
        let database = catalog
            .database(&db)
            .ok_or_else(|| declared(2, "database does not exist"))?;
        ensure!(
            db_name(string(f, 1)?)? == db,
            "database rename is unsupported"
        );
        ensure_catalog(optional_string(f, 8)?, 1)?;
        if let Some(location) = optional_string(f, 3)?.filter(|s| !s.is_empty()) {
            ensure!(
                local_path(location)? == database.location,
                "database relocation is unsupported"
            );
        }
        let metadata = DatabaseMetadata {
            description: text(f, 2)?,
            parameters: map(f, 4)?,
            owner_name: text(f, 6)?,
            owner_type: integer(f, 7, 1)?,
            create_time: integer(f, 9, 0)?,
        };
        catalog.transaction::<_, anyhow::Error>(|cat| {
            cat.database_mut(&db)
                .context("database disappeared")?
                .metadata = metadata;
            Ok(())
        })?;
        return Ok(None);
    }
    if method.starts_with("add_partition") || method.starts_with("append_partition") {
        let (parts, if_not_exists, need_result, batch) = if method == "add_partitions_req" {
            let r = request(args)?;
            ensure_catalog(optional_string(r, 6)?, 3)?;
            let db = db_name(string(r, 1)?)?;
            let table = string(r, 2)?;
            let parts = list(r, 3)?
                .iter()
                .map(|p| {
                    let p = p.fields().context("expected partition")?;
                    ensure!(
                        db_name(string(p, 2)?)? == db && string(p, 3)?.eq_ignore_ascii_case(table),
                        "partition target differs from request"
                    );
                    Ok(p.clone())
                })
                .collect::<Result<Vec<_>>>()?;
            (parts, boolean(r, 4, false)?, boolean(r, 5, true)?, true)
        } else if method == "add_partitions" {
            (
                list(args, 1)?
                    .iter()
                    .map(|p| p.fields().cloned().context("expected partition"))
                    .collect::<Result<Vec<_>>>()?,
                false,
                true,
                true,
            )
        } else if method.starts_with("append_partition") {
            let (db, table, name, values) = if method == "append_partition_req" {
                let r = request(args)?;
                ensure_catalog(optional_string(r, 1)?, 3)?;
                (
                    db_name(string(r, 2)?)?,
                    string(r, 3)?.to_owned(),
                    optional_string(r, 4)?,
                    r.contains_key(&5).then(|| texts(r, 5)).transpose()?,
                )
            } else {
                (
                    db_name(string(args, 1)?)?,
                    string(args, 2)?.to_owned(),
                    if method.contains("by_name") {
                        Some(string(args, 3)?)
                    } else {
                        None
                    },
                    if method.contains("by_name") {
                        None
                    } else {
                        Some(texts(args, 3)?)
                    },
                )
            };
            let values = partition_values(&catalog, &db, &table, name, values, 1)?;
            (
                vec![Fields::from([
                    (1, strings(values.iter().map(String::as_str))),
                    (2, Value::string(db)),
                    (3, Value::string(table)),
                ])],
                false,
                true,
                false,
            )
        } else {
            (vec![request(args)?.clone()], false, true, false)
        };
        // Defer catalog publication until every prepared partition is valid. Track only
        // newly created managed files so a failed batch cannot expose partial metadata.
        let mut created = Vec::new();
        let result = catalog.transaction::<_, anyhow::Error>(|cat| {
            let mut results = Vec::new();
            let mut seen = BTreeSet::new();
            for f in parts {
                let db = db_name(string(&f, 2)?)?;
                let name = string(&f, 3)?.to_ascii_lowercase();
                let values = texts(&f, 1)?;
                if !seen.insert((db.clone(), name.clone(), values.clone())) && !if_not_exists {
                    return Err(declared(2, "duplicate partition in request"));
                }
                let existed = cat
                    .table(&db, &name)
                    .is_some_and(|t| t.partitions.iter().any(|p| p.values == values));
                let value = add_partition(cat, &f, if_not_exists)?;
                if !existed {
                    let table = cat.table(&db, &name).context("table disappeared")?;
                    if !table.external {
                        let part = table
                            .partitions
                            .iter()
                            .find(|p| p.values == values)
                            .context("partition disappeared")?;
                        created.push(part.location.join(table.format.filename()));
                    }
                    results.push(value);
                }
            }
            Ok(results)
        });
        let results = match result {
            Ok(results) => results,
            Err(error) => {
                for path in created {
                    let _ = std::fs::remove_file(path);
                }
                return Err(error);
            }
        };
        return Ok(Some(if method == "add_partitions_req" {
            if need_result {
                object([(1, Value::List(STRUCT, results))])
            } else {
                Value::Struct(Fields::new())
            }
        } else if batch {
            Value::I32(i32::try_from(results.len())?)
        } else {
            results
                .into_iter()
                .next()
                .context("missing partition result")?
        }));
    }
    if method.starts_with("drop_partition") {
        if method == "drop_partitions_req" {
            let r = request(args)?;
            ensure_catalog(optional_string(r, 9)?, 2)?;
            let db = db_name(string(r, 1)?)?;
            let name = string(r, 2)?;
            let spec = struct_at(r, 3)?;
            ensure!(
                !spec.contains_key(&2),
                "partition expression drops are unsupported"
            );
            let if_exists = boolean(r, 5, true)?;
            let delete = boolean(r, 4, false)?;
            let names = texts(spec, 1)?;
            let mut parts = Vec::new();
            let mut seen = BTreeSet::new();
            let database = catalog
                .database(&db)
                .ok_or_else(|| declared(1, "database does not exist"))?
                .clone();
            let table = catalog
                .table(&db, name)
                .ok_or_else(|| declared(1, "table does not exist"))?
                .clone();
            for part_name in names {
                let values = partition_values(&catalog, &db, name, Some(&part_name), None, 1)?;
                if !seen.insert(values.clone()) {
                    continue;
                }
                let Some(part) = table.partitions.iter().find(|p| p.values == values) else {
                    if if_exists {
                        continue;
                    }
                    return Err(declared(1, "partition does not exist"));
                };
                if delete {
                    metadata::validate_drop_partition(&database, &table, part)?;
                }
                parts.push((part.clone(), partition_value(&database, &table, part)?));
            }
            catalog.transaction::<_, anyhow::Error>(|cat| {
                for (part, _) in &parts {
                    metadata::drop_partition(cat, &db, name, &part.values, false)?;
                }
                Ok(())
            })?;
            let mut results = Vec::new();
            for (part, value) in parts {
                if delete {
                    metadata::cleanup_dropped_partition(&database, &table, &part)?;
                }
                results.push(value);
            }
            return Ok(Some(if boolean(r, 8, true)? {
                object([(1, Value::List(STRUCT, results))])
            } else {
                Value::Struct(Fields::new())
            }));
        }
        let (db, name, part_name, values, delete) = if method == "drop_partition_req" {
            let r = request(args)?;
            ensure_catalog(optional_string(r, 1)?, 2)?;
            (
                db_name(string(r, 2)?)?,
                string(r, 3)?,
                optional_string(r, 4)?,
                r.contains_key(&5).then(|| texts(r, 5)).transpose()?,
                boolean(r, 6, false)?,
            )
        } else {
            (
                db_name(string(args, 1)?)?,
                string(args, 2)?,
                if method.contains("by_name") {
                    Some(string(args, 3)?)
                } else {
                    None
                },
                if method.contains("by_name") {
                    None
                } else {
                    Some(texts(args, 3)?)
                },
                boolean(args, 4, false)?,
            )
        };
        let values = partition_values(&catalog, &db, name, part_name, values, 1)?;
        if !catalog
            .table(&db, name)
            .is_some_and(|t| t.partitions.iter().any(|p| p.values == values))
        {
            return Err(declared(1, "partition does not exist"));
        }
        metadata::drop_partition(&mut catalog, &db, name, &values, delete)?;
        return Ok(Some(Value::Bool(true)));
    }
    bail!("unsupported HMS write method {method}")
}

#[cfg(test)]
mod tests {
    use super::*;

    fn call(root: &Path, method: &str, args: Fields) -> Fields {
        dispatch(
            &root.join("warehouse"),
            &root.join("catalog.json"),
            method,
            &args,
        )
        .unwrap()
    }
    fn table(name: &str, external: bool, path: Option<&str>) -> Value {
        let mut sd = Fields::from([
            (
                1,
                Value::List(
                    STRUCT,
                    vec![object([
                        (1, Value::string("id")),
                        (2, Value::string("int")),
                        (3, Value::string("comment")),
                    ])],
                ),
            ),
            (
                7,
                object([(
                    2,
                    Value::string("org.apache.hadoop.hive.serde2.lazy.LazySimpleSerDe"),
                )]),
            ),
        ]);
        if let Some(path) = path {
            sd.insert(2, Value::string(path));
        }
        object([
            (1, Value::string(name)),
            (2, Value::string("default")),
            (3, Value::string("owner")),
            (4, Value::I32(123)),
            (7, Value::Struct(sd)),
            (
                8,
                Value::List(
                    STRUCT,
                    vec![object([
                        (1, Value::string("day")),
                        (2, Value::string("string")),
                    ])],
                ),
            ),
            (
                12,
                Value::string(if external {
                    "EXTERNAL_TABLE"
                } else {
                    "MANAGED_TABLE"
                }),
            ),
        ])
    }
    fn part(value: &str) -> Value {
        object([
            (1, strings([value])),
            (2, Value::string("default")),
            (3, Value::string("events")),
            (7, string_map([("source", "test")])),
        ])
    }
    #[test]
    fn void_success_declared_exceptions_and_safe_external_drop() {
        let dir = tempfile::tempdir().unwrap();
        let external = dir.path().join("external");
        std::fs::create_dir(&external).unwrap();
        let sentinel = external.join("unowned.txt");
        std::fs::write(&sentinel, b"preserve").unwrap();
        let args = Fields::from([(1, table("events", true, external.to_str()))]);
        assert!(call(dir.path(), "create_table", args.clone()).is_empty());
        assert!(call(dir.path(), "create_table", args).contains_key(&1));
        let stored = Catalog::open(
            dir.path().join("catalog.json"),
            dir.path().join("warehouse"),
        )
        .unwrap();
        assert_eq!(
            stored.table("default", "events").unwrap().metadata.owner,
            "owner"
        );
        assert_eq!(
            stored
                .table("default", "events")
                .unwrap()
                .metadata
                .column_comments["id"],
            "comment"
        );
        drop(stored);
        let args = Fields::from([
            (1, Value::string("default")),
            (2, Value::string("events")),
            (3, Value::Bool(true)),
        ]);
        assert!(call(dir.path(), "drop_table", args.clone()).is_empty());
        assert!(call(dir.path(), "drop_table", args).contains_key(&1));
        assert_eq!(std::fs::read(sentinel).unwrap(), b"preserve");
    }
    #[test]
    fn add_batch_failure_rolls_back_metadata_and_generated_files() {
        let dir = tempfile::tempdir().unwrap();
        assert!(
            call(
                dir.path(),
                "create_table",
                Fields::from([(1, table("events", false, None))])
            )
            .is_empty()
        );
        assert!(
            call(
                dir.path(),
                "add_partition",
                Fields::from([(1, part("existing"))])
            )
            .contains_key(&0)
        );
        let result = call(
            dir.path(),
            "add_partitions",
            Fields::from([(1, Value::List(STRUCT, vec![part("new"), part("existing")]))]),
        );
        assert!(result.contains_key(&2));
        let stored = Catalog::open(
            dir.path().join("catalog.json"),
            dir.path().join("warehouse"),
        )
        .unwrap();
        let table = stored.table("default", "events").unwrap();
        assert_eq!(table.partitions.len(), 1);
        assert!(!table.location.join("day=new/data.tsv").exists());
        drop(stored);
        assert!(
            call(
                dir.path(),
                "add_partition",
                Fields::from([(1, part("new"))])
            )
            .contains_key(&0)
        );
    }
    #[test]
    fn malformed_uri_and_schema_are_rejected_without_panics() {
        assert!(local_path("file:///tmp/%\u{4e2d}").is_err());
        assert!(local_path("file:///tmp/%GG").is_err());
        let dir = tempfile::tempdir().unwrap();
        let mut f = table("bad", false, None).fields().unwrap().clone();
        f.insert(1, Value::string("../../escape"));
        assert!(
            call(
                dir.path(),
                "create_table",
                Fields::from([(1, Value::Struct(f))])
            )
            .contains_key(&2)
        );
    }
}
