//! Native Hive query execution and statement-level metadata lifecycle.
mod aggregate;
mod columnar;
pub mod control;
mod filter;
mod query;
mod storage;
mod text;
mod transaction;
mod types;

/// Shared statement-level storage operations for SQL and HMS clients.
pub mod metadata {
    pub use crate::storage::{
        add_partition, cleanup_dropped_partition, create as create_table, drop_partition,
        drop_table, validate_drop_partition,
    };
}
use anyhow::{Context, Result, ensure};
use hive_metastore::{Catalog, Column, DataType, StorageFormat, Table};
use hive_sql::{FileFormat, Name, Statement, Value};
use std::{cmp::Ordering, path::PathBuf};

type Output<'a> = dyn FnMut(&[String], &[DataType], Option<&[Value]>) -> Result<()> + 'a;

pub struct Session {
    transaction: Option<transaction::Transaction>,
    warehouse: PathBuf,
    metastore: PathBuf,
    user: String,
    database: String,
}

impl Session {
    pub fn new(warehouse: PathBuf, metastore: PathBuf, user: String) -> Self {
        Self {
            transaction: None,
            warehouse,
            metastore,
            user,
            database: "default".into(),
        }
    }

    fn catalog(&self, read_only: bool) -> Result<Catalog> {
        ensure!(
            !self.warehouse.as_os_str().is_empty(),
            "empty warehouse path"
        );
        ensure!(
            !self.warehouse.to_string_lossy().contains("://"),
            "managed warehouse requires a local path"
        );
        let warehouse = std::path::absolute(&self.warehouse)?;
        let check =
            || control::checkpoint().map_err(|e| hive_metastore::Error::Invalid(e.to_string()));
        let catalog = if read_only {
            Catalog::open_read_cancellable(&self.metastore, warehouse, check)
        } else {
            Catalog::open_cancellable(&self.metastore, warehouse, check)
        };
        control::checkpoint()?;
        Ok(catalog?)
    }

    pub fn database(&self) -> &str {
        &self.database
    }

    pub fn use_database(&mut self, name: &str) -> Result<()> {
        let catalog = self.catalog(true)?;
        self.database = catalog
            .database(name)
            .with_context(|| format!("unknown database {name}"))?
            .name
            .clone();
        Ok(())
    }

    /// Emit one header event (None) per result set followed by a borrowed slice per row.
    /// The catalog lock covers a single statement, including scans and staged writes.
    pub fn execute(
        &mut self,
        sql: &str,
        output: &mut impl FnMut(&[String], Option<&[Value]>) -> Result<()>,
    ) -> Result<()> {
        self.execute_typed(sql, &mut |names, _, row| output(names, row))
    }

    /// Result metadata remains available for empty result sets and all-NULL columns.
    pub fn execute_typed(&mut self, sql: &str, output: &mut Output<'_>) -> Result<()> {
        let statements = hive_sql::parse(sql)?;
        let single = statements.len() == 1;
        for (index, statement) in statements.into_iter().enumerate() {
            control::checkpoint()?;
            let mutating = matches!(
                statement,
                Statement::Use(_)
                    | Statement::StartTransaction { .. }
                    | Statement::Commit
                    | Statement::Rollback
                    | Statement::Compact { .. }
                    | Statement::CreateDatabase { .. }
                    | Statement::DropDatabase { .. }
                    | Statement::CreateTable { .. }
                    | Statement::DropTable { .. }
                    | Statement::AddPartition { .. }
                    | Statement::DropPartition { .. }
                    | Statement::Truncate { .. }
                    | Statement::DynamicInsert { .. }
                    | Statement::Insert { .. }
                    | Statement::InsertSelect { .. }
            );
            self.execute_one(statement, output, mutating)
                .with_context(|| format!("statement {}", index + 1))?;
            // HS2 submits one statement. A cancellation racing its successful
            // publication must never be reported to the client as a rollback.
            if single && mutating {
                control::mark_committed();
            }
        }
        Ok(())
    }

    fn execute_one(
        &mut self,
        statement: Statement,
        output: &mut Output<'_>,
        mutating: bool,
    ) -> Result<()> {
        match statement {
            Statement::StartTransaction { read_only } => {
                ensure!(self.transaction.is_none(), "transaction already active");
                self.transaction = Some(transaction::Transaction::begin(
                    &self.catalog(true)?,
                    read_only,
                )?);
                return Ok(());
            }
            Statement::Commit => {
                let tx = self.transaction.take().context("no active transaction")?;
                return tx.commit(self);
            }
            Statement::Rollback => {
                self.transaction.take().context("no active transaction")?;
                return Ok(());
            }
            _ => {}
        }
        if let Some(mut tx) = self.transaction.take() {
            let result = tx.run(self, statement, output, mutating);
            self.transaction = Some(tx);
            return result;
        }
        if let Statement::Use(name) = statement {
            return self.use_database(&name);
        }
        let mut catalog = self.catalog(!mutating)?;
        self.execute_in(statement, output, &mut catalog)
    }

    fn execute_in(
        &self,
        statement: Statement,
        output: &mut Output<'_>,
        catalog: &mut Catalog,
    ) -> Result<()> {
        let database = |name: &Name| {
            name.database
                .clone()
                .unwrap_or_else(|| self.database.clone())
        };
        match statement {
            Statement::Use(_)
            | Statement::Commit
            | Statement::Rollback
            | Statement::StartTransaction { .. } => unreachable!(),
            Statement::Compact { name, major } => {
                storage::compact(catalog, &database(&name), &name.name, major)?
            }
            Statement::CreateDatabase {
                name,
                if_not_exists,
            } => {
                catalog.create_database(&name, None, if_not_exists)?;
            }
            Statement::DropDatabase { name, if_exists } => {
                ensure!(
                    !name.eq_ignore_ascii_case(&self.database),
                    "cannot drop the current database"
                );
                catalog.drop_database(&name, if_exists)?;
            }
            Statement::CreateTable {
                name,
                format,
                columns,
                if_not_exists,
                partition_columns,
                external,
                location,
                delimiter,
                mut properties,
            } => {
                let db = database(&name);
                if if_not_exists && catalog.table(&db, &name.name).is_some() {
                    return Ok(());
                }
                if let Some(delimiter) = delimiter {
                    properties.insert("field.delim".into(), delimiter);
                }
                let table = Table {
                    metadata: Default::default(),
                    name: name.name,
                    format: match format {
                        FileFormat::TextFile => StorageFormat::TextFile,
                        FileFormat::Orc => StorageFormat::Orc,
                        FileFormat::Parquet => StorageFormat::Parquet,
                    },
                    columns: columns_from_sql(columns)?,
                    partition_keys: columns_from_sql(partition_columns)?,
                    partitions: Vec::new(),
                    properties,
                    external,
                    location: PathBuf::new(),
                };
                storage::create(catalog, &db, table, location)?;
            }
            Statement::DropTable { name, if_exists } => {
                storage::drop_table(catalog, &database(&name), &name.name, if_exists)?;
            }
            Statement::AddPartition {
                name,
                if_not_exists,
                partition,
                location,
            } => {
                storage::add_partition(
                    catalog,
                    &database(&name),
                    &name.name,
                    partition,
                    location,
                    if_not_exists,
                )?;
            }
            Statement::ShowDatabases => {
                list(
                    output,
                    "database_name",
                    catalog.database_names().map(str::to_owned),
                )?;
            }
            Statement::DropPartition {
                name,
                if_exists,
                partition,
            } => {
                let db = database(&name);
                let table = lookup(catalog, &db, &name.name)?;
                let part = storage::partition_spec(table, partition, None)?;
                if !if_exists || table.partitions.iter().any(|p| p.values == part.values) {
                    storage::drop_partition(catalog, &db, &name.name, &part.values, true)?;
                }
            }
            Statement::Truncate { name, partition } => {
                storage::truncate(catalog, &database(&name), &name.name, partition)?;
            }
            Statement::DynamicInsert {
                name,
                partition,
                dynamic,
                overwrite,
                query,
            } => {
                let db = database(&name);
                let table = lookup(catalog, &db, &name.name)?;
                let mut groups = storage::DynamicPartitions::new(table, partition, dynamic)?;
                self.select(catalog, *query, &mut |columns, _, row| {
                    if let Some(row) = row {
                        groups.push(row)?;
                    } else {
                        ensure!(
                            columns.len() == groups.width(),
                            "dynamic insert column count mismatch"
                        );
                    }
                    Ok(())
                })?;
                let writes = groups.finish();
                storage::publish_partitions(catalog, &db, &name.name, writes, overwrite)?;
            }
            Statement::ShowTables { database } => {
                list(
                    output,
                    "tab_name",
                    catalog.table_names(database.as_deref().unwrap_or(&self.database))?,
                )?;
            }
            Statement::ShowPartitions(name) => {
                let table = lookup(catalog, &database(&name), &name.name)?;
                ensure!(!table.partition_keys.is_empty(), "table is not partitioned");
                let mut names: Vec<_> = table
                    .partitions
                    .iter()
                    .map(|part| hive_metastore::partition_name(table, &part.values))
                    .collect();
                names.sort();
                list(output, "partition", names)?;
            }
            Statement::Describe(name) => {
                let table = lookup(catalog, &database(&name), &name.name)?;
                let header = ["col_name".into(), "data_type".into(), "comment".into()];
                let types = [DataType::String, DataType::String, DataType::String];
                output(&header, &types, None)?;
                for column in table.columns.iter().chain(&table.partition_keys) {
                    output(
                        &header,
                        &types,
                        Some(&[
                            Value::String(column.name.clone()),
                            Value::String(column.data_type.as_sql().to_ascii_lowercase()),
                            Value::String(String::new()),
                        ]),
                    )?;
                }
            }
            Statement::Insert {
                name,
                partition,
                overwrite,
                rows,
            } => {
                storage::insert(
                    catalog,
                    &self.user,
                    &database(&name),
                    &name.name,
                    partition,
                    overwrite,
                    |_, _, write| {
                        for row in rows {
                            control::checkpoint()?;
                            write(&row)?;
                        }
                        Ok(())
                    },
                )?;
            }
            Statement::InsertSelect {
                name,
                partition,
                overwrite,
                query,
            } => {
                storage::insert(
                    catalog,
                    &self.user,
                    &database(&name),
                    &name.name,
                    partition,
                    overwrite,
                    |catalog, table, write| {
                        self.select(catalog, *query, &mut |columns, _, row| {
                            ensure!(
                                columns.len() == table.columns.len(),
                                "INSERT SELECT column count mismatch"
                            );
                            if let Some(row) = row {
                                write(row)?;
                            }
                            Ok(())
                        })
                    },
                )?;
            }
            select @ (Statement::Select { .. }
            | Statement::Union { .. }
            | Statement::With { .. }
            | Statement::Constants(_)
            | Statement::Expressions(_)) => self.select(catalog, select, output)?,
        }
        Ok(())
    }

    fn select(&self, catalog: &Catalog, query: Statement, output: &mut Output<'_>) -> Result<()> {
        if let Statement::Expressions(projections) = query {
            return query::run(
                catalog,
                &self.database,
                &self.user,
                Statement::Expressions(projections),
                output,
            );
        }
        if let Statement::Constants(values) = query {
            let mut names = Vec::new();
            let mut types = Vec::new();
            let mut row = Vec::new();
            for (index, (value, alias)) in values.into_iter().enumerate() {
                names.push(alias.unwrap_or_else(|| format!("_c{index}")));
                types.push(match value {
                    Value::Integer(v) if i32::try_from(v).is_ok() => DataType::Int,
                    Value::Integer(_) => DataType::BigInt,
                    Value::Float(_) => DataType::Double,
                    Value::Boolean(_) => DataType::Boolean,
                    Value::String(_) | Value::Null => DataType::String,
                    _ => types::value_type(&value),
                });
                row.push(value);
            }
            output(&names, &types, None)?;
            return output(&names, &types, Some(&row));
        }
        query::run(catalog, &self.database, &self.user, query, output)
    }
}

fn columns_from_sql(columns: Vec<hive_sql::Column>) -> Result<Vec<Column>> {
    columns
        .into_iter()
        .map(|c| {
            Ok(Column {
                name: c.name,
                data_type: text::data_type(&c.data_type)?,
            })
        })
        .collect()
}

fn lookup<'a>(catalog: &'a Catalog, db: &str, name: &str) -> Result<&'a Table> {
    catalog
        .table(db, name)
        .with_context(|| format!("unknown table {db}.{name}"))
}

fn list(
    output: &mut Output<'_>,
    column: &str,
    names: impl IntoIterator<Item = String>,
) -> Result<()> {
    let header = [column.to_owned()];
    output(&header, &[DataType::String], None)?;
    for name in names {
        output(&header, &[DataType::String], Some(&[Value::String(name)]))?;
    }
    Ok(())
}

// Each input column has a single validated, finite type. NULL sorts first for ASC.
fn compare(left: &Value, right: &Value) -> Ordering {
    match (left, right) {
        (Value::Null, Value::Null) => Ordering::Equal,
        (Value::Null, _) => Ordering::Less,
        (_, Value::Null) => Ordering::Greater,
        (Value::String(a), Value::String(b)) => a.cmp(b),
        (Value::Integer(a), Value::Integer(b)) => a.cmp(b),
        (Value::Boolean(a), Value::Boolean(b)) => a.cmp(b),
        (Value::Float(a), Value::Float(b)) => a.partial_cmp(b).expect("finite values"),
        (Value::Decimal(a), Value::Decimal(b)) => types::compare_decimal(*a, *b),
        (Value::Date(a), Value::Date(b)) | (Value::Timestamp(a), Value::Timestamp(b)) => a.cmp(b),
        (Value::Array(a), Value::Array(b)) => a
            .iter()
            .zip(b)
            .map(|(a, b)| compare(a, b))
            .find(|o| !o.is_eq())
            .unwrap_or_else(|| a.len().cmp(&b.len())),
        (Value::Map(a), Value::Map(b)) => a
            .iter()
            .zip(b)
            .map(|((ka, va), (kb, vb))| compare(ka, kb).then_with(|| compare(va, vb)))
            .find(|o| !o.is_eq())
            .unwrap_or_else(|| a.len().cmp(&b.len())),
        (Value::Struct(a), Value::Struct(b)) => a
            .iter()
            .zip(b)
            .map(|((_, a), (_, b))| compare(a, b))
            .find(|o| !o.is_eq())
            .unwrap_or_else(|| a.len().cmp(&b.len())),
        _ => unreachable!("column types are checked during binding"),
    }
}
