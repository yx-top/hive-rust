//! JDBC result schemas and primitive type attributes from Hive 4.2.1 metadata operations.
use super::*;
use hive_metastore::Catalog;
use regex::Regex;
use std::path::Path;

pub(super) struct Metadata {
    pub kind: i32,
    pub names: Vec<String>,
    pub types: Vec<DataType>,
    pub rows: Vec<Vec<SqlValue>>,
    pub bytes: usize,
    limit: usize,
}

impl Metadata {
    fn new(kind: i32, columns: &[(&str, DataType)], available: usize) -> Result<Self> {
        let names = columns
            .iter()
            .map(|(name, _)| (*name).to_owned())
            .collect::<Vec<_>>();
        let bytes = metadata_bytes(&names)?;
        let limit = available.min(MAX_OPERATION_BYTES);
        ensure!(bytes <= limit, "metadata operation exceeds byte limit");
        Ok(Self {
            kind,
            names,
            types: columns.iter().map(|(_, kind)| kind.clone()).collect(),
            rows: Vec::new(),
            bytes,
            limit,
        })
    }

    fn push(&mut self, row: Vec<SqlValue>) -> Result<()> {
        ensure!(
            row.len() == self.types.len(),
            "metadata row has inconsistent column count"
        );
        ensure!(
            self.rows.len() < MAX_ROWS,
            "metadata operation exceeds row limit"
        );
        let bytes = std::mem::size_of_val(row.as_slice())
            + std::mem::size_of::<Vec<SqlValue>>()
            + row
                .iter()
                .map(|cell| match cell {
                    SqlValue::String(text) => text.len(),
                    _ => 0,
                })
                .sum::<usize>();
        self.bytes = self
            .bytes
            .checked_add(bytes)
            .context("metadata operation byte count overflow")?;
        ensure!(
            self.bytes <= self.limit,
            "metadata operation exceeds byte limit"
        );
        self.rows.push(row);
        Ok(())
    }
}

fn text(value: impl Into<String>) -> SqlValue {
    SqlValue::String(value.into())
}
fn number(value: i32) -> SqlValue {
    SqlValue::Integer(i64::from(value))
}
fn optional(value: Option<i32>) -> SqlValue {
    value.map(number).unwrap_or(SqlValue::Null)
}

fn pattern(request: &Fields, field: i16, schema: bool) -> Result<Regex> {
    let raw = request.get(&field).map(Value::as_str).transpose()?;
    let raw = match raw {
        None | Some("") if schema => "%",
        None => "%",
        Some(raw) => raw,
    };
    ensure!(raw.len() <= 4096, "metadata pattern exceeds 4096 bytes");
    let mut expression = String::from("(?is)\\A");
    let mut characters = raw.chars();
    while let Some(character) = characters.next() {
        match character {
            '%' => expression.push_str(".*"),
            '_' => expression.push('.'),
            '\\' => expression.push_str(&regex::escape(
                &characters.next().unwrap_or('\\').to_string(),
            )),
            other => expression.push_str(&regex::escape(&other.to_string())),
        }
    }
    expression.push_str("\\z");
    Ok(Regex::new(&expression)?)
}

fn sql_type(kind: &DataType) -> i32 {
    match kind {
        DataType::Null => 0,
        DataType::Boolean => 16,
        DataType::TinyInt => -6,
        DataType::SmallInt => 5,
        DataType::Int => 4,
        DataType::BigInt => -5,
        DataType::Float => 6,
        DataType::Double => 8,
        DataType::String => 12,
        DataType::Decimal { .. } => 3,
        DataType::Date => 91,
        DataType::Timestamp => 93,
        DataType::Array(_) => 2003,
        DataType::Map(_, _) => 2000,
        DataType::Struct(_) => 2002,
    }
}

fn precision(kind: &DataType) -> Option<i32> {
    match kind {
        DataType::Null => Some(0),
        DataType::TinyInt => Some(3),
        DataType::SmallInt => Some(5),
        DataType::Int => Some(10),
        DataType::BigInt => Some(19),
        DataType::Float => Some(7),
        DataType::Double => Some(15),
        DataType::Decimal { precision, .. } => Some(i32::from(*precision)),
        DataType::Date => Some(10),
        DataType::Timestamp => Some(29),
        _ => None,
    }
}

fn decimals(kind: &DataType) -> Option<i32> {
    match kind {
        DataType::String => None,
        DataType::Float => Some(7),
        DataType::Double => Some(15),
        DataType::Decimal { scale, .. } => Some(i32::from(*scale)),
        DataType::Timestamp => Some(9),
        _ => Some(0),
    }
}

pub(super) fn build(
    method: &str,
    request: &Fields,
    warehouse: &Path,
    metastore: &Path,
    available: usize,
) -> Result<Metadata> {
    use DataType::{Boolean as B, Int as I, SmallInt as H, String as S, TinyInt as T};
    // Hive 4.2.1 has no JDBC catalogs. Its schema/table operations ignore the
    // catalog selector, use an empty catalog name, and GetColumns uses NULL.
    if let Some(catalog) = request.get(&2) {
        catalog.as_str()?;
    }
    match method {
        "GetCatalogs" => Metadata::new(2, &[("TABLE_CAT", S)], available),
        "GetTableTypes" => {
            let mut result = Metadata::new(5, &[("TABLE_TYPE", S)], available)?;
            for kind in ["MATERIALIZED_VIEW", "TABLE", "VIEW"] {
                result.push(vec![text(kind)])?;
            }
            Ok(result)
        }
        "GetTypeInfo" => {
            let mut result = Metadata::new(
                1,
                &[
                    ("TYPE_NAME", S),
                    ("DATA_TYPE", I),
                    ("PRECISION", I),
                    ("LITERAL_PREFIX", S),
                    ("LITERAL_SUFFIX", S),
                    ("CREATE_PARAMS", S),
                    ("NULLABLE", H),
                    ("CASE_SENSITIVE", B),
                    ("SEARCHABLE", H),
                    ("UNSIGNED_ATTRIBUTE", B),
                    ("FIXED_PREC_SCALE", B),
                    ("AUTO_INCREMENT", B),
                    ("LOCAL_TYPE_NAME", S),
                    ("MINIMUM_SCALE", H),
                    ("MAXIMUM_SCALE", H),
                    ("SQL_DATA_TYPE", I),
                    ("SQL_DATETIME_SUB", I),
                    ("NUM_PREC_RADIX", I),
                ],
                available,
            )?;
            for kind in [
                DataType::Boolean,
                DataType::TinyInt,
                DataType::SmallInt,
                DataType::Int,
                DataType::BigInt,
                DataType::Float,
                DataType::Double,
                DataType::String,
                DataType::Decimal {
                    precision: 38,
                    scale: 0,
                },
                DataType::Date,
                DataType::Timestamp,
                DataType::Array(Box::new(DataType::String)),
                DataType::Map(Box::new(DataType::String), Box::new(DataType::String)),
                DataType::Struct(vec![("field".into(), DataType::String)]),
            ] {
                let numeric = kind.is_numeric();
                let name = match kind {
                    DataType::Decimal { .. } => "DECIMAL".into(),
                    DataType::Array(_) => "ARRAY".into(),
                    DataType::Map(_, _) => "MAP".into(),
                    DataType::Struct(_) => "STRUCT".into(),
                    _ => kind.as_sql(),
                };
                result.push(vec![
                    text(name),
                    number(sql_type(&kind)),
                    optional(precision(&kind)),
                    SqlValue::Null,
                    SqlValue::Null,
                    if matches!(kind, DataType::Decimal { .. }) {
                        text("precision,scale")
                    } else {
                        SqlValue::Null
                    },
                    number(1),
                    SqlValue::Boolean(kind == DataType::String),
                    number(3),
                    SqlValue::Boolean(!numeric),
                    SqlValue::Boolean(false),
                    SqlValue::Boolean(false),
                    SqlValue::Null,
                    number(0),
                    number(if matches!(kind, DataType::Decimal { .. }) {
                        38
                    } else if kind == DataType::Timestamp {
                        9
                    } else {
                        0
                    }),
                    SqlValue::Null,
                    SqlValue::Null,
                    optional(numeric.then_some(10)),
                ])?;
            }
            Ok(result)
        }
        "GetSchemas" => {
            let schema = pattern(request, 3, true)?;
            let mut result =
                Metadata::new(3, &[("TABLE_SCHEM", S), ("TABLE_CATALOG", S)], available)?;
            let catalog = Catalog::open_read_cancellable(metastore, warehouse, || Ok(()))?;
            for database in catalog
                .databases
                .values()
                .filter(|db| schema.is_match(&db.name))
            {
                result.push(vec![text(&database.name), text("")])?;
            }
            Ok(result)
        }
        "GetTables" => {
            let schema = pattern(request, 3, true)?;
            let table = pattern(request, 4, false)?;
            let allow_tables = match request.get(&5) {
                None => true,
                Some(Value::List(11, values)) => {
                    let values = values
                        .iter()
                        .map(Value::as_str)
                        .collect::<Result<Vec<_>>>()?;
                    // Hive's HMS getTableMeta omits its type predicate for an empty list.
                    values.is_empty()
                        || values
                            .iter()
                            .any(|value| value.trim().eq_ignore_ascii_case("TABLE"))
                }
                _ => bail!("tableTypes must be a string list"),
            };
            let mut result = Metadata::new(
                4,
                &[
                    ("TABLE_CAT", S),
                    ("TABLE_SCHEM", S),
                    ("TABLE_NAME", S),
                    ("TABLE_TYPE", S),
                    ("REMARKS", S),
                    ("TYPE_CAT", S),
                    ("TYPE_SCHEM", S),
                    ("TYPE_NAME", S),
                    ("SELF_REFERENCING_COL_NAME", S),
                    ("REF_GENERATION", S),
                ],
                available,
            )?;
            let catalog = Catalog::open_read_cancellable(metastore, warehouse, || Ok(()))?;
            for database in catalog
                .databases
                .values()
                .filter(|db| allow_tables && schema.is_match(&db.name))
            {
                for item in database
                    .tables
                    .values()
                    .filter(|item| table.is_match(&item.name))
                {
                    result.push(vec![
                        text(""),
                        text(&database.name),
                        text(&item.name),
                        text("TABLE"),
                        item.properties
                            .get("comment")
                            .map(text)
                            .unwrap_or(SqlValue::Null),
                        SqlValue::Null,
                        SqlValue::Null,
                        SqlValue::Null,
                        SqlValue::Null,
                        SqlValue::Null,
                    ])?;
                }
            }
            Ok(result)
        }
        "GetColumns" => {
            let schema = pattern(request, 3, true)?;
            let table = pattern(request, 4, false)?;
            let column = pattern(request, 5, false)?;
            let mut result = Metadata::new(
                6,
                &[
                    ("TABLE_CAT", S),
                    ("TABLE_SCHEM", S),
                    ("TABLE_NAME", S),
                    ("COLUMN_NAME", S),
                    ("DATA_TYPE", I),
                    ("TYPE_NAME", S),
                    ("COLUMN_SIZE", I),
                    ("BUFFER_LENGTH", T),
                    ("DECIMAL_DIGITS", I),
                    ("NUM_PREC_RADIX", I),
                    ("NULLABLE", I),
                    ("REMARKS", S),
                    ("COLUMN_DEF", S),
                    ("SQL_DATA_TYPE", I),
                    ("SQL_DATETIME_SUB", I),
                    ("CHAR_OCTET_LENGTH", I),
                    ("ORDINAL_POSITION", I),
                    ("IS_NULLABLE", S),
                    ("SCOPE_CATALOG", S),
                    ("SCOPE_SCHEMA", S),
                    ("SCOPE_TABLE", S),
                    ("SOURCE_DATA_TYPE", H),
                    ("IS_AUTO_INCREMENT", S),
                ],
                available,
            )?;
            let catalog = Catalog::open_read_cancellable(metastore, warehouse, || Ok(()))?;
            for database in catalog
                .databases
                .values()
                .filter(|db| schema.is_match(&db.name))
            {
                for table_metadata in database
                    .tables
                    .values()
                    .filter(|item| table.is_match(&item.name))
                {
                    for (index, item) in table_metadata
                        .columns
                        .iter()
                        .chain(&table_metadata.partition_keys)
                        .enumerate()
                        .filter(|(_, item)| column.is_match(&item.name))
                    {
                        let kind = &item.data_type;
                        let size = if *kind == DataType::String {
                            Some(i32::MAX)
                        } else {
                            precision(kind)
                        };
                        result.push(vec![
                            SqlValue::Null,
                            text(&database.name),
                            text(&table_metadata.name),
                            text(&item.name),
                            number(sql_type(kind)),
                            text(kind.as_sql()),
                            optional(size),
                            SqlValue::Null,
                            optional(decimals(kind)),
                            optional(precision(kind).map(|_| 10)),
                            number(1),
                            table_metadata
                                .metadata
                                .column_comments
                                .get(&item.name)
                                .map(text)
                                .unwrap_or(SqlValue::Null),
                            SqlValue::Null,
                            SqlValue::Null,
                            SqlValue::Null,
                            SqlValue::Null,
                            number(i32::try_from(index + 1)?),
                            text("YES"),
                            SqlValue::Null,
                            SqlValue::Null,
                            SqlValue::Null,
                            SqlValue::Null,
                            text("NO"),
                        ])?;
                    }
                }
            }
            Ok(result)
        }
        _ => bail!("unsupported metadata operation"),
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn jdbc_patterns_escape_metacharacters_and_preserve_empty_identifier() {
        let request = fields([(3, Value::string(r"foo\_%"))]);
        let matcher = pattern(&request, 3, true).unwrap();
        assert!(matcher.is_match("FOO_one"));
        assert!(!matcher.is_match("fooXone"));
        let request = fields([(3, Value::string("a.b"))]);
        let matcher = pattern(&request, 3, true).unwrap();
        assert!(matcher.is_match("a.b"));
        assert!(!matcher.is_match("axb"));
        let request = fields([(3, Value::string(""))]);
        assert!(pattern(&request, 3, true).unwrap().is_match("default"));
        assert!(!pattern(&request, 3, false).unwrap().is_match("default"));
    }

    #[test]
    fn metadata_schemas_match_421_types_and_enforce_memory_limits() {
        let root = tempfile::tempdir().unwrap();
        let warehouse = root.path().join("warehouse");
        let catalog = root.path().join("catalog.json");
        let types = build(
            "GetTypeInfo",
            &Fields::new(),
            &warehouse,
            &catalog,
            MAX_CONNECTION_BYTES,
        )
        .unwrap();
        assert_eq!(types.kind, 1);
        assert_eq!(types.names.len(), 18);
        assert_eq!(types.types[1], DataType::Int);
        assert_eq!(types.types[6], DataType::SmallInt);
        assert_eq!(types.types[7], DataType::Boolean);
        assert_eq!(types.rows.len(), 14);
        let float = types
            .rows
            .iter()
            .find(|row| row[0] == text("FLOAT"))
            .unwrap();
        assert_eq!(float[1], number(6));
        assert_eq!(float[2], number(7));
        assert_eq!(float[17], number(10));
        assert!(build("GetTypeInfo", &Fields::new(), &warehouse, &catalog, 1).is_err());
        let columns = build(
            "GetColumns",
            &Fields::new(),
            &warehouse,
            &catalog,
            MAX_CONNECTION_BYTES,
        )
        .unwrap();
        assert_eq!(columns.names.len(), 23);
        assert_eq!(columns.types[7], DataType::TinyInt);
        assert_eq!(columns.types[21], DataType::SmallInt);
    }
}
