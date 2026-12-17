//! Native ORC and Parquet rows, exchanged with execution as primitive SQL values.
use anyhow::{Context, Result, bail, ensure};
use arrow::{
    array::{
        Array, ArrayRef, BooleanArray, Float32Array, Float64Array, Int8Array, Int16Array,
        Int32Array, Int64Array, LargeStringArray, StringArray, StringViewArray,
    },
    datatypes::{DataType as ArrowType, Field, Schema, SchemaRef},
    record_batch::RecordBatch,
};
use hive_metastore::{DataType, StorageFormat, Table};
use hive_sql::Value;
use parquet::{
    arrow::{ArrowWriter as ParquetWriter, arrow_reader::ParquetRecordBatchReaderBuilder},
    file::properties::WriterProperties,
};
use std::{fs::File, io::Seek, sync::Arc};

const BATCH_ROWS: usize = 1024;
const BATCH_BYTES: usize = 8 * 1024 * 1024;
const MAX_ROW_BYTES: usize = 8 * 1024 * 1024;
mod extended;
mod orc_extended;

fn arrow_type(data_type: &DataType) -> ArrowType {
    match data_type {
        DataType::Boolean => ArrowType::Boolean,
        DataType::TinyInt => ArrowType::Int8,
        DataType::SmallInt => ArrowType::Int16,
        DataType::Int => ArrowType::Int32,
        DataType::BigInt => ArrowType::Int64,
        DataType::Float => ArrowType::Float32,
        DataType::Double => ArrowType::Float64,
        DataType::String => ArrowType::Utf8,
        _ => extended::arrow_type(data_type),
    }
}

fn schema(table: &Table) -> SchemaRef {
    Arc::new(Schema::new(
        table
            .columns
            .iter()
            .map(|column| Field::new(&column.name, arrow_type(&column.data_type), true))
            .collect::<Vec<_>>(),
    ))
}

fn check_schema(actual: &Schema, table: &Table) -> Result<()> {
    ensure!(
        actual.fields().len() == table.columns.len(),
        "columnar file has {} columns, table expects {}",
        actual.fields().len(),
        table.columns.len()
    );
    for (field, column) in actual.fields().iter().zip(&table.columns) {
        ensure!(
            field.name().eq_ignore_ascii_case(&column.name),
            "columnar file column {} does not match table column {}",
            field.name(),
            column.name
        );
        let compatible = extended::compatible(field.data_type(), &column.data_type)
            || (column.data_type == DataType::String
                && matches!(
                    field.data_type(),
                    ArrowType::LargeUtf8 | ArrowType::Utf8View
                ));
        ensure!(
            compatible,
            "columnar file column {} has type {}, expected {}",
            column.name,
            field.data_type(),
            column.data_type.as_sql()
        );
    }
    Ok(())
}

fn array_ref<T: Array + 'static>(array: &dyn Array) -> Result<&T> {
    array
        .as_any()
        .downcast_ref::<T>()
        .context("columnar array does not match its declared type")
}

fn cell(array: &dyn Array, row: usize, data_type: &DataType) -> Result<Value> {
    if array.is_null(row) {
        return Ok(Value::Null);
    }
    let value = match data_type {
        DataType::Boolean => Value::Boolean(array_ref::<BooleanArray>(array)?.value(row)),
        DataType::TinyInt => Value::Integer(i64::from(array_ref::<Int8Array>(array)?.value(row))),
        DataType::SmallInt => Value::Integer(i64::from(array_ref::<Int16Array>(array)?.value(row))),
        DataType::Int => Value::Integer(i64::from(array_ref::<Int32Array>(array)?.value(row))),
        DataType::BigInt => Value::Integer(array_ref::<Int64Array>(array)?.value(row)),
        DataType::Float => Value::Float(f64::from(array_ref::<Float32Array>(array)?.value(row))),
        DataType::Double => Value::Float(array_ref::<Float64Array>(array)?.value(row)),
        DataType::String => {
            let value = match array.data_type() {
                ArrowType::Utf8 => array_ref::<StringArray>(array)?.value(row),
                ArrowType::LargeUtf8 => array_ref::<LargeStringArray>(array)?.value(row),
                ArrowType::Utf8View => array_ref::<StringViewArray>(array)?.value(row),
                _ => bail!("unsupported columnar string representation"),
            };
            ensure!(
                value.len() <= MAX_ROW_BYTES,
                "columnar string exceeds row limit"
            );
            Value::String(value.to_owned())
        }
        _ => extended::cell(array, row, data_type)?,
    };
    crate::text::coerce(&value, data_type)
}

fn row_bytes(row: &[Value]) -> Result<usize> {
    row.iter().try_fold(0usize, |bytes, value| {
        let payload = value.heap_bytes();
        bytes
            .checked_add(std::mem::size_of::<Value>())
            .and_then(|bytes| bytes.checked_add(payload))
            .context("columnar row size overflow")
    })
}

fn visit_batch(
    batch: &RecordBatch,
    table: &Table,
    filter: Option<&crate::filter::Filter>,
    visit: &mut dyn FnMut(Vec<Value>) -> Result<bool>,
) -> Result<bool> {
    check_schema(batch.schema().as_ref(), table)?;
    let selected = filter.map(|f| f.batch_mask(batch)).transpose()?.flatten();
    for index in 0..batch.num_rows() {
        if index % 1024 == 0 {
            crate::control::checkpoint()?;
        }
        if selected
            .as_ref()
            .is_some_and(|m| m.is_null(index) || !m.value(index))
        {
            continue;
        }
        let mut row = Vec::with_capacity(table.columns.len());
        let mut bytes = 0;
        for (array, column) in batch.columns().iter().zip(&table.columns) {
            let value = cell(array.as_ref(), index, &column.data_type)?;
            bytes += row_bytes(std::slice::from_ref(&value))?;
            ensure!(bytes <= MAX_ROW_BYTES, "columnar row exceeds size limit");
            row.push(value);
        }
        if !visit(row)? {
            return Ok(false);
        }
    }
    Ok(true)
}

/// Return false if the visitor stops, or true when the file is exhausted.
pub fn read(
    file: File,
    table: &Table,
    visit: &mut dyn FnMut(Vec<Value>) -> Result<bool>,
) -> Result<bool> {
    read_filtered(file, table, None, visit)
}
pub fn read_filtered(
    file: File,
    table: &Table,
    filter: Option<&crate::filter::Filter>,
    visit: &mut dyn FnMut(Vec<Value>) -> Result<bool>,
) -> Result<bool> {
    match table.format {
        StorageFormat::Orc => {
            let builder = orc_rust::ArrowReaderBuilder::try_new(file)?;
            check_schema(builder.schema().as_ref(), table)?;
            for batch in builder.with_batch_size(BATCH_ROWS).build() {
                if !visit_batch(&batch?, table, filter, visit)? {
                    return Ok(false);
                }
            }
        }
        StorageFormat::Parquet => {
            let builder = ParquetRecordBatchReaderBuilder::try_new(file)?;
            check_schema(builder.schema().as_ref(), table)?;
            for batch in builder.with_batch_size(BATCH_ROWS).build()? {
                if !visit_batch(&batch?, table, filter, visit)? {
                    return Ok(false);
                }
            }
        }
        StorageFormat::TextFile => bail!("TEXTFILE must use the text row decoder"),
    }
    Ok(true)
}

fn record_batch(rows: &[Vec<Value>], schema: SchemaRef, table: &Table) -> Result<RecordBatch> {
    let mut arrays = Vec::<ArrayRef>::with_capacity(table.columns.len());
    for (index, column) in table.columns.iter().enumerate() {
        // Every value was checked against the table type before it was buffered.
        let integers = || {
            rows.iter().map(|row| match row[index] {
                Value::Null => None,
                Value::Integer(value) => Some(value),
                _ => unreachable!("validated integer row"),
            })
        };
        let floats = || {
            rows.iter().map(|row| match row[index] {
                Value::Null => None,
                Value::Float(value) => Some(value),
                _ => unreachable!("validated floating point row"),
            })
        };
        let array: ArrayRef = match column.data_type {
            DataType::Boolean => Arc::new(BooleanArray::from(
                rows.iter()
                    .map(|row| match row[index] {
                        Value::Null => None,
                        Value::Boolean(value) => Some(value),
                        _ => unreachable!("validated boolean row"),
                    })
                    .collect::<Vec<_>>(),
            )),
            DataType::TinyInt => Arc::new(Int8Array::from(
                integers()
                    .map(|value| value.map(|value| value as i8))
                    .collect::<Vec<_>>(),
            )),
            DataType::SmallInt => Arc::new(Int16Array::from(
                integers()
                    .map(|value| value.map(|value| value as i16))
                    .collect::<Vec<_>>(),
            )),
            DataType::Int => Arc::new(Int32Array::from(
                integers()
                    .map(|value| value.map(|value| value as i32))
                    .collect::<Vec<_>>(),
            )),
            DataType::BigInt => Arc::new(Int64Array::from(integers().collect::<Vec<_>>())),
            DataType::Float => Arc::new(Float32Array::from(
                floats()
                    .map(|value| value.map(|value| value as f32))
                    .collect::<Vec<_>>(),
            )),
            DataType::Double => Arc::new(Float64Array::from(floats().collect::<Vec<_>>())),
            DataType::String => Arc::new(StringArray::from(
                rows.iter()
                    .map(|row| match &row[index] {
                        Value::Null => None,
                        Value::String(value) => Some(value.as_str()),
                        _ => unreachable!("validated string row"),
                    })
                    .collect::<Vec<_>>(),
            )),
            _ => extended::array(
                &rows.iter().map(|row| &row[index]).collect::<Vec<_>>(),
                &column.data_type,
            )?,
        };
        arrays.push(array);
    }
    Ok(RecordBatch::try_new(schema, arrays)?)
}

fn write_batches(
    table: &Table,
    schema: SchemaRef,
    generate: impl FnOnce(&mut dyn FnMut(&[Value]) -> Result<()>) -> Result<()>,
    mut write_batch: impl FnMut(&RecordBatch) -> Result<()>,
) -> Result<()> {
    let mut rows = Vec::<Vec<Value>>::new();
    let mut bytes = 0usize;
    generate(&mut |row| {
        ensure!(
            row.len() == table.columns.len(),
            "columnar row column count mismatch"
        );
        let size = row_bytes(row)?;
        ensure!(size <= MAX_ROW_BYTES, "columnar row exceeds size limit");
        if !rows.is_empty() && (rows.len() >= BATCH_ROWS || bytes + size > BATCH_BYTES) {
            write_batch(&record_batch(&rows, schema.clone(), table)?)?;
            rows.clear();
            bytes = 0;
        }
        rows.push(
            row.iter()
                .zip(&table.columns)
                .map(|(value, column)| crate::text::coerce(value, &column.data_type))
                .collect::<Result<Vec<_>>>()?,
        );
        bytes += size;
        Ok(())
    })?;
    if !rows.is_empty() {
        write_batch(&record_batch(&rows, schema, table)?)?;
    }
    Ok(())
}

/// Encode a fresh file. Callers use a staging file when publishing table updates.
/// Empty input still produces a valid file with the complete table schema.
pub fn write(
    file: &mut File,
    table: &Table,
    generate: impl FnOnce(&mut dyn FnMut(&[Value]) -> Result<()>) -> Result<()>,
) -> Result<()> {
    ensure!(
        !table.columns.is_empty(),
        "columnar table must contain columns"
    );
    ensure!(
        table.format != StorageFormat::TextFile,
        "TEXTFILE must use the text row encoder"
    );
    let schema = schema(table);
    file.set_len(0)?;
    file.rewind()?;
    match table.format {
        StorageFormat::Orc => {
            if table.columns.iter().any(|column| {
                matches!(
                    column.data_type,
                    DataType::Decimal { .. }
                        | DataType::Array(_)
                        | DataType::Map(_, _)
                        | DataType::Struct(_)
                )
            }) {
                let mut writer = orc_extended::Writer::new(&mut *file, table)?;
                write_batches(table, schema, generate, |batch| writer.batch(batch, table))?;
                writer.finish()?;
                file.sync_all()?;
                return Ok(());
            }
            let mut writer = orc_rust::ArrowWriterBuilder::new(&mut *file, schema.clone())
                .with_batch_size(BATCH_ROWS)
                .with_stripe_byte_size(BATCH_BYTES)
                .try_build()?;
            write_batches(table, schema, generate, |batch| Ok(writer.write(batch)?))?;
            writer.close()?;
        }
        StorageFormat::Parquet => {
            let properties = WriterProperties::builder()
                .set_max_row_group_row_count(Some(BATCH_ROWS))
                .set_max_row_group_bytes(Some(BATCH_BYTES))
                .set_write_batch_size(BATCH_ROWS)
                .build();
            let mut writer = ParquetWriter::try_new(&mut *file, schema.clone(), Some(properties))?;
            write_batches(table, schema, generate, |batch| {
                writer.write(batch)?;
                if writer.in_progress_size() >= BATCH_BYTES {
                    writer.flush()?;
                }
                Ok(())
            })?;
            writer.close()?;
        }
        StorageFormat::TextFile => bail!("TEXTFILE must use the text row encoder"),
    }
    file.sync_all()?;
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;
    use hive_metastore::Column;
    use std::{collections::BTreeMap, io::Read, path::Path};

    fn table(format: StorageFormat, directory: &Path) -> Table {
        Table {
            metadata: Default::default(),
            name: "primitives".into(),
            columns: [
                ("flag", DataType::Boolean),
                ("tiny", DataType::TinyInt),
                ("small", DataType::SmallInt),
                ("number", DataType::Int),
                ("big", DataType::BigInt),
                ("single", DataType::Float),
                ("double", DataType::Double),
                ("text", DataType::String),
            ]
            .into_iter()
            .map(|(name, data_type)| Column {
                name: name.into(),
                data_type,
            })
            .collect(),
            format,
            location: directory.to_owned(),
            properties: BTreeMap::new(),
            external: false,
            partition_keys: Vec::new(),
            partitions: Vec::new(),
        }
    }

    fn example_row() -> Vec<Value> {
        vec![
            Value::Boolean(true),
            Value::Integer(i64::from(i8::MIN)),
            Value::Integer(i64::from(i16::MAX)),
            Value::Integer(i64::from(i32::MIN)),
            Value::Integer(i64::MAX),
            Value::Float(1.25),
            Value::Float(-3.5),
            Value::String("中文\t\n\\N\0🙂".into()),
        ]
    }

    #[test]
    fn primitive_types_nulls_and_multiple_batches_roundtrip() -> Result<()> {
        for format in [StorageFormat::Orc, StorageFormat::Parquet] {
            let directory = tempfile::tempdir()?;
            let table = table(format, directory.path());
            let mut rows = vec![example_row(); BATCH_ROWS + 5];
            rows.push(vec![Value::Null; table.columns.len()]);
            rows.last_mut().unwrap()[7] = Value::String(String::new());
            rows.push(vec![Value::Null; table.columns.len()]);
            let path = table.data_path();
            write(&mut File::create(&path)?, &table, |emit| {
                for row in &rows {
                    emit(row)?;
                }
                Ok(())
            })?;
            let mut magic = [0; 3];
            File::open(&path)?.read_exact(&mut magic)?;
            assert_eq!(
                &magic,
                if format == StorageFormat::Orc {
                    b"ORC"
                } else {
                    b"PAR"
                }
            );
            let mut actual = Vec::new();
            assert!(read(File::open(&path)?, &table, &mut |row| {
                actual.push(row);
                Ok(true)
            })?);
            assert_eq!(actual, rows);
            let mut visited = 0;
            assert!(!read(File::open(&path)?, &table, &mut |_| {
                visited += 1;
                Ok(false)
            })?);
            assert_eq!(visited, 1);
        }
        Ok(())
    }

    #[test]
    fn empty_files_retain_schema_and_validate_it_before_visiting() -> Result<()> {
        for format in [StorageFormat::Orc, StorageFormat::Parquet] {
            let directory = tempfile::tempdir()?;
            let mut table = table(format, directory.path());
            let path = table.data_path();
            write(&mut File::create(&path)?, &table, |_| Ok(()))?;
            assert!(read(File::open(&path)?, &table, &mut |_| {
                panic!("empty columnar file must have no rows")
            })?);
            table.columns[0].name = "other".into();
            assert!(read(File::open(&path)?, &table, &mut |_| Ok(true)).is_err());
            table.columns[0].name = "flag".into();
            table.columns[0].data_type = DataType::Int;
            assert!(read(File::open(&path)?, &table, &mut |_| Ok(true)).is_err());
        }
        Ok(())
    }

    #[test]
    fn invalid_values_and_oversized_rows_are_rejected() -> Result<()> {
        for format in [StorageFormat::Orc, StorageFormat::Parquet] {
            let directory = tempfile::tempdir()?;
            let table = table(format, directory.path());
            let path = table.data_path();
            let mut row = example_row();
            row[1] = Value::Integer(128);
            assert!(write(&mut File::create(&path)?, &table, |emit| emit(&row)).is_err());
            row = example_row();
            row[6] = Value::Float(f64::NAN);
            assert!(write(&mut File::create(&path)?, &table, |emit| emit(&row)).is_err());
            row = example_row();
            row[7] = Value::String("x".repeat(MAX_ROW_BYTES));
            assert!(write(&mut File::create(&path)?, &table, |emit| emit(&row)).is_err());
        }
        Ok(())
    }

    #[test]
    fn read_rejects_truncated_files() -> Result<()> {
        for format in [StorageFormat::Orc, StorageFormat::Parquet] {
            let directory = tempfile::tempdir()?;
            let table = table(format, directory.path());
            let path = table.data_path();
            let mut file = File::create(&path)?;
            write(&mut file, &table, |emit| emit(&example_row()))?;
            file.set_len(3)?;
            drop(file);
            assert!(read(File::open(&path)?, &table, &mut |_| Ok(true)).is_err());
        }
        Ok(())
    }
}
