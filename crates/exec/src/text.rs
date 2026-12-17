//! Primitive Hive TEXTFILE rows with bounded input and explicit type checks.
use anyhow::{Context, Result, bail, ensure};
use hive_metastore::{DataType, Table};
use hive_sql::Value;
use std::io::{BufRead, Read, Write};

const MAX_LINE_BYTES: usize = 8 * 1024 * 1024;

pub fn data_type(name: &str) -> Result<DataType> {
    DataType::parse(name).map_err(anyhow::Error::msg)
}

pub fn coerce(value: &Value, ty: &DataType) -> Result<Value> {
    if matches!(value, Value::Null) {
        return Ok(Value::Null);
    }
    if matches!(
        ty,
        DataType::Decimal { .. }
            | DataType::Date
            | DataType::Timestamp
            | DataType::Array(_)
            | DataType::Map(_, _)
            | DataType::Struct(_)
    ) {
        return crate::types::coerce(value, ty);
    }
    match (value, ty) {
        (Value::Decimal(number), DataType::Float | DataType::Double) => {
            finite_float(number.to_string().parse()?, ty)
        }
        (
            Value::Decimal(number),
            DataType::TinyInt | DataType::SmallInt | DataType::Int | DataType::BigInt,
        ) => {
            let divisor = 10i128.pow(u32::from(number.scale));
            ensure!(
                number.unscaled % divisor == 0,
                "non-integral DECIMAL cannot be stored as integer"
            );
            coerce(
                &Value::Integer(
                    i64::try_from(number.unscaled / divisor).context("integer out of range")?,
                ),
                ty,
            )
        }
        (Value::String(_), DataType::String) | (Value::Boolean(_), DataType::Boolean) => {
            Ok(value.clone())
        }
        (Value::Integer(number), DataType::TinyInt) => {
            i8::try_from(*number).context("TINYINT out of range")?;
            Ok(value.clone())
        }
        (Value::Integer(number), DataType::SmallInt) => {
            i16::try_from(*number).context("SMALLINT out of range")?;
            Ok(value.clone())
        }
        (Value::Integer(number), DataType::Int) => {
            i32::try_from(*number).context("INT out of range")?;
            Ok(value.clone())
        }
        (Value::Integer(_), DataType::BigInt) => Ok(value.clone()),
        (Value::Integer(number), DataType::Float | DataType::Double) => {
            finite_float(*number as f64, ty)
        }
        (Value::Float(number), DataType::Float | DataType::Double) => finite_float(*number, ty),
        _ => bail!("value {value:?} does not match {}", ty.as_sql()),
    }
}

fn finite_float(value: f64, ty: &DataType) -> Result<Value> {
    ensure!(value.is_finite(), "floating point value must be finite");
    let value = if *ty == DataType::Float {
        f64::from(value as f32)
    } else {
        value
    };
    ensure!(value.is_finite(), "FLOAT out of range");
    Ok(Value::Float(value))
}

pub fn parse_field(raw: &str, ty: &DataType) -> Result<Value> {
    if matches!(
        ty,
        DataType::Array(_) | DataType::Map(_, _) | DataType::Struct(_)
    ) {
        return decode_nested(raw, ty, 1, "\\N");
    }
    let value = match ty {
        DataType::String => Value::String(raw.to_owned()),
        DataType::Boolean => match raw.to_ascii_lowercase().as_str() {
            "true" => Value::Boolean(true),
            "false" => Value::Boolean(false),
            _ => bail!("invalid BOOLEAN field {raw:?}"),
        },
        DataType::TinyInt | DataType::SmallInt | DataType::Int | DataType::BigInt => {
            Value::Integer(
                raw.parse()
                    .with_context(|| format!("invalid {} field {raw:?}", ty.as_sql()))?,
            )
        }
        DataType::Float | DataType::Double => Value::Float(
            raw.parse()
                .with_context(|| format!("invalid {} field {raw:?}", ty.as_sql()))?,
        ),
        _ => return crate::types::coerce(&Value::String(raw.to_owned()), ty),
    };
    coerce(&value, ty)
}

fn nested_separator(level: u8) -> Result<char> {
    ensure!(
        level < 31,
        "TEXTFILE complex nesting exceeds separator range"
    );
    Ok(char::from(level + 1))
}

fn decode_nested(raw: &str, ty: &DataType, level: u8, null: &str) -> Result<Value> {
    if raw == null {
        return Ok(Value::Null);
    }
    let separator = nested_separator(level)?;
    let value = match ty {
        DataType::Array(element) => Value::Array(if raw.is_empty() {
            Vec::new()
        } else {
            raw.split(separator)
                .map(|v| decode_nested(v, element, level + 1, null))
                .collect::<Result<_>>()?
        }),
        DataType::Map(key, value) => {
            let kv = nested_separator(level + 1)?;
            Value::Map(if raw.is_empty() {
                Vec::new()
            } else {
                raw.split(separator)
                    .map(|entry| {
                        let (k, v) = entry
                            .split_once(kv)
                            .context("MAP entry missing key/value delimiter")?;
                        Ok((
                            decode_nested(k, key, level + 2, null)?,
                            decode_nested(v, value, level + 2, null)?,
                        ))
                    })
                    .collect::<Result<_>>()?
            })
        }
        DataType::Struct(fields) => {
            let parts = raw.split(separator).collect::<Vec<_>>();
            ensure!(parts.len() == fields.len(), "STRUCT field count mismatch");
            Value::Struct(
                fields
                    .iter()
                    .zip(parts)
                    .map(|((name, ty), raw)| {
                        Ok((name.clone(), decode_nested(raw, ty, level + 1, null)?))
                    })
                    .collect::<Result<_>>()?,
            )
        }
        _ => return parse_field(raw, ty),
    };
    coerce(&value, ty)
}

fn encode_nested(value: &Value, ty: &DataType, level: u8, null: &str) -> Result<String> {
    if *value == Value::Null {
        return Ok(null.to_owned());
    }
    let separator = nested_separator(level)?.to_string();
    Ok(match (value, ty) {
        (Value::Array(values), DataType::Array(element)) => {
            let fields = values
                .iter()
                .map(|v| encode_nested(v, element, level + 1, null))
                .collect::<Result<Vec<_>>>()?;
            ensure!(
                fields.len() != 1 || !fields[0].is_empty(),
                "single empty ARRAY element is ambiguous in TEXTFILE; use ORC/Parquet"
            );
            fields.join(&separator)
        }
        (Value::Map(entries), DataType::Map(key, element)) => {
            let kv = nested_separator(level + 1)?;
            entries
                .iter()
                .map(|(k, v)| {
                    Ok(format!(
                        "{}{kv}{}",
                        encode_nested(k, key, level + 2, null)?,
                        encode_nested(v, element, level + 2, null)?
                    ))
                })
                .collect::<Result<Vec<_>>>()?
                .join(&separator)
        }
        (Value::Struct(values), DataType::Struct(fields)) => values
            .iter()
            .zip(fields)
            .map(|((_, v), (_, ty))| encode_nested(v, ty, level + 1, null))
            .collect::<Result<Vec<_>>>()?
            .join(&separator),
        _ => {
            let text = value.to_string();
            ensure!(
                text != null && !text.chars().any(char::is_control),
                "complex TEXTFILE scalar contains null marker or unescaped control delimiter; use ORC/Parquet"
            );
            text
        }
    })
}

pub fn delimiter(table: &Table) -> Result<char> {
    let Some(raw) = table.properties.get("field.delim") else {
        return Ok('\u{0001}');
    };
    let character = match raw.as_str() {
        "\\t" => '\t',
        "\\n" => '\n',
        "\\r" => '\r',
        "\\0" => '\0',
        "\\b" => '\u{0008}',
        "\\\\" => '\\',
        _ if raw.starts_with('\\')
            && raw.len() > 1
            && raw[1..].bytes().all(|b| (b'0'..=b'7').contains(&b)) =>
        {
            char::from(u8::from_str_radix(&raw[1..], 8).context("invalid octal field delimiter")?)
        }
        _ if raw.bytes().all(|b| b.is_ascii_digit()) && !raw.is_empty() => char::from(
            raw.parse::<u8>()
                .context("invalid numeric field delimiter")?,
        ),
        _ => {
            let mut characters = raw.chars();
            let character = characters.next().context("field delimiter is empty")?;
            ensure!(
                characters.next().is_none(),
                "field delimiter must be one character"
            );
            character
        }
    };
    ensure!(
        character.is_ascii(),
        "TEXTFILE delimiter must be an ASCII byte"
    );
    ensure!(
        !matches!(character, '\n' | '\r'),
        "field delimiter cannot be a line terminator"
    );
    Ok(character)
}

pub fn validate_format(table: &Table) -> Result<()> {
    null_format(table, delimiter(table)?)?;
    Ok(())
}

fn null_format(table: &Table, separator: char) -> Result<&str> {
    let marker = table
        .properties
        .get("serialization.null.format")
        .map(String::as_str)
        .unwrap_or("\\N");
    ensure!(
        !marker.contains([separator, '\r', '\n']),
        "null format contains a field or row delimiter"
    );
    Ok(marker)
}

/// Return false when the visitor stops, or true when input is exhausted.
pub fn read(
    reader: &mut dyn BufRead,
    table: &Table,
    visit: &mut dyn FnMut(Vec<Value>) -> Result<bool>,
) -> Result<bool> {
    let separator = delimiter(table)?;
    let null = null_format(table, separator)?;
    let mut raw = Vec::new();
    let mut line_number = 0_u64;
    loop {
        raw.clear();
        if (&mut *reader)
            .take((MAX_LINE_BYTES + 1) as u64)
            .read_until(b'\n', &mut raw)?
            == 0
        {
            return Ok(true);
        }
        line_number += 1;
        ensure!(
            raw.len() <= MAX_LINE_BYTES,
            "TEXTFILE line {line_number} exceeds 8 MiB"
        );
        if raw.last() == Some(&b'\n') {
            raw.pop();
        }
        if raw.last() == Some(&b'\r') {
            raw.pop();
        }
        let text = std::str::from_utf8(&raw)
            .with_context(|| format!("TEXTFILE line {line_number} is not UTF-8"))?;
        let mut fields = text.split(separator);
        let mut row = Vec::with_capacity(table.columns.len());
        for column in &table.columns {
            let value = match fields.next() {
                Some(field) if field == null => Value::Null,
                Some(field) => match decode_nested(field, &column.data_type, 1, null) {
                    Ok(value) => value,
                    Err(_) if table.external => Value::Null,
                    Err(error) => {
                        return Err(error.context(format!(
                            "corrupt TEXTFILE line {line_number}, column {}",
                            column.name
                        )));
                    }
                },
                None if table.external => Value::Null,
                None => bail!("corrupt TEXTFILE line {line_number} has missing columns"),
            };
            row.push(value);
        }
        ensure!(
            table.external || fields.next().is_none(),
            "corrupt TEXTFILE line {line_number} has extra columns"
        );
        if !visit(row)? {
            return Ok(false);
        }
    }
}

/// Validate the complete row before sending any bytes to the destination.
pub fn write(writer: &mut dyn Write, table: &Table, row: &[Value]) -> Result<()> {
    ensure!(
        row.len() == table.columns.len(),
        "row has {} values, expected {}",
        row.len(),
        table.columns.len()
    );
    let separator = delimiter(table)?;
    let null = null_format(table, separator)?;
    let mut encoded = String::new();
    for (index, (value, column)) in row.iter().zip(&table.columns).enumerate() {
        if index > 0 {
            encoded.push(separator);
        }
        let value = coerce(value, &column.data_type)
            .with_context(|| format!("invalid value for column {}", column.name))?;
        let field = if value == Value::Null {
            null.to_owned()
        } else {
            if matches!(
                column.data_type,
                DataType::Array(_) | DataType::Map(_, _) | DataType::Struct(_)
            ) {
                encode_nested(&value, &column.data_type, 1, null)?
            } else {
                value.to_string()
            }
        };
        ensure!(
            !field.contains([separator, '\r', '\n']),
            "column {} contains an unrepresentable field or row delimiter",
            column.name
        );
        ensure!(
            value == Value::Null || field != null,
            "column {} equals the null marker",
            column.name
        );
        encoded.push_str(&field);
        ensure!(encoded.len() < MAX_LINE_BYTES, "TEXTFILE row exceeds 8 MiB");
    }
    encoded.push('\n');
    writer.write_all(encoded.as_bytes())?;
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;
    use hive_metastore::Column;
    use std::{collections::BTreeMap, path::PathBuf};

    fn table(external: bool) -> Table {
        Table {
            metadata: Default::default(),
            format: hive_metastore::StorageFormat::TextFile,
            name: "events".into(),
            columns: vec![
                Column {
                    name: "id".into(),
                    data_type: DataType::Int,
                },
                Column {
                    name: "message".into(),
                    data_type: DataType::String,
                },
            ],
            location: PathBuf::from("events"),
            external,
            properties: BTreeMap::new(),
            partition_keys: vec![],
            partitions: vec![],
        }
    }

    #[test]
    fn external_rows_fill_missing_and_null_invalid_values() {
        let mut rows = Vec::new();
        read(
            &mut &b"1\x01hello\x01ignored\ninvalid\n"[..],
            &table(true),
            &mut |row| {
                rows.push(row);
                Ok(true)
            },
        )
        .unwrap();
        assert_eq!(
            rows,
            vec![
                vec![Value::Integer(1), Value::String("hello".into())],
                vec![Value::Null, Value::Null]
            ]
        );
        assert!(read(&mut &b"1\n"[..], &table(false), &mut |_| Ok(true)).is_err());
    }

    #[test]
    fn strict_types_and_float_width() {
        assert!(coerce(&Value::Integer(128), &DataType::TinyInt).is_err());
        assert!(coerce(&Value::Float(1.0), &DataType::Int).is_err());
        assert!(coerce(&Value::Float(f64::INFINITY), &DataType::Double).is_err());
        assert_eq!(
            coerce(&Value::Float(0.1), &DataType::Float).unwrap(),
            Value::Float(f64::from(0.1_f32))
        );
    }

    #[test]
    fn writes_validate_before_output_and_roundtrip_null() {
        let table = table(false);
        let mut output = Vec::new();
        assert!(
            write(
                &mut output,
                &table,
                &[Value::Integer(1), Value::String("bad\nvalue".into())]
            )
            .is_err()
        );
        assert!(output.is_empty());
        let expected = vec![Value::Integer(1), Value::Null];
        write(&mut output, &table, &expected).unwrap();
        assert!(
            !read(&mut output.as_slice(), &table, &mut |row| {
                assert_eq!(row, expected);
                Ok(false)
            })
            .unwrap()
        );
    }

    #[test]
    fn custom_null_and_delimiters_preserve_string_fields() {
        let mut table = table(false);
        table.properties.insert("field.delim".into(), "\\t".into());
        table
            .properties
            .insert("serialization.null.format".into(), "NULL".into());
        let mut output = Vec::new();
        let row = vec![Value::Null, Value::String("  padded  ".into())];
        write(&mut output, &table, &row).unwrap();
        assert_eq!(output, b"NULL\t  padded  \n");
        read(&mut output.as_slice(), &table, &mut |loaded| {
            assert_eq!(loaded, row);
            Ok(true)
        })
        .unwrap();
        table
            .properties
            .insert("field.delim".into(), "\\001".into());
        assert_eq!(delimiter(&table).unwrap(), '\u{0001}');
    }

    #[test]
    fn oversized_lines_fail_before_visiting() {
        let input = vec![b'x'; MAX_LINE_BYTES + 1];
        let mut visited = false;
        assert!(
            read(&mut input.as_slice(), &table(true), &mut |_| {
                visited = true;
                Ok(true)
            })
            .is_err()
        );
        assert!(!visited);
    }
}
