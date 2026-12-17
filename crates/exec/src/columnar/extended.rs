use super::*;
use arrow::{
    array::{
        Date32Array, Decimal128Array, ListArray, MapArray, StructArray, TimestampMicrosecondArray,
        TimestampMillisecondArray, TimestampNanosecondArray, TimestampSecondArray,
    },
    buffer::{NullBuffer, OffsetBuffer, ScalarBuffer},
    datatypes::TimeUnit,
};
use chrono::{NaiveDate, NaiveDateTime};

pub(super) fn arrow_type(ty: &DataType) -> ArrowType {
    match ty {
        DataType::Null => ArrowType::Null,
        DataType::Decimal { precision, scale } => ArrowType::Decimal128(*precision, *scale as i8),
        DataType::Date => ArrowType::Date32,
        DataType::Timestamp => ArrowType::Timestamp(TimeUnit::Nanosecond, None),
        DataType::Array(element) => ArrowType::List(Arc::new(Field::new(
            "item",
            super::arrow_type(element),
            true,
        ))),
        DataType::Struct(fields) => ArrowType::Struct(
            fields
                .iter()
                .map(|(name, ty)| Field::new(name, super::arrow_type(ty), true))
                .collect(),
        ),
        DataType::Map(key, value) => ArrowType::Map(
            Arc::new(Field::new(
                "entries",
                ArrowType::Struct(
                    vec![
                        Field::new("key", super::arrow_type(key), false),
                        Field::new("value", super::arrow_type(value), true),
                    ]
                    .into(),
                ),
                false,
            )),
            false,
        ),
        _ => super::arrow_type(ty),
    }
}

pub(super) fn compatible(actual: &ArrowType, ty: &DataType) -> bool {
    match (actual, ty) {
        (ArrowType::Timestamp(_, None), DataType::Timestamp) => true,
        (ArrowType::List(field), DataType::Array(element)) => {
            compatible(field.data_type(), element)
        }
        (ArrowType::Struct(actual), DataType::Struct(fields)) => {
            actual.len() == fields.len()
                && actual.iter().zip(fields).all(|(a, (name, ty))| {
                    a.name().eq_ignore_ascii_case(name) && compatible(a.data_type(), ty)
                })
        }
        (ArrowType::Map(field, _), DataType::Map(key, value)) => match field.data_type() {
            ArrowType::Struct(fields) if fields.len() == 2 => {
                compatible(fields[0].data_type(), key) && compatible(fields[1].data_type(), value)
            }
            _ => false,
        },
        _ => actual == &super::arrow_type(ty),
    }
}

pub(super) fn cell(array: &dyn Array, row: usize, ty: &DataType) -> Result<Value> {
    Ok(match ty {
        DataType::Null => Value::Null,
        DataType::Decimal { scale, .. } => Value::Decimal(hive_sql::Decimal {
            unscaled: array_ref::<Decimal128Array>(array)?.value(row),
            scale: *scale,
        }),
        DataType::Date => {
            let days = array_ref::<Date32Array>(array)?.value(row);
            let epoch = NaiveDate::from_ymd_opt(1970, 1, 1).unwrap();
            let date = epoch
                .checked_add_signed(chrono::TimeDelta::days(i64::from(days)))
                .context("DATE outside supported range")?;
            Value::date(&date.format("%Y-%m-%d").to_string())
                .context("DATE outside year 1..9999")?
        }
        DataType::Timestamp => {
            let (value, factor) = match array.data_type() {
                ArrowType::Timestamp(TimeUnit::Nanosecond, None) => (
                    array_ref::<TimestampNanosecondArray>(array)?.value(row),
                    1_000_000_000i64,
                ),
                ArrowType::Timestamp(TimeUnit::Microsecond, None) => (
                    array_ref::<TimestampMicrosecondArray>(array)?.value(row),
                    1_000_000,
                ),
                ArrowType::Timestamp(TimeUnit::Millisecond, None) => (
                    array_ref::<TimestampMillisecondArray>(array)?.value(row),
                    1000,
                ),
                ArrowType::Timestamp(TimeUnit::Second, None) => {
                    (array_ref::<TimestampSecondArray>(array)?.value(row), 1)
                }
                _ => bail!("timestamp with timezone is unsupported"),
            };
            let seconds = value.div_euclid(factor);
            let nanos = (value.rem_euclid(factor) * (1_000_000_000 / factor)) as u32;
            let value =
                chrono::DateTime::from_timestamp(seconds, nanos).context("invalid timestamp")?;
            Value::timestamp(&value.naive_utc().format("%Y-%m-%d %H:%M:%S%.f").to_string())
                .context("timestamp outside year 1..9999")?
        }
        DataType::Array(element) => {
            let list = array_ref::<ListArray>(array)?.value(row);
            Value::Array(
                (0..list.len())
                    .map(|i| super::cell(list.as_ref(), i, element))
                    .collect::<Result<_>>()?,
            )
        }
        DataType::Struct(fields) => {
            let structure = array_ref::<StructArray>(array)?;
            Value::Struct(
                fields
                    .iter()
                    .enumerate()
                    .map(|(i, (name, ty))| {
                        Ok((
                            name.clone(),
                            super::cell(structure.column(i).as_ref(), row, ty)?,
                        ))
                    })
                    .collect::<Result<_>>()?,
            )
        }
        DataType::Map(key, value) => {
            let map = array_ref::<MapArray>(array)?.value(row);
            Value::Map(
                (0..map.len())
                    .map(|i| {
                        Ok((
                            super::cell(map.column(0).as_ref(), i, key)?,
                            super::cell(map.column(1).as_ref(), i, value)?,
                        ))
                    })
                    .collect::<Result<_>>()?,
            )
        }
        _ => bail!("not an extended columnar type"),
    })
}

pub(super) fn array(values: &[&Value], ty: &DataType) -> Result<ArrayRef> {
    macro_rules! primitive {
        ($array:ty,$pattern:pat=>$value:expr) => {
            Arc::new(<$array>::from(
                values
                    .iter()
                    .map(|value| {
                        Ok(match value {
                            Value::Null => None,
                            $pattern => Some($value),
                            _ => bail!("invalid typed columnar value"),
                        })
                    })
                    .collect::<Result<Vec<_>>>()?,
            )) as ArrayRef
        };
    }
    Ok(match ty {
        DataType::Null => arrow::array::new_null_array(&ArrowType::Null, values.len()),
        DataType::Boolean => primitive!(BooleanArray,Value::Boolean(v)=>*v),
        DataType::TinyInt => primitive!(Int8Array,Value::Integer(v)=>*v as i8),
        DataType::SmallInt => primitive!(Int16Array,Value::Integer(v)=>*v as i16),
        DataType::Int => primitive!(Int32Array,Value::Integer(v)=>*v as i32),
        DataType::BigInt => primitive!(Int64Array,Value::Integer(v)=>*v),
        DataType::Float => primitive!(Float32Array,Value::Float(v)=>*v as f32),
        DataType::Double => primitive!(Float64Array,Value::Float(v)=>*v),
        DataType::String => primitive!(StringArray,Value::String(v)=>v.as_str()),
        DataType::Decimal { precision, scale } => {
            let decimals = values
                .iter()
                .map(|value| match value {
                    Value::Null => Ok(None),
                    Value::Decimal(d) => Ok(Some(d.unscaled)),
                    _ => bail!("invalid decimal"),
                })
                .collect::<Result<Vec<_>>>()?;
            Arc::new(
                Decimal128Array::from(decimals)
                    .with_precision_and_scale(*precision, *scale as i8)?,
            )
        }
        DataType::Date => {
            let epoch = NaiveDate::from_ymd_opt(1970, 1, 1).unwrap();
            let dates = values
                .iter()
                .map(|v| match v {
                    Value::Null => Ok(None),
                    Value::Date(text) => Ok(Some(i32::try_from(
                        (NaiveDate::parse_from_str(text, "%Y-%m-%d")? - epoch).num_days(),
                    )?)),
                    _ => bail!("invalid DATE"),
                })
                .collect::<Result<Vec<_>>>()?;
            Arc::new(Date32Array::from(dates))
        }
        DataType::Timestamp => {
            let timestamps = values
                .iter()
                .map(|v| match v {
                    Value::Null => Ok(None),
                    Value::Timestamp(text) => Ok(Some(
                        NaiveDateTime::parse_from_str(text, "%Y-%m-%d %H:%M:%S%.f")?
                            .and_utc()
                            .timestamp_nanos_opt()
                            .context("TIMESTAMP outside Arrow nanosecond range; use TEXTFILE")?,
                    )),
                    _ => bail!("invalid TIMESTAMP"),
                })
                .collect::<Result<Vec<_>>>()?;
            Arc::new(TimestampNanosecondArray::from(timestamps))
        }
        DataType::Array(element) => {
            let mut flat = Vec::new();
            let mut offsets = vec![0i32];
            let mut valid = Vec::new();
            for value in values {
                match value {
                    Value::Null => valid.push(false),
                    Value::Array(children) => {
                        valid.push(true);
                        flat.extend(children.iter());
                    }
                    _ => bail!("invalid ARRAY"),
                };
                offsets.push(i32::try_from(flat.len())?);
            }
            Arc::new(ListArray::try_new(
                Arc::new(Field::new("item", super::arrow_type(element), true)),
                OffsetBuffer::new(ScalarBuffer::from(offsets)),
                array(&flat, element)?,
                Some(NullBuffer::from(valid)),
            )?)
        }
        DataType::Struct(fields) => {
            let valid = values
                .iter()
                .map(|v| !matches!(v, Value::Null))
                .collect::<Vec<_>>();
            let mut children = Vec::new();
            for (index, (_, ty)) in fields.iter().enumerate() {
                let members = values
                    .iter()
                    .map(|v| match v {
                        Value::Null => Ok(&Value::Null),
                        Value::Struct(values) => Ok(&values[index].1),
                        _ => bail!("invalid STRUCT"),
                    })
                    .collect::<Result<Vec<_>>>()?;
                children.push(array(&members, ty)?);
            }
            let ArrowType::Struct(arrow_fields) = arrow_type(ty) else {
                unreachable!()
            };
            Arc::new(StructArray::try_new(
                arrow_fields,
                children,
                Some(NullBuffer::from(valid)),
            )?)
        }
        DataType::Map(key, value) => {
            let mut keys = Vec::new();
            let mut children = Vec::new();
            let mut offsets = vec![0i32];
            let mut valid = Vec::new();
            for v in values {
                match v {
                    Value::Null => valid.push(false),
                    Value::Map(entries) => {
                        valid.push(true);
                        for (k, v) in entries {
                            keys.push(k);
                            children.push(v);
                        }
                    }
                    _ => bail!("invalid MAP"),
                };
                offsets.push(i32::try_from(keys.len())?);
            }
            let ArrowType::Map(field, _) = arrow_type(ty) else {
                unreachable!()
            };
            let ArrowType::Struct(fields) = field.data_type() else {
                unreachable!()
            };
            let entries = StructArray::try_new(
                fields.clone(),
                vec![array(&keys, key)?, array(&children, value)?],
                None,
            )?;
            Arc::new(MapArray::try_new(
                field,
                OffsetBuffer::new(ScalarBuffer::from(offsets)),
                entries,
                Some(NullBuffer::from(valid)),
                false,
            )?)
        }
    })
}
