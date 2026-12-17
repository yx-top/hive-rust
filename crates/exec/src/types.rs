use anyhow::{Context, Result, bail, ensure};
use hive_metastore::DataType;
use hive_sql::{Decimal, Value};

pub(crate) fn value_type(value: &Value) -> DataType {
    match value {
        Value::Null => DataType::Null,
        Value::String(_) => DataType::String,
        Value::Boolean(_) => DataType::Boolean,
        Value::Integer(n) if i32::try_from(*n).is_ok() => DataType::Int,
        Value::Integer(_) => DataType::BigInt,
        Value::Float(_) => DataType::Double,
        Value::Decimal(d) => DataType::Decimal {
            precision: d.precision(),
            scale: d.scale,
        },
        Value::Date(_) => DataType::Date,
        Value::Timestamp(_) => DataType::Timestamp,
        Value::Array(v) => DataType::Array(Box::new(
            v.iter()
                .find(|v| **v != Value::Null)
                .map(value_type)
                .unwrap_or(DataType::String),
        )),
        Value::Map(v) => DataType::Map(
            Box::new(
                v.first()
                    .map(|(k, _)| value_type(k))
                    .unwrap_or(DataType::String),
            ),
            Box::new(
                v.first()
                    .map(|(_, v)| value_type(v))
                    .unwrap_or(DataType::String),
            ),
        ),
        Value::Struct(v) => {
            DataType::Struct(v.iter().map(|(n, v)| (n.clone(), value_type(v))).collect())
        }
    }
}

pub(crate) fn compare_decimal(a: Decimal, b: Decimal) -> std::cmp::Ordering {
    if a.unscaled.signum() != b.unscaled.signum() {
        return a.unscaled.signum().cmp(&b.unscaled.signum());
    }
    let scale = a.scale.max(b.scale);
    let digits = |v: Decimal| {
        let mut text = v.unscaled.unsigned_abs().to_string();
        text.push_str(&"0".repeat(usize::from(scale - v.scale)));
        let trimmed = text.trim_start_matches('0');
        if trimmed.is_empty() {
            "0".to_owned()
        } else {
            trimmed.to_owned()
        }
    };
    let left = digits(a);
    let right = digits(b);
    let order = left.len().cmp(&right.len()).then_with(|| left.cmp(&right));
    if a.unscaled < 0 {
        order.reverse()
    } else {
        order
    }
}

fn decimal_parts(ty: &DataType) -> Result<(u8, u8)> {
    Ok(match ty {
        DataType::Null => (1, 0),
        DataType::Decimal { precision, scale } => (*precision, *scale),
        DataType::TinyInt => (3, 0),
        DataType::SmallInt => (5, 0),
        DataType::Int => (10, 0),
        DataType::BigInt => (19, 0),
        _ => bail!("exact DECIMAL operation requires decimal or integer operands"),
    })
}

pub(crate) fn decimal_common(a: &DataType, b: &DataType) -> Result<DataType> {
    let (p1, s1) = decimal_parts(a)?;
    let (p2, s2) = decimal_parts(b)?;
    let scale = s1.max(s2);
    let precision = (p1 - s1).max(p2 - s2) + scale;
    ensure!(precision <= 38, "common DECIMAL precision exceeds 38");
    Ok(DataType::Decimal { precision, scale })
}

pub(crate) fn decimal_result(
    a: &DataType,
    op: hive_sql::ArithmeticOp,
    b: &DataType,
) -> Result<DataType> {
    use hive_sql::ArithmeticOp as Op;
    if matches!(a, DataType::Float | DataType::Double)
        || matches!(b, DataType::Float | DataType::Double)
    {
        return Ok(DataType::Double);
    }
    let (p1, s1) = decimal_parts(a)?;
    let (p2, s2) = decimal_parts(b)?;
    let (p, s) = match op {
        Op::Add | Op::Subtract => {
            let s = u16::from(s1.max(s2));
            (u16::from((p1 - s1).max(p2 - s2)) + s + 1, s)
        }
        Op::Multiply => (
            u16::from(p1) + u16::from(p2) + 1,
            u16::from(s1) + u16::from(s2),
        ),
        Op::Divide => {
            let s = 6u16.max(u16::from(s1) + u16::from(p2) + 1);
            (u16::from(p1 - s1) + u16::from(s2) + s, s)
        }
        Op::Remainder => {
            let s = u16::from(s1.max(s2));
            (u16::from((p1 - s1).min(p2 - s2)) + s, s)
        }
        Op::IntegerDivide => bail!("DECIMAL DIV requires explicit integer casts"),
    };
    // GenericUDFBaseNumeric.adjustPrecScale retains at least six fraction
    // digits (or the original scale when smaller) when precision exceeds 38.
    let scale = if p <= 38 {
        s
    } else {
        s.saturating_sub(p - 38).max(s.min(6))
    };
    Ok(DataType::Decimal {
        precision: p.min(38) as u8,
        scale: scale.min(38) as u8,
    })
}

fn as_decimal(value: &Value) -> Result<Decimal> {
    Ok(match value {
        Value::Decimal(v) => *v,
        Value::Integer(v) => Decimal {
            unscaled: i128::from(*v),
            scale: 0,
        },
        _ => bail!("expected exact decimal value"),
    })
}

pub(crate) fn date_function(name: &str, values: &[Value]) -> Result<Value> {
    use chrono::Datelike;
    if values.contains(&Value::Null) {
        return Ok(Value::Null);
    }
    let date = |v: &Value| {
        let text = v.to_string();
        let text = text.get(..10).unwrap_or(&text);
        chrono::NaiveDate::parse_from_str(text, "%Y-%m-%d").ok()
    };
    let Some(first) = date(&values[0]) else {
        return Ok(Value::Null);
    };
    Ok(match name {
        "year" => Value::Integer(i64::from(first.year())),
        "month" => Value::Integer(i64::from(first.month())),
        "day" | "dayofmonth" => Value::Integer(i64::from(first.day())),
        "datediff" => match date(&values[1]) {
            Some(second) => Value::Integer((first - second).num_days()),
            None => Value::Null,
        },
        "to_date" => Value::date(&first.format("%Y-%m-%d").to_string()).unwrap_or(Value::Null),
        _ => {
            let Value::Integer(days) = values[1] else {
                bail!("date offset must be integer")
            };
            let days = if name == "date_sub" {
                days.checked_neg().context("date offset overflow")?
            } else {
                days
            };
            chrono::TimeDelta::try_days(days)
                .and_then(|delta| first.checked_add_signed(delta))
                .and_then(|date| Value::date(&date.format("%Y-%m-%d").to_string()))
                .unwrap_or(Value::Null)
        }
    })
}

pub(crate) fn decimal_arithmetic(
    left: &Value,
    op: hive_sql::ArithmeticOp,
    right: &Value,
    ty: &DataType,
) -> Result<Value> {
    use hive_sql::ArithmeticOp as Op;
    if *left == Value::Null || *right == Value::Null {
        return Ok(Value::Null);
    }
    let left = as_decimal(left)?;
    let right = as_decimal(right)?;
    if matches!(op, Op::Divide | Op::Remainder | Op::IntegerDivide) && right.unscaled == 0 {
        return Ok(Value::Null);
    }
    let DataType::Decimal { precision, scale } = ty else {
        bail!("expected decimal result type")
    };
    let pow = |n: u8| {
        10i128
            .checked_pow(u32::from(n))
            .context("DECIMAL intermediate precision overflow")
    };
    let value = match op {
        Op::Add | Op::Subtract | Op::Remainder => {
            let s = left.scale.max(right.scale);
            let a = left
                .unscaled
                .checked_mul(pow(s - left.scale)?)
                .context("DECIMAL intermediate overflow")?;
            let b = right
                .unscaled
                .checked_mul(pow(s - right.scale)?)
                .context("DECIMAL intermediate overflow")?;
            let unscaled = match op {
                Op::Add => a.checked_add(b),
                Op::Subtract => a.checked_sub(b),
                _ => a.checked_rem(b),
            }
            .context("DECIMAL arithmetic overflow")?;
            Decimal { unscaled, scale: s }
        }
        Op::Multiply => Decimal {
            unscaled: left
                .unscaled
                .checked_mul(right.unscaled)
                .context("DECIMAL multiplication intermediate overflow")?,
            scale: left
                .scale
                .checked_add(right.scale)
                .context("DECIMAL scale overflow")?,
        },
        Op::Divide => {
            let exponent = i16::from(*scale) + i16::from(right.scale) - i16::from(left.scale);
            let (a, b) = if exponent >= 0 {
                (
                    left.unscaled
                        .checked_mul(pow(exponent as u8)?)
                        .context("DECIMAL division intermediate overflow")?,
                    right.unscaled,
                )
            } else {
                (
                    left.unscaled,
                    right
                        .unscaled
                        .checked_mul(pow((-exponent) as u8)?)
                        .context("DECIMAL division intermediate overflow")?,
                )
            };
            let q = a.checked_div(b).context("DECIMAL division overflow")?;
            let r = a.checked_rem(b).context("DECIMAL division overflow")?;
            let round = r.unsigned_abs() >= b.unsigned_abs().div_ceil(2);
            let unscaled = if round {
                q.checked_add(if (a < 0) == (b < 0) { 1 } else { -1 })
                    .context("DECIMAL rounding overflow")?
            } else {
                q
            };
            Decimal {
                unscaled,
                scale: *scale,
            }
        }
        Op::IntegerDivide => bail!("decimal DIV requires an explicit integer cast"),
    };
    Ok(Value::Decimal(
        value
            .rescale(*precision, *scale)
            .context("DECIMAL result precision overflow")?,
    ))
}

pub(crate) fn coerce(value: &Value, ty: &DataType) -> Result<Value> {
    if *value == Value::Null {
        return Ok(Value::Null);
    }
    Ok(match ty {
        DataType::Decimal { precision, scale } => {
            let text = match value {
                Value::Integer(_) | Value::Float(_) | Value::String(_) | Value::Decimal(_) => {
                    value.to_string()
                }
                _ => bail!("cannot coerce value to DECIMAL"),
            };
            Value::Decimal(
                Decimal::parse(&text, *precision, *scale)
                    .context("invalid or overflowing DECIMAL")?,
            )
        }
        DataType::Date => match value {
            Value::Date(text) | Value::String(text) => Value::date(text).context("invalid DATE")?,
            Value::Timestamp(text) => Value::date(&text[..10]).context("invalid TIMESTAMP date")?,
            _ => bail!("cannot coerce value to DATE"),
        },
        DataType::Timestamp => match value {
            Value::Timestamp(text) | Value::String(text) => {
                Value::timestamp(text).context("invalid TIMESTAMP")?
            }
            Value::Date(text) => {
                Value::timestamp(&format!("{text} 00:00:00")).context("invalid DATE timestamp")?
            }
            _ => bail!("cannot coerce value to TIMESTAMP"),
        },
        DataType::Array(element) => match value {
            Value::Array(values) => {
                ensure!(values.len() <= 65536, "ARRAY exceeds 65536 elements");
                Value::Array(
                    values
                        .iter()
                        .map(|value| crate::text::coerce(value, element))
                        .collect::<Result<_>>()?,
                )
            }
            Value::String(text) => {
                from_json(&serde_json::from_str::<serde_json::Value>(text)?, ty)?
            }
            _ => bail!("cannot coerce value to ARRAY"),
        },
        DataType::Map(key, element) => match value {
            Value::Map(values) => {
                ensure!(values.len() <= 65536, "MAP exceeds 65536 entries");
                let mut converted = values
                    .iter()
                    .map(|(k, v)| {
                        ensure!(*k != Value::Null, "MAP key cannot be NULL");
                        Ok((
                            crate::text::coerce(k, key)?,
                            crate::text::coerce(v, element)?,
                        ))
                    })
                    .collect::<Result<Vec<_>>>()?;
                converted.sort_by(|a, b| crate::compare(&a.0, &b.0));
                ensure!(
                    !converted.windows(2).any(|pair| pair[0].0 == pair[1].0),
                    "duplicate MAP key"
                );
                Value::Map(converted)
            }
            Value::String(text) => {
                from_json(&serde_json::from_str::<serde_json::Value>(text)?, ty)?
            }
            _ => bail!("cannot coerce value to MAP"),
        },
        DataType::Struct(fields) => match value {
            Value::Struct(values) => {
                ensure!(values.len() == fields.len(), "STRUCT field count mismatch");
                Value::Struct(
                    fields
                        .iter()
                        .zip(values)
                        .map(|((name, ty), (actual, value))| {
                            ensure!(
                                name.eq_ignore_ascii_case(actual),
                                "STRUCT field name mismatch"
                            );
                            Ok((name.clone(), crate::text::coerce(value, ty)?))
                        })
                        .collect::<Result<_>>()?,
                )
            }
            Value::String(text) => {
                from_json(&serde_json::from_str::<serde_json::Value>(text)?, ty)?
            }
            _ => bail!("cannot coerce value to STRUCT"),
        },
        _ => bail!("not an extended type"),
    })
}

fn from_json(json: &serde_json::Value, ty: &DataType) -> Result<Value> {
    use serde_json::Value as Json;
    if json.is_null() {
        return Ok(Value::Null);
    }
    let value = match (json, ty) {
        (Json::Array(values), DataType::Array(element)) => Value::Array(
            values
                .iter()
                .map(|v| from_json(v, element))
                .collect::<Result<_>>()?,
        ),
        (Json::Object(values), DataType::Map(key, element)) => Value::Map(
            values
                .iter()
                .map(|(k, v)| Ok((crate::text::parse_field(k, key)?, from_json(v, element)?)))
                .collect::<Result<_>>()?,
        ),
        (Json::Object(values), DataType::Struct(fields)) => {
            ensure!(
                values.len() == fields.len(),
                "STRUCT JSON field count mismatch"
            );
            Value::Struct(
                fields
                    .iter()
                    .map(|(name, ty)| {
                        Ok((
                            name.clone(),
                            from_json(values.get(name).context("missing STRUCT field")?, ty)?,
                        ))
                    })
                    .collect::<Result<_>>()?,
            )
        }
        (Json::String(text), _) => Value::String(text.clone()),
        (Json::Number(number), DataType::Decimal { .. }) => Value::String(number.to_string()),
        (Json::Bool(value), _) => Value::Boolean(*value),
        (Json::Number(value), _) if value.is_i64() => Value::Integer(value.as_i64().unwrap()),
        (Json::Number(value), _) => {
            Value::Float(value.as_f64().context("JSON number out of range")?)
        }
        _ => bail!("JSON value does not match type"),
    };
    crate::text::coerce(&value, ty)
}
