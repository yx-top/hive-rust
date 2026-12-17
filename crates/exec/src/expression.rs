//! Bound scalar expressions shared by projection, aggregate inputs and HAVING.
use anyhow::{Context, Result, bail, ensure};
use hive_metastore::DataType;
use hive_sql::{ArithmeticOp, CompareOp, Condition, Expression, Value};
use std::cmp::Ordering;

const MAX_STRING_BYTES: usize = 8 * 1024 * 1024;

#[derive(Clone, Debug, PartialEq)]
pub(crate) struct BoundExpression {
    pub data_type: DataType,
    kind: Kind,
}

#[derive(Clone, Debug, PartialEq)]
enum Kind {
    Column(usize),
    Literal(Value),
    Unary(bool, Box<BoundExpression>),
    Binary(Box<BoundExpression>, ArithmeticOp, Box<BoundExpression>),
    Function(String, Vec<BoundExpression>),
    Cast(Box<BoundExpression>),
    Condition(Box<BoundCondition>),
    Subscript(Box<BoundExpression>, Box<BoundExpression>),
    Field(Box<BoundExpression>, usize),
}

type Resolver<'a> = dyn FnMut(&Expression) -> Result<BoundExpression> + 'a;

impl BoundExpression {
    pub fn bind_column(name: &str, columns: &[&hive_metastore::Column]) -> Result<Self> {
        if let Ok(index) = super::resolve(columns, name) {
            return Ok(Self::column(index, columns[index].data_type.clone()));
        }
        if let Some((base, field)) = name.rsplit_once('.') {
            let source = Self::bind_column(base, columns)?;
            if let DataType::Struct(fields) = &source.data_type {
                if let Some((index, (_, ty))) = fields
                    .iter()
                    .enumerate()
                    .find(|(_, (name, _))| name.eq_ignore_ascii_case(field))
                {
                    return Ok(Self::field(source.clone(), index, ty.clone()));
                }
            }
        }
        bail!("unknown column or STRUCT field {name}")
    }
    pub fn field(source: Self, index: usize, data_type: DataType) -> Self {
        Self {
            data_type,
            kind: Kind::Field(Box::new(source), index),
        }
    }
    pub fn column(index: usize, data_type: DataType) -> Self {
        Self {
            data_type,
            kind: Kind::Column(index),
        }
    }

    pub fn bind(expression: &Expression, resolve: &mut Resolver<'_>) -> Result<Self> {
        let (data_type, kind) = match expression {
            Expression::Column(_)
            | Expression::Window { .. }
            | Expression::Aggregate { .. }
            | Expression::AggregateExpression { .. } => return resolve(expression),
            Expression::Literal(value) => (value_type(value), Kind::Literal(value.clone())),
            Expression::Condition(condition) => (
                DataType::Boolean,
                Kind::Condition(Box::new(BoundCondition::bind(condition, resolve)?)),
            ),
            Expression::Subscript { expression, key } => {
                let expression = Self::bind(expression, resolve)?;
                let key = Self::bind(key, resolve)?;
                let data_type = match &expression.data_type {
                    DataType::Array(element) => {
                        ensure!(
                            matches!(
                                key.data_type,
                                DataType::TinyInt
                                    | DataType::SmallInt
                                    | DataType::Int
                                    | DataType::BigInt
                            ),
                            "ARRAY index must be integer"
                        );
                        (**element).clone()
                    }
                    DataType::Map(key_type, element) => {
                        ensure!(
                            key.data_type == **key_type
                                || key.null_literal()
                                || (key.data_type.is_numeric() && key_type.is_numeric()),
                            "MAP index type mismatch"
                        );
                        (**element).clone()
                    }
                    _ => bail!("subscript requires ARRAY or MAP"),
                };
                (
                    data_type,
                    Kind::Subscript(Box::new(expression), Box::new(key)),
                )
            }
            Expression::Unary {
                negative,
                expression,
            } => {
                let expression = Self::bind(expression, resolve)?;
                require_numeric(&expression)?;
                (
                    number_type(&expression.data_type),
                    Kind::Unary(*negative, Box::new(expression)),
                )
            }
            Expression::Binary { left, op, right } => {
                let left = Self::bind(left, resolve)?;
                let right = Self::bind(right, resolve)?;
                require_numeric(&left)?;
                require_numeric(&right)?;
                let data_type = if matches!(left.data_type, DataType::Decimal { .. })
                    || matches!(right.data_type, DataType::Decimal { .. })
                {
                    crate::types::decimal_result(&left.data_type, *op, &right.data_type)?
                } else if *op == ArithmeticOp::Divide
                    || is_float(&left.data_type)
                    || is_float(&right.data_type)
                {
                    DataType::Double
                } else {
                    common_type(&[left.clone(), right.clone()])?
                };
                let data_type = if *op == ArithmeticOp::IntegerDivide {
                    DataType::BigInt
                } else {
                    data_type
                };
                (
                    data_type,
                    Kind::Binary(Box::new(left), *op, Box::new(right)),
                )
            }
            Expression::Cast {
                expression,
                data_type,
            } => {
                let expression = Self::bind(expression, resolve)?;
                (parse_type(data_type)?, Kind::Cast(Box::new(expression)))
            }
            Expression::ScalarFunction { name, arguments } => {
                let arguments = arguments
                    .iter()
                    .map(|argument| Self::bind(argument, resolve))
                    .collect::<Result<Vec<_>>>()?;
                (
                    function_type(name, &arguments)?,
                    Kind::Function(name.clone(), arguments),
                )
            }
            Expression::Wildcard | Expression::QualifiedWildcard(_) => {
                bail!("wildcard is only valid as a projection or COUNT(*)")
            }
        };
        Ok(Self { data_type, kind })
    }

    pub fn null_literal(&self) -> bool {
        self.data_type == DataType::Null
    }

    pub fn evaluate(&self, row: &[Value]) -> Result<Value> {
        let value = match &self.kind {
            Kind::Column(index) => row
                .get(*index)
                .context("expression column outside row")?
                .clone(),
            Kind::Field(source, index) => match source.evaluate(row)? {
                Value::Struct(fields) => fields
                    .get(*index)
                    .context("STRUCT index out of range")?
                    .1
                    .clone(),
                Value::Null => Value::Null,
                _ => bail!("invalid STRUCT value"),
            },
            Kind::Subscript(source, key) => {
                let mut key = key.evaluate(row)?;
                if let DataType::Map(key_type, _) = &source.data_type {
                    key = cast(&key, key_type);
                }
                match source.evaluate(row)? {
                    Value::Array(values) => match key {
                        Value::Integer(i) => usize::try_from(i)
                            .ok()
                            .and_then(|i| values.get(i))
                            .cloned()
                            .unwrap_or(Value::Null),
                        Value::Null => Value::Null,
                        _ => bail!("invalid ARRAY index"),
                    },
                    Value::Map(values) => values
                        .into_iter()
                        .find(|(k, _)| *k == key)
                        .map(|(_, v)| v)
                        .unwrap_or(Value::Null),
                    Value::Null => Value::Null,
                    _ => bail!("invalid collection value"),
                }
            }
            Kind::Literal(value) => value.clone(),
            Kind::Cast(expression) => cast(&expression.evaluate(row)?, &self.data_type),
            Kind::Condition(condition) => condition
                .evaluate(row)?
                .map(Value::Boolean)
                .unwrap_or(Value::Null),
            Kind::Unary(negative, expression) => match expression.evaluate(row)? {
                Value::Null => Value::Null,
                Value::Integer(value) if *negative => {
                    Value::Integer(value.checked_neg().context("integer negation overflow")?)
                }
                Value::Float(value) if *negative => Value::Float(-value),
                Value::Decimal(value) if *negative => Value::Decimal(hive_sql::Decimal {
                    unscaled: value
                        .unscaled
                        .checked_neg()
                        .context("DECIMAL negation overflow")?,
                    scale: value.scale,
                }),
                value => value,
            },
            Kind::Binary(left, op, right) => {
                if matches!(self.data_type, DataType::Decimal { .. }) {
                    crate::types::decimal_arithmetic(
                        &left.evaluate(row)?,
                        *op,
                        &right.evaluate(row)?,
                        &self.data_type,
                    )?
                } else {
                    arithmetic(&left.evaluate(row)?, *op, &right.evaluate(row)?)?
                }
            }
            Kind::Function(name, arguments) => function(name, arguments, row, &self.data_type)?,
        };
        if let Value::String(value) = &value {
            ensure!(
                value.len() <= MAX_STRING_BYTES,
                "expression string exceeds 8 MiB"
            );
        }
        if let Value::Integer(integer) = &value {
            let fits = match self.data_type {
                DataType::TinyInt => i8::try_from(*integer).is_ok(),
                DataType::SmallInt => i16::try_from(*integer).is_ok(),
                DataType::Int => i32::try_from(*integer).is_ok(),
                _ => true,
            };
            ensure!(
                fits,
                "integer expression overflow for {}",
                self.data_type.as_sql()
            );
        }
        Ok(value)
    }
}

fn value_type(value: &Value) -> DataType {
    match value {
        Value::Boolean(_) => DataType::Boolean,
        Value::Integer(value) if i32::try_from(*value).is_ok() => DataType::Int,
        Value::Integer(_) => DataType::BigInt,
        Value::Float(_) => DataType::Double,
        Value::String(_) => DataType::String,
        Value::Null => DataType::Null,
        Value::Decimal(value) => DataType::Decimal {
            precision: value.precision(),
            scale: value.scale,
        },
        Value::Date(_) => DataType::Date,
        Value::Timestamp(_) => DataType::Timestamp,
        Value::Array(values) => DataType::Array(Box::new(
            values
                .iter()
                .find(|v| **v != Value::Null)
                .map(value_type)
                .unwrap_or(DataType::String),
        )),
        Value::Map(values) => DataType::Map(
            Box::new(
                values
                    .first()
                    .map(|(k, _)| value_type(k))
                    .unwrap_or(DataType::String),
            ),
            Box::new(
                values
                    .first()
                    .map(|(_, v)| value_type(v))
                    .unwrap_or(DataType::String),
            ),
        ),
        Value::Struct(fields) => DataType::Struct(
            fields
                .iter()
                .map(|(name, value)| (name.clone(), value_type(value)))
                .collect(),
        ),
    }
}
fn is_float(data_type: &DataType) -> bool {
    matches!(data_type, DataType::Float | DataType::Double)
}
fn numeric(data_type: &DataType) -> bool {
    data_type.is_numeric()
}
pub(crate) fn orderable(data_type: &DataType) -> bool {
    match data_type {
        DataType::Map(_, _) => false,
        DataType::Array(element) => orderable(element),
        DataType::Struct(fields) => fields.iter().all(|(_, ty)| orderable(ty)),
        _ => true,
    }
}
fn number_type(data_type: &DataType) -> DataType {
    if *data_type == DataType::Null {
        DataType::Null
    } else if is_float(data_type) {
        DataType::Double
    } else if numeric(data_type) {
        data_type.clone()
    } else {
        DataType::BigInt
    }
}
fn require_numeric(expression: &BoundExpression) -> Result<()> {
    ensure!(
        numeric(&expression.data_type) || expression.null_literal(),
        "numeric expression requires numeric input"
    );
    Ok(())
}
fn parse_type(name: &str) -> Result<DataType> {
    crate::text::data_type(name)
}
fn as_number(value: &Value) -> Result<f64> {
    match value {
        Value::Integer(value) => Ok(*value as f64),
        Value::Float(value) => Ok(*value),
        Value::Decimal(value) => value
            .to_string()
            .parse()
            .context("DECIMAL cannot convert to DOUBLE"),
        _ => bail!("expected numeric value"),
    }
}
fn finite(value: f64) -> Result<Value> {
    ensure!(value.is_finite(), "floating point expression overflow");
    Ok(Value::Float(value))
}

fn arithmetic(left: &Value, op: ArithmeticOp, right: &Value) -> Result<Value> {
    if matches!(left, Value::Null) || matches!(right, Value::Null) {
        return Ok(Value::Null);
    }
    if let (Value::Integer(left), Value::Integer(right)) = (left, right) {
        if matches!(
            op,
            ArithmeticOp::Divide | ArithmeticOp::Remainder | ArithmeticOp::IntegerDivide
        ) && *right == 0
        {
            return Ok(Value::Null);
        }
        let integer = match op {
            ArithmeticOp::Add => left.checked_add(*right),
            ArithmeticOp::Subtract => left.checked_sub(*right),
            ArithmeticOp::Multiply => left.checked_mul(*right),
            ArithmeticOp::Remainder if *right == -1 => Some(0),
            ArithmeticOp::Remainder => left.checked_rem(*right),
            ArithmeticOp::IntegerDivide => left.checked_div(*right),
            ArithmeticOp::Divide => return finite(*left as f64 / *right as f64),
        }
        .context("integer arithmetic overflow")?;
        return Ok(Value::Integer(integer));
    }
    let (left, right) = (as_number(left)?, as_number(right)?);
    if matches!(
        op,
        ArithmeticOp::Divide | ArithmeticOp::Remainder | ArithmeticOp::IntegerDivide
    ) && right == 0.0
    {
        return Ok(Value::Null);
    }
    let value = match op {
        ArithmeticOp::Add => left + right,
        ArithmeticOp::Subtract => left - right,
        ArithmeticOp::Multiply => left * right,
        ArithmeticOp::Divide => left / right,
        ArithmeticOp::Remainder => left % right,
        ArithmeticOp::IntegerDivide => {
            let value = (left / right).trunc();
            return Ok(integer_cast(value)
                .map(Value::Integer)
                .unwrap_or(Value::Null));
        }
    };
    finite(value)
}

fn integer_cast(value: f64) -> Option<i64> {
    (value.is_finite()
        && (-9_223_372_036_854_775_808.0..9_223_372_036_854_775_808.0).contains(&value))
    .then_some(value as i64)
}

/// Invalid scalar casts produce SQL NULL, including failed parsing and range overflow.
pub(super) fn cast(value: &Value, data_type: &DataType) -> Value {
    if matches!(value, Value::Null) {
        return Value::Null;
    }
    if matches!(
        data_type,
        DataType::Decimal { .. }
            | DataType::Date
            | DataType::Timestamp
            | DataType::Array(_)
            | DataType::Map(_, _)
            | DataType::Struct(_)
    ) {
        return crate::types::coerce(value, data_type).unwrap_or(Value::Null);
    }
    match data_type {
        DataType::Null => Value::Null,
        DataType::String => Value::String(match value {
            Value::Boolean(true) => "TRUE".into(),
            Value::Boolean(false) => "FALSE".into(),
            _ => value.to_string(),
        }),
        DataType::Boolean => match value {
            Value::Boolean(value) => Value::Boolean(*value),
            Value::Integer(value) => Value::Boolean(*value != 0),
            Value::Float(value) => Value::Boolean(*value != 0.0),
            Value::Decimal(value) => Value::Boolean(value.unscaled != 0),
            Value::String(value) if value.eq_ignore_ascii_case("true") || value == "1" => {
                Value::Boolean(true)
            }
            Value::String(value) if value.eq_ignore_ascii_case("false") || value == "0" => {
                Value::Boolean(false)
            }
            _ => Value::Null,
        },
        DataType::Float | DataType::Double => {
            let number = match value {
                Value::Integer(value) => Some(*value as f64),
                Value::Float(value) => Some(*value),
                Value::Boolean(value) => Some(i32::from(*value) as f64),
                Value::String(value) => value.trim().parse::<f64>().ok(),
                Value::Decimal(value) => value.to_string().parse::<f64>().ok(),
                _ => None,
            };
            number
                .filter(|value| value.is_finite())
                .and_then(|value| {
                    let value = if *data_type == DataType::Float {
                        f64::from(value as f32)
                    } else {
                        value
                    };
                    value.is_finite().then_some(Value::Float(value))
                })
                .unwrap_or(Value::Null)
        }
        _ => {
            let integer = match value {
                Value::Integer(value) => Some(*value),
                Value::Float(value) => integer_cast(*value),
                Value::Boolean(value) => Some(i64::from(*value)),
                Value::String(value) => value.trim().parse::<i64>().ok(),
                Value::Decimal(value) => 10i128
                    .checked_pow(u32::from(value.scale))
                    .and_then(|factor| i64::try_from(value.unscaled / factor).ok()),
                _ => None,
            };
            integer
                .filter(|value| match data_type {
                    DataType::TinyInt => i8::try_from(*value).is_ok(),
                    DataType::SmallInt => i16::try_from(*value).is_ok(),
                    DataType::Int => i32::try_from(*value).is_ok(),
                    _ => true,
                })
                .map(Value::Integer)
                .unwrap_or(Value::Null)
        }
    }
}

fn common_type(arguments: &[BoundExpression]) -> Result<DataType> {
    let mut types = arguments
        .iter()
        .filter(|expression| !expression.null_literal())
        .map(|expression| expression.data_type.clone());
    let mut result = types.next().unwrap_or(DataType::Null);
    for data_type in types {
        if result == data_type {
            continue;
        }
        ensure!(
            numeric(&result) && numeric(&data_type),
            "function arguments must have compatible types"
        );
        result = if is_float(&result) || is_float(&data_type) {
            DataType::Double
        } else if matches!(result, DataType::Decimal { .. })
            || matches!(data_type, DataType::Decimal { .. })
        {
            crate::types::decimal_common(&result, &data_type)?
        } else {
            let rank = |data_type: &DataType| match data_type {
                DataType::TinyInt => 0,
                DataType::SmallInt => 1,
                DataType::Int => 2,
                _ => 3,
            };
            if rank(&result) >= rank(&data_type) {
                result
            } else {
                data_type
            }
        };
    }
    Ok(result)
}

fn function_type(name: &str, arguments: &[BoundExpression]) -> Result<DataType> {
    let arity = |minimum: usize, maximum: usize| -> Result<()> {
        ensure!(
            (minimum..=maximum).contains(&arguments.len()),
            "invalid argument count for {name}"
        );
        Ok(())
    };
    let strings = |slice: &[BoundExpression]| -> Result<()> {
        ensure!(
            slice
                .iter()
                .all(|argument| argument.data_type == DataType::String || argument.null_literal()),
            "{name} requires string arguments"
        );
        Ok(())
    };
    Ok(match name {
        "array" => {
            arity(0, 65536)?;
            DataType::Array(Box::new(common_type(arguments)?))
        }
        "map" => {
            arity(2, 65536)?;
            ensure!(arguments.len() % 2 == 0, "MAP requires key/value pairs");
            let keys = arguments.iter().step_by(2).cloned().collect::<Vec<_>>();
            let values = arguments
                .iter()
                .skip(1)
                .step_by(2)
                .cloned()
                .collect::<Vec<_>>();
            let key = common_type(&keys)?;
            ensure!(
                !matches!(
                    key,
                    DataType::Array(_) | DataType::Map(_, _) | DataType::Struct(_)
                ),
                "MAP key must be primitive"
            );
            DataType::Map(Box::new(key), Box::new(common_type(&values)?))
        }
        "struct" => {
            arity(1, 256)?;
            DataType::Struct(
                arguments
                    .iter()
                    .enumerate()
                    .map(|(i, a)| (format!("col{}", i + 1), a.data_type.clone()))
                    .collect(),
            )
        }
        "named_struct" => {
            arity(2, 512)?;
            ensure!(
                arguments.len() % 2 == 0,
                "NAMED_STRUCT requires name/value pairs"
            );
            let mut fields = Vec::new();
            for pair in arguments.chunks_exact(2) {
                let Kind::Literal(Value::String(name)) = &pair[0].kind else {
                    bail!("STRUCT field names must be constant strings");
                };
                let name = name.to_ascii_lowercase();
                ensure!(
                    !name.is_empty()
                        && name.bytes().all(|b| b.is_ascii_alphanumeric() || b == b'_'),
                    "invalid STRUCT field name"
                );
                ensure!(
                    !fields.iter().any(|(n, _)| n == &name),
                    "duplicate STRUCT field"
                );
                fields.push((name, pair[1].data_type.clone()));
            }
            DataType::Struct(fields)
        }
        "size" => {
            arity(1, 1)?;
            ensure!(
                matches!(
                    arguments[0].data_type,
                    DataType::Array(_) | DataType::Map(_, _)
                ),
                "SIZE requires ARRAY or MAP"
            );
            DataType::Int
        }
        "array_contains" => {
            arity(2, 2)?;
            let DataType::Array(element) = &arguments[0].data_type else {
                bail!("ARRAY_CONTAINS requires ARRAY");
            };
            ensure!(
                arguments[1].data_type == **element || arguments[1].null_literal(),
                "ARRAY_CONTAINS element type mismatch"
            );
            DataType::Boolean
        }
        "to_date" | "date_add" | "date_sub" => {
            arity(
                if name == "to_date" { 1 } else { 2 },
                if name == "to_date" { 1 } else { 2 },
            )?;
            ensure!(
                matches!(
                    arguments[0].data_type,
                    DataType::String | DataType::Date | DataType::Timestamp
                ),
                "date function requires date, timestamp or string"
            );
            if arguments.len() > 1 {
                ensure!(
                    matches!(
                        arguments[1].data_type,
                        DataType::TinyInt | DataType::SmallInt | DataType::Int | DataType::BigInt
                    ),
                    "date offset must be integer"
                );
            }
            DataType::Date
        }
        "datediff" => {
            arity(2, 2)?;
            DataType::Int
        }
        "year" | "month" | "day" | "dayofmonth" => {
            arity(1, 1)?;
            DataType::Int
        }
        "upper" | "ucase" | "lower" | "lcase" | "trim" | "ltrim" | "rtrim" | "reverse" => {
            arity(1, 1)?;
            strings(arguments)?;
            DataType::String
        }
        "length" | "char_length" | "character_length" => {
            arity(1, 1)?;
            strings(arguments)?;
            DataType::Int
        }
        "concat" => {
            arity(1, 256)?;
            strings(arguments)?;
            DataType::String
        }
        "concat_ws" => {
            arity(2, 256)?;
            strings(arguments)?;
            DataType::String
        }
        "substr" | "substring" => {
            arity(2, 3)?;
            strings(&arguments[..1])?;
            ensure!(
                arguments[1..].iter().all(|argument| matches!(
                    argument.data_type,
                    DataType::TinyInt | DataType::SmallInt | DataType::Int | DataType::BigInt
                ) || argument.null_literal()),
                "substring offsets require integers"
            );
            DataType::String
        }
        "replace" => {
            arity(3, 3)?;
            strings(arguments)?;
            DataType::String
        }
        "instr" => {
            arity(2, 2)?;
            strings(arguments)?;
            DataType::Int
        }
        "abs" => {
            arity(1, 1)?;
            require_numeric(&arguments[0])?;
            number_type(&arguments[0].data_type)
        }
        "ceil" | "ceiling" | "floor" => {
            arity(1, 1)?;
            require_numeric(&arguments[0])?;
            DataType::BigInt
        }
        "sqrt" => {
            arity(1, 1)?;
            require_numeric(&arguments[0])?;
            DataType::Double
        }
        "pow" | "power" => {
            arity(2, 2)?;
            for argument in arguments {
                require_numeric(argument)?;
            }
            DataType::Double
        }
        "round" => {
            arity(1, 2)?;
            for argument in arguments {
                require_numeric(argument)?;
            }
            if let DataType::Decimal { precision, scale } = arguments[0].data_type {
                let places = match arguments.get(1) {
                    None => 0,
                    Some(argument) => match argument.evaluate(&[]) {
                        Ok(Value::Integer(value)) => value,
                        Ok(Value::Null) => 0,
                        _ => bail!("DECIMAL ROUND scale must be a constant integer"),
                    },
                };
                ensure!(
                    (-38..=38).contains(&places),
                    "DECIMAL ROUND scale must be in -38..38"
                );
                // GenericUDFRound.getOutputTypeInfo: increase integer capacity
                // only when rounding, and retain the requested result scale.
                let output_scale = places.max(0) as u8;
                DataType::Decimal {
                    precision: precision
                        .saturating_sub(scale)
                        .saturating_add(output_scale)
                        .saturating_add(u8::from(places < i64::from(scale)))
                        .min(38),
                    scale: output_scale,
                }
            } else {
                arguments[0].data_type.clone()
            }
        }
        "coalesce" | "nvl" | "greatest" | "least" | "nullif" => {
            if matches!(name, "nvl" | "nullif") {
                arity(2, 2)?;
            } else if matches!(name, "greatest" | "least") {
                arity(2, 256)?;
                ensure!(
                    arguments.iter().all(|a| orderable(&a.data_type)),
                    "{name} requires orderable arguments without MAP fields"
                );
            } else {
                arity(1, 256)?;
            }
            common_type(arguments)?
        }
        "if" => {
            arity(3, 3)?;
            ensure!(
                arguments[0].data_type == DataType::Boolean || arguments[0].null_literal(),
                "IF condition must be BOOLEAN"
            );
            common_type(&arguments[1..])?
        }
        _ => bail!("unsupported scalar function {name}"),
    })
}

fn string(value: &Value) -> Result<&str> {
    if let Value::String(value) = value {
        Ok(value)
    } else {
        bail!("expected string")
    }
}
fn integer(value: &Value) -> Result<i64> {
    if let Value::Integer(value) = value {
        Ok(*value)
    } else {
        bail!("expected integer")
    }
}

fn function(
    name: &str,
    arguments: &[BoundExpression],
    row: &[Value],
    data_type: &DataType,
) -> Result<Value> {
    if matches!(name, "coalesce" | "nvl") {
        for argument in arguments {
            let value = argument.evaluate(row)?;
            if value != Value::Null {
                return Ok(cast(&value, data_type));
            }
        }
        return Ok(Value::Null);
    }
    if name == "if" {
        let index = if arguments[0].evaluate(row)? == Value::Boolean(true) {
            1
        } else {
            2
        };
        return Ok(cast(&arguments[index].evaluate(row)?, data_type));
    }
    let values = arguments
        .iter()
        .map(|argument| argument.evaluate(row))
        .collect::<Result<Vec<_>>>()?;
    match name {
        "array" => return crate::text::coerce(&Value::Array(values), data_type),
        "map" => {
            return crate::text::coerce(
                &Value::Map(
                    values
                        .chunks_exact(2)
                        .map(|p| (p[0].clone(), p[1].clone()))
                        .collect(),
                ),
                data_type,
            );
        }
        "struct" => {
            return Ok(Value::Struct(
                values
                    .into_iter()
                    .enumerate()
                    .map(|(i, v)| (format!("col{}", i + 1), v))
                    .collect(),
            ));
        }
        "named_struct" => {
            let DataType::Struct(fields) = data_type else {
                unreachable!()
            };
            return Ok(Value::Struct(
                fields
                    .iter()
                    .zip(values.chunks_exact(2))
                    .map(|((name, _), pair)| (name.clone(), pair[1].clone()))
                    .collect(),
            ));
        }
        _ => {}
    }
    if matches!(
        name,
        "to_date" | "date_add" | "date_sub" | "datediff" | "year" | "month" | "day" | "dayofmonth"
    ) {
        return crate::types::date_function(name, &values);
    }
    if name == "size" {
        return Ok(match &values[0] {
            Value::Array(v) => Value::Integer(v.len() as i64),
            Value::Map(v) => Value::Integer(v.len() as i64),
            Value::Null => Value::Null,
            _ => bail!("invalid collection"),
        });
    }
    if name == "array_contains" {
        return Ok(match &values[0] {
            Value::Array(v) if values[1] != Value::Null => Value::Boolean(v.contains(&values[1])),
            Value::Array(_) | Value::Null => Value::Null,
            _ => bail!("invalid ARRAY"),
        });
    }
    if name == "concat_ws" {
        if values[0] == Value::Null {
            return Ok(Value::Null);
        }
        let separator = string(&values[0])?;
        let parts = values[1..]
            .iter()
            .filter(|value| **value != Value::Null)
            .map(string)
            .collect::<Result<Vec<_>>>()?;
        let size = parts
            .iter()
            .map(|part| part.len())
            .sum::<usize>()
            .saturating_add(
                separator
                    .len()
                    .saturating_mul(parts.len().saturating_sub(1)),
            );
        ensure!(size <= MAX_STRING_BYTES, "concat_ws output exceeds 8 MiB");
        return Ok(Value::String(parts.join(separator)));
    }
    if name == "nullif" {
        let left = cast(&values[0], data_type);
        let right = cast(&values[1], data_type);
        return Ok(
            if left != Value::Null
                && right != Value::Null
                && compare_values(&left, &right) == Ordering::Equal
            {
                Value::Null
            } else {
                left
            },
        );
    }
    if values.contains(&Value::Null) {
        return Ok(Value::Null);
    }
    Ok(match name {
        "upper" | "ucase" => Value::String(string(&values[0])?.to_uppercase()),
        "lower" | "lcase" => Value::String(string(&values[0])?.to_lowercase()),
        "trim" => Value::String(string(&values[0])?.trim_matches(' ').to_owned()),
        "ltrim" => Value::String(string(&values[0])?.trim_start_matches(' ').to_owned()),
        "rtrim" => Value::String(string(&values[0])?.trim_end_matches(' ').to_owned()),
        "reverse" => Value::String(string(&values[0])?.chars().rev().collect()),
        "length" | "char_length" | "character_length" => {
            Value::Integer(string(&values[0])?.chars().count().try_into()?)
        }
        "concat" => {
            let parts = values.iter().map(string).collect::<Result<Vec<_>>>()?;
            ensure!(
                parts.iter().map(|part| part.len()).sum::<usize>() <= MAX_STRING_BYTES,
                "concat output exceeds 8 MiB"
            );
            Value::String(parts.concat())
        }
        "substr" | "substring" => {
            let text = string(&values[0])?;
            let position = integer(&values[1])?;
            let length = values
                .get(2)
                .map(integer)
                .transpose()?
                .unwrap_or(i64::MAX)
                .max(0) as u64;
            let count = text.chars().count() as i64;
            if position < -count || position > count {
                return Ok(Value::String(String::new()));
            }
            let start = if position < 0 {
                count.saturating_add(position).max(0)
            } else {
                position.saturating_sub(1).max(0)
            } as usize;
            Value::String(
                text.chars()
                    .skip(start)
                    .take(usize::try_from(length).unwrap_or(usize::MAX))
                    .collect(),
            )
        }
        "replace" => {
            let text = string(&values[0])?;
            let search = string(&values[1])?;
            let replacement = string(&values[2])?;
            if search.is_empty() {
                Value::String(text.to_owned())
            } else {
                let matches = text.matches(search).count();
                let size = text
                    .len()
                    .saturating_sub(matches.saturating_mul(search.len()))
                    .saturating_add(matches.saturating_mul(replacement.len()));
                ensure!(size <= MAX_STRING_BYTES, "replace output exceeds 8 MiB");
                Value::String(text.replace(search, replacement))
            }
        }
        "instr" => {
            let text = string(&values[0])?;
            Value::Integer(
                text.find(string(&values[1])?)
                    .map(|offset| text[..offset].chars().count() as i64 + 1)
                    .unwrap_or(0),
            )
        }
        "abs" => match &values[0] {
            Value::Decimal(value) => Value::Decimal(hive_sql::Decimal {
                unscaled: value
                    .unscaled
                    .checked_abs()
                    .context("ABS DECIMAL overflow")?,
                scale: value.scale,
            }),
            Value::Integer(value) => {
                Value::Integer(value.checked_abs().context("ABS integer overflow")?)
            }
            value => finite(as_number(value)?.abs())?,
        },
        "ceil" | "ceiling" | "floor" => {
            if let Value::Decimal(value) = values[0] {
                let factor = 10i128
                    .checked_pow(u32::from(value.scale))
                    .context("DECIMAL scale overflow")?;
                let mut integer = value.unscaled / factor;
                let rem = value.unscaled % factor;
                if (name == "floor" && rem < 0) || (name != "floor" && rem > 0) {
                    integer = integer
                        .checked_add(if rem < 0 { -1 } else { 1 })
                        .context("DECIMAL ceiling overflow")?;
                }
                return Ok(i64::try_from(integer)
                    .map(Value::Integer)
                    .unwrap_or(Value::Null));
            }
            if let Value::Integer(value) = values[0] {
                return Ok(Value::Integer(value));
            }
            let number = as_number(&values[0])?;
            let number = if name == "floor" {
                number.floor()
            } else {
                number.ceil()
            };
            integer_cast(number)
                .map(Value::Integer)
                .unwrap_or(Value::Null)
        }
        "sqrt" => {
            let number = as_number(&values[0])?;
            if number < 0.0 {
                Value::Null
            } else {
                finite(number.sqrt())?
            }
        }
        "power" | "pow" => finite(as_number(&values[0])?.powf(as_number(&values[1])?))?,
        "round" => {
            if let Value::Integer(value) = values[0] {
                let places = values.get(1).map(integer).transpose()?.unwrap_or(0);
                if places >= 0 {
                    return Ok(Value::Integer(value));
                }
                if places < -19 {
                    return Ok(Value::Integer(0));
                }
                let factor = 10i128.pow((-places) as u32);
                let value = i128::from(value);
                let increment = if (value % factor).unsigned_abs() >= factor as u128 / 2 {
                    value.signum()
                } else {
                    0
                };
                return Ok(i64::try_from((value / factor + increment) * factor)
                    .map(Value::Integer)
                    .unwrap_or(Value::Null));
            }
            if let Value::Decimal(value) = values[0] {
                let places = match values.get(1) {
                    None => 0,
                    Some(Value::Integer(v)) => *v,
                    _ => bail!("DECIMAL ROUND scale must be an integer"),
                };
                let rounded = if places >= 0 {
                    value.rescale(38, value.scale.min(places as u8))
                } else {
                    let exponent = u32::from(value.scale) + (-places) as u32;
                    if exponent > 38 {
                        Some(hive_sql::Decimal {
                            unscaled: 0,
                            scale: 0,
                        })
                    } else {
                        let divisor = 10i128.pow(exponent);
                        let quotient = value.unscaled / divisor;
                        let remainder = value.unscaled % divisor;
                        let increment = if remainder.unsigned_abs() >= divisor as u128 / 2 {
                            value.unscaled.signum()
                        } else {
                            0
                        };
                        quotient
                            .checked_add(increment)
                            .and_then(|v| v.checked_mul(10i128.pow((-places) as u32)))
                            .map(|unscaled| hive_sql::Decimal { unscaled, scale: 0 })
                    }
                };
                return Ok(rounded
                    .map(Value::Decimal)
                    .map(|v| cast(&v, data_type))
                    .unwrap_or(Value::Null));
            }
            let places = values.get(1).map(as_number).transpose()?.unwrap_or(0.0);
            ensure!(
                places.fract() == 0.0 && (-308.0..=308.0).contains(&places),
                "ROUND scale must be an integer in -308..308"
            );
            let factor = 10f64.powi(places as i32);
            finite((as_number(&values[0])? * factor).round() / factor)?
        }
        "greatest" | "least" => {
            let values = values.iter().map(|value| cast(value, data_type));
            let value = if name == "greatest" {
                values.max_by(compare_values)
            } else {
                values.min_by(compare_values)
            };
            value.context("missing function argument")?
        }
        _ => bail!("unsupported scalar function {name}"),
    })
}

pub(crate) fn compare_values(left: &Value, right: &Value) -> Ordering {
    match (left, right) {
        (Value::Decimal(a), Value::Integer(b)) => crate::types::compare_decimal(
            *a,
            hive_sql::Decimal {
                unscaled: i128::from(*b),
                scale: 0,
            },
        ),
        (Value::Integer(a), Value::Decimal(b)) => crate::types::compare_decimal(
            hive_sql::Decimal {
                unscaled: i128::from(*a),
                scale: 0,
            },
            *b,
        ),
        (Value::Decimal(_), Value::Float(_)) | (Value::Float(_), Value::Decimal(_)) => {
            as_number(left)
                .expect("finite decimal")
                .partial_cmp(&as_number(right).expect("finite decimal"))
                .expect("finite numeric comparison")
        }
        (Value::Integer(integer), Value::Float(float)) => compare_integer_float(*integer, *float),
        (Value::Float(float), Value::Integer(integer)) => {
            compare_integer_float(*integer, *float).reverse()
        }
        _ => crate::compare(left, right),
    }
}
fn compare_integer_float(integer: i64, float: f64) -> Ordering {
    if float >= 9_223_372_036_854_775_808.0 {
        return Ordering::Less;
    }
    if float < -9_223_372_036_854_775_808.0 {
        return Ordering::Greater;
    }
    match integer.cmp(&(float as i64)) {
        Ordering::Equal if float.fract() > 0.0 => Ordering::Less,
        Ordering::Equal if float.fract() < 0.0 => Ordering::Greater,
        ordering => ordering,
    }
}

#[derive(Clone, Debug, PartialEq)]
pub(super) enum BoundCondition {
    Compare(BoundExpression, CompareOp, BoundExpression),
    IsNull(BoundExpression, bool),
    Truth(BoundExpression),
    And(Box<Self>, Box<Self>),
    Or(Box<Self>, Box<Self>),
    Not(Box<Self>),
}
impl BoundCondition {
    pub fn bind(condition: &Condition, resolve: &mut Resolver<'_>) -> Result<Self> {
        Ok(match condition {
            Condition::Compare { left, op, right } => {
                let left = BoundExpression::bind(left, resolve)?;
                let right = BoundExpression::bind(right, resolve)?;
                ensure!(
                    left.null_literal()
                        || right.null_literal()
                        || left.data_type == right.data_type
                        || (numeric(&left.data_type) && numeric(&right.data_type)),
                    "comparison operands have incompatible types"
                );
                Self::Compare(left, *op, right)
            }
            Condition::IsNull {
                expression,
                negated,
            } => Self::IsNull(BoundExpression::bind(expression, resolve)?, *negated),
            Condition::Truth(expression) => {
                let expression = BoundExpression::bind(expression, resolve)?;
                ensure!(
                    expression.data_type == DataType::Boolean || expression.null_literal(),
                    "predicate expression must be BOOLEAN"
                );
                Self::Truth(expression)
            }
            Condition::And(left, right) => Self::And(
                Box::new(Self::bind(left, resolve)?),
                Box::new(Self::bind(right, resolve)?),
            ),
            Condition::Or(left, right) => Self::Or(
                Box::new(Self::bind(left, resolve)?),
                Box::new(Self::bind(right, resolve)?),
            ),
            Condition::Not(value) => Self::Not(Box::new(Self::bind(value, resolve)?)),
        })
    }
    pub fn matches(&self, row: &[Value]) -> Result<bool> {
        Ok(self.evaluate(row)? == Some(true))
    }
    fn evaluate(&self, row: &[Value]) -> Result<Option<bool>> {
        Ok(match self {
            Self::Compare(left, op, right) => {
                let left = left.evaluate(row)?;
                let right = right.evaluate(row)?;
                if left == Value::Null || right == Value::Null {
                    None
                } else {
                    let order = compare_values(&left, &right);
                    Some(match op {
                        CompareOp::Eq => order.is_eq(),
                        CompareOp::Ne => !order.is_eq(),
                        CompareOp::Lt => order.is_lt(),
                        CompareOp::Le => !order.is_gt(),
                        CompareOp::Gt => order.is_gt(),
                        CompareOp::Ge => !order.is_lt(),
                    })
                }
            }
            Self::IsNull(expression, negated) => {
                Some((expression.evaluate(row)? == Value::Null) != *negated)
            }
            Self::Truth(expression) => match expression.evaluate(row)? {
                Value::Boolean(value) => Some(value),
                Value::Null => None,
                _ => bail!("predicate expression must be BOOLEAN"),
            },
            Self::Not(value) => value.evaluate(row)?.map(|value| !value),
            Self::And(left, right) => match (left.evaluate(row)?, right.evaluate(row)?) {
                (Some(false), _) | (_, Some(false)) => Some(false),
                (Some(true), Some(true)) => Some(true),
                _ => None,
            },
            Self::Or(left, right) => match (left.evaluate(row)?, right.evaluate(row)?) {
                (Some(true), _) | (_, Some(true)) => Some(true),
                (Some(false), Some(false)) => Some(false),
                _ => None,
            },
        })
    }
}
