use anyhow::{Result, ensure};
use hive_metastore::{Column, DataType};
use hive_sql::{CompareOp, Predicate, Value};
use std::cmp::Ordering;

pub(crate) struct Filter {
    predicate: Option<BoundPredicate>,
    column_count: usize,
}

enum BoundPredicate {
    Computed {
        expression: crate::query::expression::BoundExpression,
        op: Option<CompareOp>,
        value: Value,
        negated: bool,
    },
    Compare {
        index: usize,
        op: CompareOp,
        value: Value,
    },
    IsNull {
        index: usize,
        negated: bool,
    },
    And(Box<Self>, Box<Self>),
    Or(Box<Self>, Box<Self>),
}

impl Filter {
    pub(crate) fn batch_mask(
        &self,
        batch: &arrow::record_batch::RecordBatch,
    ) -> Result<Option<arrow::array::BooleanArray>> {
        match &self.predicate {
            Some(p) => p.batch_mask(batch),
            None => Ok(None),
        }
    }
    // Missing columns are possibly true. Only prune an input row when no
    // completion from the other side of the join can satisfy the predicate.
    pub(crate) fn may_match_side(&self, row: &[Value], offset: usize) -> bool {
        self.predicate
            .as_ref()
            .is_none_or(|p| p.evaluate(row, offset, true))
    }
    pub(crate) fn left_width(&self, right_width: usize) -> usize {
        self.column_count - right_width
    }
    pub(crate) fn bind(predicate: Option<&Predicate>, columns: &[&Column]) -> Result<Self> {
        Ok(Self {
            predicate: predicate
                .map(|predicate| BoundPredicate::bind(predicate, columns))
                .transpose()?,
            column_count: columns.len(),
        })
    }

    pub(crate) fn matches(&self, row: &[Value]) -> bool {
        self.predicate
            .as_ref()
            .is_none_or(|predicate| predicate.evaluate(row, 0, false))
    }

    pub(crate) fn may_match_partition(&self, values: &[Value]) -> bool {
        let Some(offset) = self.column_count.checked_sub(values.len()) else {
            return true;
        };
        self.predicate
            .as_ref()
            .is_none_or(|predicate| predicate.evaluate(values, offset, true))
    }
}

impl BoundPredicate {
    /// The scalar predicate remains the final check. Only discard a row
    /// early when the vector expression proves it cannot pass the WHERE.
    fn batch_mask(
        &self,
        batch: &arrow::record_batch::RecordBatch,
    ) -> Result<Option<arrow::array::BooleanArray>> {
        use arrow::{
            array::{Int8Array, Int16Array, Int32Array, Int64Array},
            compute::{and_kleene, is_not_null, is_null, kernels::cmp, or_kleene},
            datatypes::DataType as Kind,
        };
        Ok(match self {
            Self::And(a, b) => match (a.batch_mask(batch)?, b.batch_mask(batch)?) {
                (Some(x), Some(y)) => Some(and_kleene(&x, &y)?),
                (x, y) => x.or(y),
            },
            Self::Or(a, b) => match (a.batch_mask(batch)?, b.batch_mask(batch)?) {
                (Some(x), Some(y)) => Some(or_kleene(&x, &y)?),
                _ => None,
            },
            Self::IsNull { index, negated } if *index < batch.num_columns() => {
                let array = batch.column(*index).as_ref();
                Some(if *negated {
                    is_not_null(array)?
                } else {
                    is_null(array)?
                })
            }
            Self::Compare {
                index,
                op,
                value: Value::Integer(value),
            } if *index < batch.num_columns() => {
                let array = batch.column(*index);
                let compare = match op {
                    CompareOp::Eq => cmp::eq,
                    CompareOp::Ne => cmp::neq,
                    CompareOp::Gt => cmp::gt,
                    CompareOp::Ge => cmp::gt_eq,
                    CompareOp::Lt => cmp::lt,
                    CompareOp::Le => cmp::lt_eq,
                };
                match array.data_type() {
                    Kind::Int8 => i8::try_from(*value)
                        .ok()
                        .map(|v| compare(array, &Int8Array::new_scalar(v)))
                        .transpose()?,
                    Kind::Int16 => i16::try_from(*value)
                        .ok()
                        .map(|v| compare(array, &Int16Array::new_scalar(v)))
                        .transpose()?,
                    Kind::Int32 => i32::try_from(*value)
                        .ok()
                        .map(|v| compare(array, &Int32Array::new_scalar(v)))
                        .transpose()?,
                    Kind::Int64 => Some(compare(array, &Int64Array::new_scalar(*value))?),
                    _ => None,
                }
            }
            _ => None,
        })
    }
    fn bind(predicate: &Predicate, columns: &[&Column]) -> Result<Self> {
        let column_index = |name: &str| crate::query::resolve(columns, name);
        Ok(match predicate {
            Predicate::Compare { column, op, value } => {
                if column_index(column).is_err() {
                    let expression =
                        crate::query::expression::BoundExpression::bind_column(column, columns)?;
                    let value = if expression.data_type.is_numeric()
                        && matches!(
                            value,
                            Value::Integer(_) | Value::Float(_) | Value::Decimal(_)
                        ) {
                        value.clone()
                    } else {
                        crate::text::coerce(value, &expression.data_type)?
                    };
                    return Ok(Self::Computed {
                        expression,
                        op: Some(*op),
                        value,
                        negated: false,
                    });
                }
                let index = column_index(column)?;
                let data_type = &columns[index].data_type;
                let numeric_column = matches!(
                    data_type,
                    DataType::TinyInt
                        | DataType::SmallInt
                        | DataType::Int
                        | DataType::BigInt
                        | DataType::Float
                        | DataType::Double
                        | DataType::Decimal { .. }
                );
                let value = if numeric_column
                    && matches!(
                        value,
                        Value::Integer(_) | Value::Float(_) | Value::Decimal(_)
                    ) {
                    if let Value::Float(number) = value {
                        ensure!(number.is_finite(), "comparison value must be finite");
                    }
                    // A comparison literal may exceed the column's storage range.
                    // Keep its precision instead of narrowing it to the stored type.
                    value.clone()
                } else {
                    crate::text::coerce(value, data_type)?
                };
                Self::Compare {
                    index,
                    op: *op,
                    value,
                }
            }
            Predicate::IsNull { column, negated } => match column_index(column) {
                Ok(index) => Self::IsNull {
                    index,
                    negated: *negated,
                },
                Err(_) => Self::Computed {
                    expression: crate::query::expression::BoundExpression::bind_column(
                        column, columns,
                    )?,
                    op: None,
                    value: Value::Null,
                    negated: *negated,
                },
            },
            Predicate::And(left, right) => Self::And(
                Box::new(Self::bind(left, columns)?),
                Box::new(Self::bind(right, columns)?),
            ),
            Predicate::Or(left, right) => Self::Or(
                Box::new(Self::bind(left, columns)?),
                Box::new(Self::bind(right, columns)?),
            ),
        })
    }

    fn evaluate(&self, row: &[Value], offset: usize, missing_may_match: bool) -> bool {
        let lookup = |index: usize| index.checked_sub(offset).and_then(|index| row.get(index));
        match self {
            Self::Computed {
                expression,
                op,
                value,
                negated,
            } => {
                if missing_may_match {
                    return true;
                }
                let Ok(actual) = expression.evaluate(row) else {
                    return false;
                };
                let Some(op) = op else {
                    return (actual == Value::Null) != *negated;
                };
                if actual == Value::Null || *value == Value::Null {
                    return false;
                }
                let ordering = crate::query::expression::compare_values(&actual, value);
                match op {
                    CompareOp::Eq => ordering.is_eq(),
                    CompareOp::Ne => !ordering.is_eq(),
                    CompareOp::Lt => ordering.is_lt(),
                    CompareOp::Le => !ordering.is_gt(),
                    CompareOp::Gt => ordering.is_gt(),
                    CompareOp::Ge => !ordering.is_lt(),
                }
            }
            Self::Compare { index, op, value } => {
                if matches!(value, Value::Null) {
                    return false;
                }
                let Some(actual) = lookup(*index) else {
                    return missing_may_match;
                };
                if matches!(actual, Value::Null) {
                    return false;
                }
                let ordering = numeric_compare(actual, value);
                match op {
                    CompareOp::Eq => ordering == Ordering::Equal,
                    CompareOp::Ne => ordering != Ordering::Equal,
                    CompareOp::Lt => ordering == Ordering::Less,
                    CompareOp::Le => ordering != Ordering::Greater,
                    CompareOp::Gt => ordering == Ordering::Greater,
                    CompareOp::Ge => ordering != Ordering::Less,
                }
            }
            Self::IsNull { index, negated } => lookup(*index)
                .map(|value| matches!(value, Value::Null) != *negated)
                .unwrap_or(missing_may_match),
            // For this predicate grammar, AND is true only when both operands
            // are true, and OR is true when either operand is true. Mapping SQL
            // UNKNOWN to false therefore preserves WHERE's retained rows.
            // During pruning, unavailable ordinary columns may still be true.
            Self::And(left, right) => {
                left.evaluate(row, offset, missing_may_match)
                    && right.evaluate(row, offset, missing_may_match)
            }
            Self::Or(left, right) => {
                left.evaluate(row, offset, missing_may_match)
                    || right.evaluate(row, offset, missing_may_match)
            }
        }
    }
}

fn numeric_compare(left: &Value, right: &Value) -> Ordering {
    match (left, right) {
        (Value::Integer(integer), Value::Float(float)) => integer_float_compare(*integer, *float),
        (Value::Float(float), Value::Integer(integer)) => {
            integer_float_compare(*integer, *float).reverse()
        }
        _ => crate::query::expression::compare_values(left, right),
    }
}

fn integer_float_compare(integer: i64, float: f64) -> Ordering {
    // i64::MAX rounds up to 2^63 when converted to f64.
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

#[cfg(test)]
mod tests {
    use super::*;

    fn comparison(column: &str, value: Value) -> Predicate {
        Predicate::Compare {
            column: column.into(),
            op: CompareOp::Eq,
            value,
        }
    }

    #[test]
    fn partition_pruning_preserves_possible_matches_under_or() -> Result<()> {
        let id = Column {
            name: "id".into(),
            data_type: DataType::Int,
        };
        let day = Column {
            name: "day".into(),
            data_type: DataType::String,
        };
        let columns = [&id, &day];
        let ordinary = comparison("ID", Value::Integer(1));
        let partition = comparison("DAY", Value::String("today".into()));
        let conjunction = Filter::bind(
            Some(&Predicate::And(
                Box::new(ordinary.clone()),
                Box::new(partition.clone()),
            )),
            &columns,
        )?;
        let disjunction = Filter::bind(
            Some(&Predicate::Or(Box::new(ordinary), Box::new(partition))),
            &columns,
        )?;
        assert!(!conjunction.may_match_partition(&[Value::String("yesterday".into())]));
        assert!(conjunction.may_match_partition(&[Value::String("today".into())]));
        assert!(disjunction.may_match_partition(&[Value::String("yesterday".into())]));
        assert!(disjunction.matches(&[Value::Integer(1), Value::Null]));
        assert!(!conjunction.matches(&[Value::Integer(1), Value::Null]));
        Ok(())
    }

    #[test]
    fn null_comparisons_and_is_null_follow_where_semantics() -> Result<()> {
        let column = Column {
            name: "id".into(),
            data_type: DataType::Int,
        };
        let columns = [&column];
        let equals_null = Filter::bind(Some(&comparison("id", Value::Null)), &columns)?;
        assert!(!equals_null.matches(&[Value::Null]));
        assert!(!equals_null.may_match_partition(&[]));
        let is_null = Filter::bind(
            Some(&Predicate::IsNull {
                column: "id".into(),
                negated: false,
            }),
            &columns,
        )?;
        assert!(is_null.matches(&[Value::Null]));
        assert!(is_null.may_match_partition(&[]));
        assert!(!is_null.may_match_partition(&[Value::Integer(1)]));
        Ok(())
    }

    #[test]
    fn numeric_comparisons_preserve_big_integer_precision() -> Result<()> {
        assert_eq!(
            integer_float_compare(9_007_199_254_740_993, 9_007_199_254_740_992.0),
            Ordering::Greater
        );
        assert_eq!(
            integer_float_compare(i64::MAX, i64::MAX as f64),
            Ordering::Less
        );
        assert_eq!(integer_float_compare(-1, -1.5), Ordering::Greater);
        let column = Column {
            name: "id".into(),
            data_type: DataType::Int,
        };
        let filter = Filter::bind(Some(&comparison("id", Value::Float(1.5))), &[&column])?;
        assert!(!filter.matches(&[Value::Integer(1)]));
        assert!(Filter::bind(Some(&comparison("missing", Value::Integer(1))), &[&column]).is_err());
        Ok(())
    }
}
