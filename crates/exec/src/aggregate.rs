//! Aggregate state shared by grouped and ungrouped SELECT execution.
use anyhow::{Context, Result, bail, ensure};
use hive_sql::{AggregateFunction, Value};
use std::cmp::Ordering;

pub(crate) struct Aggregate {
    function: AggregateFunction,
    count: i64,
    integer_sum: i128,
    float_sum: f64,
    has_float: bool,
    extreme: Option<Value>,
    decimal_sum: Option<hive_sql::Decimal>,
}

impl Aggregate {
    /// The accumulator itself is fixed size. Only string extrema own extra data.
    pub(crate) fn heap_bytes(&self) -> usize {
        match &self.extreme {
            Some(value) => value.heap_bytes(),
            _ => 0,
        }
    }

    pub(crate) fn new(function: AggregateFunction) -> Self {
        Self {
            function,
            count: 0,
            integer_sum: 0,
            float_sum: 0.0,
            has_float: false,
            extreme: None,
            decimal_sum: None,
        }
    }

    pub(crate) fn push(&mut self, value: Option<&Value>) -> Result<()> {
        if matches!(value, Some(Value::Null)) {
            return Ok(());
        }
        ensure!(
            value.is_some() || self.function == AggregateFunction::Count,
            "only COUNT accepts *"
        );
        self.count = self
            .count
            .checked_add(1)
            .context("aggregate count exceeds BIGINT")?;
        if self.function == AggregateFunction::Count {
            return Ok(());
        }
        let value = value.context("aggregate requires a value")?;
        match self.function {
            AggregateFunction::Count => unreachable!(),
            AggregateFunction::Sum | AggregateFunction::Avg => match value {
                Value::Decimal(value) => {
                    if let Some(sum) = &mut self.decimal_sum {
                        ensure!(sum.scale == value.scale, "aggregate DECIMAL scale changed");
                        sum.unscaled = sum
                            .unscaled
                            .checked_add(value.unscaled)
                            .context("DECIMAL SUM overflow")?;
                    } else {
                        self.decimal_sum = Some(*value);
                    }
                }
                Value::Integer(number)
                    if !self.has_float && self.function == AggregateFunction::Sum =>
                {
                    self.integer_sum = self
                        .integer_sum
                        .checked_add(i128::from(*number))
                        .context("SUM accumulator overflow")?;
                }
                Value::Integer(number) => {
                    self.start_float_sum();
                    self.float_sum += *number as f64;
                    ensure!(
                        self.float_sum.is_finite(),
                        "aggregate floating point sum overflow"
                    );
                }
                Value::Float(number) => {
                    ensure!(
                        number.is_finite(),
                        "aggregate requires finite numeric values"
                    );
                    self.start_float_sum();
                    self.float_sum += number;
                    ensure!(
                        self.float_sum.is_finite(),
                        "aggregate floating point sum overflow"
                    );
                }
                _ => bail!("SUM and AVG require numeric values"),
            },
            AggregateFunction::Min | AggregateFunction::Max => {
                let replace = self.extreme.as_ref().is_none_or(|previous| {
                    let order = crate::compare(value, previous);
                    (self.function == AggregateFunction::Min && order == Ordering::Less)
                        || (self.function == AggregateFunction::Max && order == Ordering::Greater)
                });
                if replace {
                    self.extreme = Some(value.clone());
                }
            }
        }
        Ok(())
    }

    fn start_float_sum(&mut self) {
        if !self.has_float {
            self.float_sum = self.integer_sum as f64;
            self.has_float = true;
        }
    }

    pub(crate) fn finish(self) -> Result<Value> {
        if self.function == AggregateFunction::Count {
            return Ok(Value::Integer(self.count));
        }
        if self.count == 0 {
            return Ok(Value::Null);
        }
        if let Some(sum) = self.decimal_sum {
            if self.function == AggregateFunction::Sum {
                return Ok(Value::Decimal(
                    sum.rescale(38, sum.scale)
                        .context("DECIMAL SUM precision overflow")?,
                ));
            }
            let ty = hive_metastore::DataType::Decimal {
                precision: 38,
                scale: sum.scale.saturating_add(4).min(38),
            };
            return crate::types::decimal_arithmetic(
                &Value::Decimal(sum),
                hive_sql::ArithmeticOp::Divide,
                &Value::Integer(self.count),
                &ty,
            );
        }
        Ok(match self.function {
            AggregateFunction::Count => unreachable!(),
            AggregateFunction::Sum if self.has_float => Value::Float(self.float_sum),
            AggregateFunction::Sum => Value::Integer(
                i64::try_from(self.integer_sum).context("SUM result exceeds BIGINT")?,
            ),
            AggregateFunction::Avg => Value::Float(self.float_sum / self.count as f64),
            AggregateFunction::Min | AggregateFunction::Max => self.extreme.unwrap_or(Value::Null),
        })
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn empty_results_and_count_null_semantics() {
        for function in [
            AggregateFunction::Sum,
            AggregateFunction::Avg,
            AggregateFunction::Min,
            AggregateFunction::Max,
        ] {
            assert_eq!(Aggregate::new(function).finish().unwrap(), Value::Null);
        }
        let mut count = Aggregate::new(AggregateFunction::Count);
        assert_eq!(
            Aggregate::new(AggregateFunction::Count).finish().unwrap(),
            Value::Integer(0)
        );
        count.push(None).unwrap();
        count.push(Some(&Value::Null)).unwrap();
        count.push(Some(&Value::Integer(7))).unwrap();
        assert_eq!(count.finish().unwrap(), Value::Integer(2));
    }

    #[test]
    fn sum_checks_final_integer_range_and_average_uses_float() {
        let mut sum = Aggregate::new(AggregateFunction::Sum);
        sum.push(Some(&Value::Integer(i64::MAX))).unwrap();
        sum.push(Some(&Value::Integer(1))).unwrap();
        sum.push(Some(&Value::Integer(-1))).unwrap();
        assert_eq!(sum.finish().unwrap(), Value::Integer(i64::MAX));
        let mut overflow = Aggregate::new(AggregateFunction::Sum);
        overflow.push(Some(&Value::Integer(i64::MAX))).unwrap();
        overflow.push(Some(&Value::Integer(1))).unwrap();
        assert!(overflow.finish().is_err());
        let mut avg = Aggregate::new(AggregateFunction::Avg);
        avg.push(Some(&Value::Integer(2))).unwrap();
        avg.push(Some(&Value::Integer(3))).unwrap();
        avg.push(Some(&Value::Null)).unwrap();
        assert_eq!(avg.finish().unwrap(), Value::Float(2.5));
    }

    #[test]
    fn extremes_compare_values_and_float_sum_rejects_overflow() {
        let mut minimum = Aggregate::new(AggregateFunction::Min);
        let mut maximum = Aggregate::new(AggregateFunction::Max);
        for number in [2, -7, 4] {
            minimum.push(Some(&Value::Integer(number))).unwrap();
            maximum.push(Some(&Value::Integer(number))).unwrap();
        }
        assert_eq!(minimum.finish().unwrap(), Value::Integer(-7));
        assert_eq!(maximum.finish().unwrap(), Value::Integer(4));
        let mut sum = Aggregate::new(AggregateFunction::Sum);
        sum.push(Some(&Value::Float(f64::MAX))).unwrap();
        assert!(sum.push(Some(&Value::Float(f64::MAX))).is_err());
    }
}
