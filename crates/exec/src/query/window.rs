//! Ranking windows are evaluated after filtering and before projection.
use super::*;
use hive_sql::WindowFunction;

pub(super) fn contains(expression: &Expression) -> bool {
    match expression {
        Expression::Window { .. } => true,
        Expression::Unary { expression, .. } | Expression::Cast { expression, .. } => {
            contains(expression)
        }
        Expression::Binary { left, right, .. } => contains(left) || contains(right),
        Expression::Subscript { expression, key } => contains(expression) || contains(key),
        Expression::ScalarFunction { arguments, .. } => arguments.iter().any(contains),
        Expression::Condition(condition) => condition_contains(condition),
        _ => false,
    }
}

fn condition_contains(condition: &hive_sql::Condition) -> bool {
    use hive_sql::Condition;
    match condition {
        Condition::Compare { left, right, .. } => contains(left) || contains(right),
        Condition::IsNull { expression, .. } | Condition::Truth(expression) => contains(expression),
        Condition::And(left, right) | Condition::Or(left, right) => {
            condition_contains(left) || condition_contains(right)
        }
        Condition::Not(condition) => condition_contains(condition),
    }
}

pub(super) struct Plan {
    pub source: Expression,
    function: WindowFunction,
    partition: Vec<BoundExpression>,
    order: Vec<BoundExpression>,
    specs: Vec<SortSpec>,
}

impl Plan {
    pub fn bind(source: &Expression, columns: &[&Column]) -> Result<Self> {
        let Expression::Window {
            function,
            partition_by,
            order_by,
        } = source
        else {
            bail!("expected ranking window");
        };
        let mut bind = |expression: &Expression| {
            BoundExpression::bind(expression, &mut |expression| {
                let Expression::Column(name) = expression else {
                    bail!(
                        "nested windows and aggregates in ranking windows require a derived table"
                    );
                };
                BoundExpression::bind_column(name, columns)
            })
        };
        Ok(Self {
            source: source.clone(),
            function: *function,
            partition: partition_by.iter().map(&mut bind).collect::<Result<_>>()?,
            order: order_by
                .iter()
                .map(|order| bind(&order.expression))
                .collect::<Result<_>>()?,
            specs: order_by.iter().map(SortSpec::from).collect(),
        })
    }
}

struct Entry {
    index: usize,
    partition: Key,
    order: Vec<Value>,
}

pub(super) fn evaluate(plans: &[Plan], rows: &mut [Vec<Value>], budget: &mut Budget) -> Result<()> {
    for plan in plans {
        let mut entries = Vec::new();
        let mut temporary_bytes = 0usize;
        for (index, row) in rows.iter().enumerate() {
            if index % 1024 == 0 {
                crate::control::checkpoint()?;
            }
            let partition = plan
                .partition
                .iter()
                .map(|expression| expression.evaluate(row))
                .collect::<Result<Vec<_>>>()?;
            let order = plan
                .order
                .iter()
                .map(|expression| expression.evaluate(row))
                .collect::<Result<Vec<_>>>()?;
            let bytes = Budget::row_bytes(&partition, 0) + Budget::row_bytes(&order, 0);
            budget.reserve(&partition, 0)?;
            budget.reserve(&order, 0)?;
            temporary_bytes += bytes;
            entries.push(Entry {
                index,
                partition: Key(partition),
                order,
            });
        }
        crate::control::checkpoint()?;
        entries.sort_by(|a, b| {
            a.partition
                .cmp(&b.partition)
                .then_with(|| sort_order(&a.order, &b.order, &plan.specs))
                .then_with(|| a.index.cmp(&b.index))
        });
        let mut row_number = 0i64;
        let mut rank = 0i64;
        let mut dense = 0i64;
        for (position, entry) in entries.iter().enumerate() {
            if position % 1024 == 0 {
                crate::control::checkpoint()?;
            }
            let previous = position.checked_sub(1).map(|p| &entries[p]);
            let partition_start =
                previous.is_none_or(|previous| previous.partition != entry.partition);
            let peer_start = partition_start
                || previous.is_some_and(|previous| {
                    !sort_order(&previous.order, &entry.order, &plan.specs).is_eq()
                });
            if partition_start {
                row_number = 0;
                dense = 0;
            }
            row_number = row_number
                .checked_add(1)
                .context("window row count overflow")?;
            if peer_start {
                rank = row_number;
                dense = dense.checked_add(1).context("window rank overflow")?;
            }
            let value = Value::Integer(match plan.function {
                WindowFunction::RowNumber => row_number,
                WindowFunction::Rank => rank,
                WindowFunction::DenseRank => dense,
            });
            budget.reserve(std::slice::from_ref(&value), 0)?;
            rows[entry.index].push(value);
        }
        drop(entries);
        budget.release(temporary_bytes)?;
    }
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn ranking_windows_enforce_the_retained_state_budget() -> Result<()> {
        let query = hive_sql::parse("SELECT ROW_NUMBER() OVER (ORDER BY id) FROM t")?.remove(0);
        let Statement::Select { projections, .. } = query else {
            unreachable!()
        };
        let column = Column {
            name: "id".into(),
            data_type: DataType::Int,
        };
        let plan = Plan::bind(&projections[0].expression, &[&column])?;
        let mut rows = vec![vec![Value::Integer(1)], vec![Value::Integer(2)]];
        assert!(evaluate(&[plan], &mut rows, &mut Budget(16)).is_err());
        Ok(())
    }
}
