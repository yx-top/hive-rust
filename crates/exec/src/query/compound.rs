use super::*;

pub(super) struct Relation {
    pub columns: Vec<Column>,
    pub rows: Vec<Vec<Value>>,
    untyped_nulls: Vec<bool>,
}

impl Relation {
    pub fn qualified(&self, qualifier: &str) -> Result<Vec<Column>> {
        let mut names = BTreeSet::new();
        self.columns
            .iter()
            .map(|column| {
                ensure!(
                    names.insert(column.name.to_ascii_lowercase()),
                    "duplicate column in query source: {}",
                    column.name
                );
                Ok(Column {
                    name: format!("{qualifier}.{}", column.name),
                    data_type: column.data_type.clone(),
                })
            })
            .collect()
    }
}

#[derive(Default, Clone)]
pub(super) struct Scope {
    pub ctes: BTreeMap<String, Arc<Relation>>,
    pub depth: usize,
}

impl Scope {
    pub fn child(&self) -> Self {
        Self {
            ctes: self.ctes.clone(),
            depth: self.depth + 1,
        }
    }
}

fn untyped_columns(query: &Statement) -> Vec<bool> {
    match query {
        Statement::Constants(values) => values
            .iter()
            .map(|(value, _)| *value == Value::Null)
            .collect(),
        Statement::Expressions(projections) | Statement::Select { projections, .. } => projections
            .iter()
            .map(|p| matches!(p.expression, Expression::Literal(Value::Null)))
            .collect(),
        Statement::Union { left, right, .. } => untyped_columns(left)
            .into_iter()
            .zip(untyped_columns(right))
            .map(|(a, b)| a && b)
            .collect(),
        Statement::With { query, .. } => untyped_columns(query),
        _ => Vec::new(),
    }
}

fn materialize(
    catalog: &Catalog,
    database: &str,
    user: &str,
    query: Statement,
    scope: &Scope,
    budget: &mut Budget,
) -> Result<Relation> {
    let untyped_nulls = untyped_columns(&query);
    let mut result = Relation {
        columns: Vec::new(),
        rows: Vec::new(),
        untyped_nulls,
    };
    run_scoped(
        catalog,
        database,
        user,
        query,
        &mut |names, types, row| {
            if let Some(row) = row {
                crate::control::checkpoint()?;
                budget.reserve(row, 0)?;
                result.rows.push(row.to_vec());
            } else {
                result.columns = names
                    .iter()
                    .zip(types)
                    .map(|(name, ty)| Column {
                        name: name.clone(),
                        data_type: ty.clone(),
                    })
                    .collect();
            }
            Ok(())
        },
        &scope.child(),
    )?;
    Ok(result)
}

fn numeric_rank(ty: &DataType) -> Option<u8> {
    Some(match ty {
        DataType::TinyInt => 0,
        DataType::SmallInt => 1,
        DataType::Int => 2,
        DataType::BigInt => 3,
        DataType::Float => 4,
        DataType::Double => 5,
        _ => return None,
    })
}

fn merge_type(left: &DataType, right: &DataType) -> Result<DataType> {
    if *left == DataType::Null {
        return Ok(right.clone());
    }
    if *right == DataType::Null {
        return Ok(left.clone());
    }
    if left == right {
        return Ok(left.clone());
    }
    if matches!(left, DataType::Decimal { .. }) || matches!(right, DataType::Decimal { .. }) {
        if matches!(left, DataType::Float | DataType::Double)
            || matches!(right, DataType::Float | DataType::Double)
        {
            return Ok(DataType::Double);
        }
        return crate::types::decimal_common(left, right);
    }
    let a = numeric_rank(left).context("UNION columns have incompatible types")?;
    let b = numeric_rank(right).context("UNION columns have incompatible types")?;
    // BIGINT mixed with FLOAT requires DOUBLE to avoid narrowing the integer
    // before conversion. Integer-only combinations never pass through f64.
    if (a == 3 && b == 4) || (a == 4 && b == 3) {
        return Ok(DataType::Double);
    }
    Ok(if a >= b { left } else { right }.clone())
}

pub(super) fn run(
    catalog: &Catalog,
    database: &str,
    user: &str,
    query: Statement,
    output: &mut Output<'_>,
    scope: &Scope,
) -> Result<()> {
    match query {
        Statement::With { bindings, query } => {
            let mut local = scope.child();
            let mut budget = Budget(128 * 1024 * 1024);
            for (name, query) in bindings {
                crate::control::checkpoint()?;
                // CTEs see previous bindings, never themselves or later ones.
                let relation = materialize(catalog, database, user, query, &local, &mut budget)?;
                local.ctes.insert(name, Arc::new(relation));
            }
            run_scoped(catalog, database, user, *query, output, &local)
        }
        Statement::Union {
            left,
            right,
            all,
            order_by,
            limit,
        } => {
            let mut branches = vec![(*right, all)];
            let mut head = *left;
            while let Statement::Union {
                left,
                right,
                all,
                order_by,
                limit,
            } = head
            {
                if !order_by.is_empty() || limit.is_some() {
                    head = Statement::Union {
                        left,
                        right,
                        all,
                        order_by,
                        limit,
                    };
                    break;
                }
                branches.push((*right, all));
                head = *left;
            }
            branches.push((head, true));
            branches.reverse();
            let mut budget = Budget(128 * 1024 * 1024);
            let mut relations = Vec::new();
            for (query, all) in branches {
                relations.push((
                    materialize(catalog, database, user, query, scope, &mut budget)?,
                    all,
                ));
            }
            let mut columns = relations[0].0.columns.clone();
            let mut untyped = (0..columns.len())
                .map(|i| {
                    relations[0]
                        .0
                        .untyped_nulls
                        .get(i)
                        .copied()
                        .unwrap_or(false)
                })
                .collect::<Vec<_>>();
            for (relation, _) in &relations[1..] {
                ensure!(
                    relation.columns.len() == columns.len(),
                    "UNION column count mismatch"
                );
                for (index, (column, other)) in
                    columns.iter_mut().zip(&relation.columns).enumerate()
                {
                    if relation.untyped_nulls.get(index).copied().unwrap_or(false) {
                        continue;
                    }
                    column.data_type = if untyped[index] {
                        other.data_type.clone()
                    } else {
                        merge_type(&column.data_type, &other.data_type)?
                    };
                    untyped[index] = false;
                }
            }
            let mut rows = Vec::new();
            for (relation, all) in relations {
                for row in relation.rows {
                    crate::control::checkpoint()?;
                    budget.release(Budget::row_bytes(&row, 0))?;
                    let row = row
                        .iter()
                        .zip(&columns)
                        .map(|(value, column)| expression::cast(value, &column.data_type))
                        .collect::<Vec<_>>();
                    budget.reserve(&row, 0)?;
                    rows.push(row);
                }
                if !all {
                    let mut seen = BTreeSet::new();
                    let mut distinct = Vec::new();
                    let mut key_bytes = 0;
                    for row in rows {
                        crate::control::checkpoint()?;
                        let key = Key(row.clone());
                        if seen.contains(&key) {
                            budget.release(Budget::row_bytes(&row, 0))?;
                        } else {
                            let bytes = Budget::row_bytes(&key.0, 0);
                            budget.reserve(&key.0, 0)?;
                            key_bytes += bytes;
                            seen.insert(key);
                            distinct.push(row);
                        }
                    }
                    drop(seen);
                    budget.release(key_bytes)?;
                    rows = distinct;
                }
            }
            finish(
                Relation {
                    columns,
                    rows,
                    untyped_nulls: untyped,
                },
                order_by,
                limit,
                output,
                &mut budget,
            )
        }
        _ => bail!("expected UNION or WITH"),
    }
}

fn finish(
    relation: Relation,
    order: Vec<hive_sql::OrderBy>,
    limit: Option<usize>,
    output: &mut Output<'_>,
    budget: &mut Budget,
) -> Result<()> {
    let names = relation
        .columns
        .iter()
        .map(|c| c.name.clone())
        .collect::<Vec<_>>();
    let types = relation
        .columns
        .iter()
        .map(|c| c.data_type.clone())
        .collect::<Vec<_>>();
    let columns = relation.columns.iter().collect::<Vec<_>>();
    let keys = order
        .iter()
        .map(|order| {
            if let Expression::Literal(Value::Integer(position)) = order.expression {
                let index = usize::try_from(position)
                    .ok()
                    .and_then(|p| p.checked_sub(1))
                    .filter(|p| *p < columns.len())
                    .context("UNION ORDER BY position outside projection")?;
                return Ok(BoundExpression::column(index, types[index].clone()));
            }
            BoundExpression::bind(&order.expression, &mut |expr| {
                let Expression::Column(name) = expr else {
                    bail!("UNION ORDER BY requires output expressions");
                };
                let index = resolve(&columns, name)?;
                Ok(BoundExpression::column(index, types[index].clone()))
            })
        })
        .collect::<Result<Vec<_>>>()?;
    output(&names, &types, None)?;
    let specs: Arc<[SortSpec]> = order.iter().map(SortSpec::from).collect::<Vec<_>>().into();
    if keys.is_empty() {
        for row in relation.rows.iter().take(limit.unwrap_or(usize::MAX)) {
            crate::control::checkpoint()?;
            output(&names, &types, Some(row))?;
        }
        return Ok(());
    }
    if let Some(limit) = limit {
        let mut top = TopK::new(limit, specs, false);
        for row in relation.rows {
            crate::control::checkpoint()?;
            budget.release(Budget::row_bytes(&row, 0))?;
            let sort = keys
                .iter()
                .map(|key| key.evaluate(&row))
                .collect::<Result<Vec<_>>>()?;
            top.push(row, sort, budget)?;
        }
        for row in top.heap.into_sorted_vec() {
            output(&names, &types, Some(&row.row))?;
        }
    } else {
        let mut sorted = Vec::new();
        for row in relation.rows {
            crate::control::checkpoint()?;
            let sort = keys
                .iter()
                .map(|key| key.evaluate(&row))
                .collect::<Result<Vec<_>>>()?;
            budget.reserve(&sort, 0)?;
            sorted.push((row, sort));
        }
        sorted.sort_by(|a, b| sort_order(&a.1, &b.1, &specs));
        for (row, _) in sorted {
            crate::control::checkpoint()?;
            output(&names, &types, Some(&row))?;
        }
    }
    Ok(())
}
