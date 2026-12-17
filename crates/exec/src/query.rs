use crate::{Output, aggregate::Aggregate, compare, filter::Filter, storage};
use anyhow::{Context, Result, bail, ensure};
use hive_metastore::{Catalog, Column, DataType, Table};
use hive_sql::{AggregateFunction as Function, Expression, Projection, Statement, Value};
#[path = "expression.rs"]
pub(crate) mod expression;
use expression::{BoundCondition, BoundExpression};
mod compound;
mod spill;
mod window;
use std::{
    cmp::Ordering,
    collections::{BTreeMap, BTreeSet, BinaryHeap},
    sync::Arc,
};

/// Keys from the same operator have a fixed schema and finite numeric values.
#[derive(PartialEq)]
struct Key(Vec<Value>);

impl Eq for Key {}
impl PartialOrd for Key {
    fn partial_cmp(&self, other: &Self) -> Option<Ordering> {
        Some(self.cmp(other))
    }
}
impl Ord for Key {
    fn cmp(&self, other: &Self) -> Ordering {
        self.0
            .iter()
            .zip(&other.0)
            .map(|(a, b)| compare(a, b))
            .find(|order| !order.is_eq())
            .unwrap_or_else(|| self.0.len().cmp(&other.0.len()))
    }
}

struct AggregatePlan {
    source: Expression,
    function: Function,
    argument: Option<BoundExpression>,
    distinct: bool,
    data_type: DataType,
}

struct AggregateState {
    value: Aggregate,
    distinct: Option<BTreeSet<Key>>,
}

struct Binder<'a> {
    columns: &'a [&'a Column],
    group: Vec<usize>,
    grouped: bool,
    aggregates: Vec<AggregatePlan>,
    windows: Vec<window::Plan>,
}

fn short_name(name: &str) -> &str {
    name.rsplit('.').next().unwrap_or(name)
}

pub(crate) fn resolve(columns: &[&Column], name: &str) -> Result<usize> {
    let mut matches = columns.iter().enumerate().filter(|(_, c)| {
        c.name.eq_ignore_ascii_case(name) || short_name(&c.name).eq_ignore_ascii_case(name)
    });
    let (index, _) = matches
        .next()
        .with_context(|| format!("unknown column {name}"))?;
    ensure!(matches.next().is_none(), "ambiguous column {name}");
    Ok(index)
}

impl Binder<'_> {
    fn bind(&mut self, expression: &Expression) -> Result<BoundExpression> {
        BoundExpression::bind(expression, &mut |expression| self.leaf(expression))
    }

    fn leaf(&mut self, expression: &Expression) -> Result<BoundExpression> {
        if let Expression::Window { .. } = expression {
            ensure!(
                !self.grouped,
                "ranking windows over GROUP BY or aggregates require a derived table"
            );
            let index = if let Some(index) = self
                .windows
                .iter()
                .position(|plan| plan.source == *expression)
            {
                index
            } else {
                ensure!(self.windows.len() < 32, "query exceeds 32 ranking windows");
                self.windows
                    .push(window::Plan::bind(expression, self.columns)?);
                self.windows.len() - 1
            };
            return Ok(BoundExpression::column(
                self.columns.len() + index,
                DataType::BigInt,
            ));
        }
        if let Expression::Column(name) = expression {
            let source = match resolve(self.columns, name) {
                Ok(source) => source,
                Err(original) => {
                    if let Some((base, field)) = name.rsplit_once('.') {
                        if let Ok(source) = self.leaf(&Expression::Column(base.to_owned())) {
                            if let DataType::Struct(fields) = &source.data_type {
                                if let Some((index, (_, ty))) = fields
                                    .iter()
                                    .enumerate()
                                    .find(|(_, (name, _))| name.eq_ignore_ascii_case(field))
                                {
                                    return Ok(BoundExpression::field(
                                        source.clone(),
                                        index,
                                        ty.clone(),
                                    ));
                                }
                            }
                        }
                    }
                    return Err(original);
                }
            };
            let index = if self.grouped {
                self.group
                    .iter()
                    .position(|index| *index == source)
                    .with_context(|| format!("{name} must appear in GROUP BY"))?
            } else {
                source
            };
            return Ok(BoundExpression::column(
                index,
                self.columns[source].data_type.clone(),
            ));
        }
        if let Some(index) = self
            .aggregates
            .iter()
            .position(|aggregate| aggregate.source == *expression)
        {
            return Ok(BoundExpression::column(
                self.group.len() + index,
                self.aggregates[index].data_type.clone(),
            ));
        }
        let (function, argument, distinct) = match expression {
            Expression::Aggregate { function, column } => (
                *function,
                column
                    .as_ref()
                    .map(|column| Expression::Column(column.clone())),
                false,
            ),
            Expression::AggregateExpression {
                function,
                expression,
                distinct,
            } => (*function, expression.as_deref().cloned(), *distinct),
            _ => bail!("invalid expression leaf"),
        };
        let argument = argument
            .as_ref()
            .map(|argument| {
                BoundExpression::bind(argument, &mut |expression| {
                    let Expression::Column(name) = expression else {
                        bail!("nested aggregate functions are unsupported");
                    };
                    let index = resolve(self.columns, name)?;
                    Ok(BoundExpression::column(
                        index,
                        self.columns[index].data_type.clone(),
                    ))
                })
            })
            .transpose()?;
        ensure!(
            argument.is_some() || function == Function::Count,
            "aggregate requires an argument"
        );
        let source_type = argument
            .as_ref()
            .map(|argument| {
                if argument.null_literal() && matches!(function, Function::Sum | Function::Avg) {
                    DataType::Double
                } else {
                    argument.data_type.clone()
                }
            })
            .unwrap_or(DataType::BigInt);
        if matches!(function, Function::Sum | Function::Avg) {
            ensure!(
                source_type.is_numeric(),
                "numeric aggregate requires numeric input"
            );
        }
        if matches!(function, Function::Min | Function::Max) {
            ensure!(
                expression::orderable(&source_type),
                "MIN/MAX do not support MAP or complex types containing MAP"
            );
        }
        let data_type = match function {
            Function::Count => DataType::BigInt,
            Function::Avg if matches!(source_type, DataType::Decimal { .. }) => {
                let DataType::Decimal { scale, .. } = source_type else {
                    unreachable!()
                };
                DataType::Decimal {
                    precision: 38,
                    scale: scale.saturating_add(4).min(38),
                }
            }
            Function::Sum if matches!(source_type, DataType::Decimal { .. }) => {
                let DataType::Decimal { scale, .. } = source_type else {
                    unreachable!()
                };
                DataType::Decimal {
                    precision: 38,
                    scale,
                }
            }
            Function::Avg => DataType::Double,
            Function::Sum if matches!(source_type, DataType::Float | DataType::Double) => {
                DataType::Double
            }
            Function::Sum => DataType::BigInt,
            _ => source_type,
        };
        let index = self.group.len() + self.aggregates.len();
        self.aggregates.push(AggregatePlan {
            source: expression.clone(),
            function,
            argument,
            distinct,
            data_type: data_type.clone(),
        });
        Ok(BoundExpression::column(index, data_type))
    }

    fn states(&self) -> Vec<AggregateState> {
        self.aggregates
            .iter()
            .map(|aggregate| AggregateState {
                value: Aggregate::new(aggregate.function),
                distinct: aggregate.distinct.then(BTreeSet::new),
            })
            .collect()
    }
}

fn contains_aggregate(expression: &Expression) -> bool {
    match expression {
        Expression::Aggregate { .. } | Expression::AggregateExpression { .. } => true,
        Expression::Unary { expression, .. } | Expression::Cast { expression, .. } => {
            contains_aggregate(expression)
        }
        Expression::Binary { left, right, .. } => {
            contains_aggregate(left) || contains_aggregate(right)
        }
        Expression::Subscript { expression, key } => {
            contains_aggregate(expression) || contains_aggregate(key)
        }
        Expression::ScalarFunction { arguments, .. } => arguments.iter().any(contains_aggregate),
        Expression::Window {
            partition_by,
            order_by,
            ..
        } => {
            partition_by.iter().any(contains_aggregate)
                || order_by
                    .iter()
                    .any(|order| contains_aggregate(&order.expression))
        }
        Expression::Condition(condition) => condition_contains_aggregate(condition),
        _ => false,
    }
}

fn condition_contains_aggregate(condition: &hive_sql::Condition) -> bool {
    use hive_sql::Condition;
    match condition {
        Condition::Compare { left, right, .. } => {
            contains_aggregate(left) || contains_aggregate(right)
        }
        Condition::IsNull { expression, .. } | Condition::Truth(expression) => {
            contains_aggregate(expression)
        }
        Condition::And(left, right) | Condition::Or(left, right) => {
            condition_contains_aggregate(left) || condition_contains_aggregate(right)
        }
        Condition::Not(condition) => condition_contains_aggregate(condition),
    }
}

fn expand(columns: &[&Column], projections: Vec<Projection>) -> Result<Vec<Projection>> {
    let mut expanded = Vec::new();
    for projection in projections {
        match &projection.expression {
            wildcard @ (Expression::Wildcard | Expression::QualifiedWildcard(_)) => {
                ensure!(projection.alias.is_none(), "cannot alias *");
                let start = expanded.len();
                for column in columns {
                    if let Expression::QualifiedWildcard(qualifier) = wildcard {
                        if !column
                            .name
                            .split_once('.')
                            .is_some_and(|(table, _)| table.eq_ignore_ascii_case(qualifier))
                        {
                            continue;
                        }
                    }
                    expanded.push(Projection {
                        expression: Expression::Column(column.name.clone()),
                        alias: None,
                    });
                }
                ensure!(expanded.len() > start, "unknown qualifier for *");
            }
            _ => expanded.push(projection),
        }
    }
    Ok(expanded)
}

fn bind_with_aliases(
    expression: &Expression,
    names: &[String],
    projections: &[BoundExpression],
    binder: &mut Binder<'_>,
) -> Result<BoundExpression> {
    BoundExpression::bind(expression, &mut |expression| {
        if let Expression::Column(column) = expression {
            let matches = names
                .iter()
                .enumerate()
                .filter(|(_, name)| name.eq_ignore_ascii_case(column))
                .map(|(index, _)| index)
                .collect::<Vec<_>>();
            match matches.as_slice() {
                [index] => return Ok(projections[*index].clone()),
                [] => {}
                _ => bail!("ambiguous output alias {column}"),
            }
        }
        binder.leaf(expression)
    })
}

pub(crate) fn constants(projections: Vec<Projection>, output: &mut Output<'_>) -> Result<()> {
    let mut names = Vec::new();
    let mut types = Vec::new();
    let mut row = Vec::new();
    for (index, projection) in projections.into_iter().enumerate() {
        let expression = BoundExpression::bind(&projection.expression, &mut |_| {
            bail!("constant query cannot refer to columns or aggregates")
        })?;
        names.push(projection.alias.unwrap_or_else(|| format!("_c{index}")));
        types.push(expression.data_type.clone());
        row.push(expression.evaluate(&[])?);
    }
    output(&names, &types, None)?;
    output(&names, &types, Some(&row))
}

// Bound retained payload for the in-memory operators. Simple scans stream through
// the visitor and do not retain a copy of any previous input row.
struct Budget(usize);

impl Budget {
    fn update_aggregate(&mut self, state: &mut Aggregate, value: Option<&Value>) -> Result<()> {
        let previous = state.heap_bytes();
        state.push(value)?;
        self.0 = (self.0 + previous)
            .checked_sub(state.heap_bytes())
            .context("in-memory query state exceeds 128 MiB")?;
        Ok(())
    }

    fn reserve(&mut self, row: &[Value], extra: usize) -> Result<()> {
        self.0 = self
            .0
            .checked_sub(Self::row_bytes(row, extra))
            .context("in-memory query state exceeds 128 MiB")?;
        Ok(())
    }

    fn release(&mut self, bytes: usize) -> Result<()> {
        self.0 = self.0.checked_add(bytes).context("query budget overflow")?;
        Ok(())
    }

    fn row_bytes(row: &[Value], extra: usize) -> usize {
        let strings: usize = row.iter().map(Value::heap_bytes).sum();
        64 + std::mem::size_of_val(row) + strings + extra
    }
}

#[derive(Clone, Copy)]
struct SortSpec {
    descending: bool,
    nulls_first: bool,
}

impl From<&hive_sql::OrderBy> for SortSpec {
    fn from(order: &hive_sql::OrderBy) -> Self {
        Self {
            descending: order.descending,
            nulls_first: order.nulls_first.unwrap_or(!order.descending),
        }
    }
}

fn sort_order(left: &[Value], right: &[Value], descending: &[SortSpec]) -> Ordering {
    left.iter()
        .zip(right)
        .zip(descending)
        .map(|((left, right), spec)| {
            match (left, right) {
                (Value::Null, Value::Null) => return Ordering::Equal,
                (Value::Null, _) => {
                    return if spec.nulls_first {
                        Ordering::Less
                    } else {
                        Ordering::Greater
                    };
                }
                (_, Value::Null) => {
                    return if spec.nulls_first {
                        Ordering::Greater
                    } else {
                        Ordering::Less
                    };
                }
                _ => {}
            }
            let order = compare(left, right);
            if spec.descending {
                order.reverse()
            } else {
                order
            }
        })
        .find(|order| !order.is_eq())
        .unwrap_or(Ordering::Equal)
}

struct RankedRow {
    row: Vec<Value>,
    keys: Vec<Value>,
    sequence: u64,
    descending: Arc<[SortSpec]>,
    bytes: usize,
}

impl PartialEq for RankedRow {
    fn eq(&self, other: &Self) -> bool {
        self.cmp(other).is_eq()
    }
}
impl Eq for RankedRow {}
impl PartialOrd for RankedRow {
    fn partial_cmp(&self, other: &Self) -> Option<Ordering> {
        Some(self.cmp(other))
    }
}
impl Ord for RankedRow {
    fn cmp(&self, other: &Self) -> Ordering {
        sort_order(&self.keys, &other.keys, &self.descending)
            .then_with(|| self.sequence.cmp(&other.sequence))
    }
}

/// The maximum heap keeps the worst retained row at its root. Later rows lose
/// ties so draining in ascending order preserves the input order of equal keys.
struct TopK {
    heap: BinaryHeap<RankedRow>,
    // DISTINCT binding requires every order key to be projected. Equal rows
    // therefore have equal keys; once evicted they cannot beat a later boundary,
    // so only the retained candidates need a distinct entry.
    distinct: Option<BTreeSet<Key>>,
    descending: Arc<[SortSpec]>,
    capacity: usize,
    sequence: u64,
}

impl TopK {
    fn new(capacity: usize, descending: Arc<[SortSpec]>, distinct: bool) -> Self {
        Self {
            heap: BinaryHeap::new(),
            distinct: distinct.then(BTreeSet::new),
            descending,
            capacity,
            sequence: 0,
        }
    }

    fn push(&mut self, row: Vec<Value>, keys: Vec<Value>, budget: &mut Budget) -> Result<()> {
        let sequence = self.sequence;
        self.sequence = sequence
            .checked_add(1)
            .context("sort input row count overflow")?;
        if self.capacity == 0 {
            return Ok(());
        }
        let distinct_key = self.distinct.as_ref().map(|_| Key(row.clone()));
        if self
            .distinct
            .as_ref()
            .zip(distinct_key.as_ref())
            .is_some_and(|(seen, key)| seen.contains(key))
        {
            return Ok(());
        }
        let bytes = Budget::row_bytes(&row, 0)
            + Budget::row_bytes(&keys, 0)
            + distinct_key
                .as_ref()
                .map_or(0, |key| Budget::row_bytes(&key.0, 0));
        let candidate = RankedRow {
            row,
            keys,
            sequence,
            descending: self.descending.clone(),
            bytes,
        };
        let removed = if self.heap.len() == self.capacity {
            let worst = self.heap.peek().context("missing top-k boundary")?;
            if candidate >= *worst {
                return Ok(());
            }
            worst.bytes
        } else {
            0
        };
        // Account for replacement before mutating either the heap or its live
        // distinct set. An oversized candidate leaves both structures intact.
        let remaining = budget
            .0
            .checked_add(removed)
            .and_then(|available| available.checked_sub(bytes))
            .context("in-memory query state exceeds 128 MiB")?;
        if self.heap.len() == self.capacity {
            let worst = self.heap.pop().context("missing top-k boundary")?;
            if let Some(seen) = &mut self.distinct {
                seen.remove(&Key(worst.row));
            }
        }
        if let Some((seen, key)) = self.distinct.as_mut().zip(distinct_key) {
            seen.insert(key);
        }
        budget.0 = remaining;
        self.heap.push(candidate);
        Ok(())
    }
}

fn qualify(table: &Table, qualifier: &str) -> Result<Vec<Column>> {
    ensure!(!qualifier.contains('.'), "invalid table alias");
    Ok(table
        .columns
        .iter()
        .chain(&table.partition_keys)
        .map(|column| Column {
            name: format!("{qualifier}.{}", column.name),
            data_type: column.data_type.clone(),
        })
        .collect())
}

enum Source<'a> {
    Table(&'a Table),
    Derived(Vec<Vec<Value>>),
    Shared(Arc<compound::Relation>),
}

impl Source<'_> {
    fn estimated_bytes(&self) -> Option<u64> {
        match self {
            Self::Table(table) if !table.external => {
                if table.partition_keys.is_empty() {
                    return std::fs::metadata(table.data_path()).ok().map(|m| m.len());
                }
                table.partitions.iter().try_fold(0u64, |total, p| {
                    total.checked_add(
                        std::fs::metadata(p.location.join(table.format.filename()))
                            .ok()?
                            .len(),
                    )
                })
            }
            Self::Table(_) => None,
            Self::Derived(rows) => Some(
                rows.iter()
                    .map(|row| Budget::row_bytes(row, 0) as u64)
                    .sum(),
            ),
            Self::Shared(data) => Some(
                data.rows
                    .iter()
                    .map(|row| Budget::row_bytes(row, 0) as u64)
                    .sum(),
            ),
        }
    }
    fn scan(
        &self,
        user: &str,
        filter: &Filter,
        mut visit: impl FnMut(Vec<Value>) -> Result<bool>,
    ) -> Result<()> {
        match self {
            Self::Table(table) => storage::scan(table, user, filter, visit),
            Self::Derived(rows) => {
                for row in rows {
                    if filter.matches(row) && !visit(row.clone())? {
                        break;
                    }
                }
                Ok(())
            }
            Self::Shared(relation) => {
                for row in &relation.rows {
                    if filter.matches(row) && !visit(row.clone())? {
                        break;
                    }
                }
                Ok(())
            }
        }
    }
}

struct JoinPlan<'a> {
    right: Source<'a>,
    width: usize,
    left_key: usize,
    right_key: usize,
    outer: bool,
}

impl JoinPlan<'_> {
    fn scan(
        &self,
        left: &Source<'_>,
        user: &str,
        filter: &Filter,
        mut visit: impl FnMut(Vec<Value>) -> Result<bool>,
    ) -> Result<()> {
        let all_rows = Filter::bind(None, &[])?;
        let mut index: BTreeMap<Key, Vec<Vec<Value>>> = BTreeMap::new();
        let mut budget = Budget(128 * 1024 * 1024);
        let left_width = filter.left_width(self.width);
        let reversed = !self.outer
            && matches!((left.estimated_bytes(),self.right.estimated_bytes()),(Some(a),Some(b)) if a<b);
        let (build, probe, build_key, probe_key, build_offset, probe_offset) = if reversed {
            (
                left,
                &self.right,
                self.left_key,
                self.right_key,
                0,
                left_width,
            )
        } else {
            (
                &self.right,
                left,
                self.right_key,
                self.left_key,
                left_width,
                0,
            )
        };
        build.scan(user, &all_rows, |row| {
            crate::control::checkpoint()?;
            if row[build_key] != Value::Null
                && (self.outer || filter.may_match_side(&row, build_offset))
            {
                let key = Key(vec![row[build_key].clone()]);
                budget.reserve(&row, 0)?;
                budget.reserve(&key.0, 0)?;
                index.entry(key).or_default().push(row);
            }
            Ok(true)
        })?;
        let width = self.width;
        probe.scan(user, &all_rows, |mut row| {
            crate::control::checkpoint()?;
            if !filter.may_match_side(&row, probe_offset) {
                return Ok(true);
            }
            let key = Key(vec![row[probe_key].clone()]);
            if let Some(matches) = index.get(&key) {
                for right in matches {
                    crate::control::checkpoint()?;
                    let (first, second) = if reversed {
                        (right, &row)
                    } else {
                        (&row, right)
                    };
                    let mut joined = first.clone();
                    joined.extend_from_slice(second);
                    if filter.matches(&joined) && !visit(joined)? {
                        return Ok(false);
                    }
                }
            } else if self.outer {
                row.resize(row.len() + width, Value::Null);
                if filter.matches(&row) {
                    return visit(row);
                }
            }
            Ok(true)
        })
    }
}

pub fn run(
    catalog: &Catalog,
    database: &str,
    user: &str,
    statement: Statement,
    output: &mut Output<'_>,
) -> Result<()> {
    run_scoped(
        catalog,
        database,
        user,
        statement,
        output,
        &compound::Scope::default(),
    )
}

fn run_scoped(
    catalog: &Catalog,
    database: &str,
    user: &str,
    statement: Statement,
    output: &mut Output<'_>,
    scope: &compound::Scope,
) -> Result<()> {
    ensure!(
        scope.depth <= 128,
        "query execution nesting exceeds 128 levels"
    );
    let statement = match statement {
        Statement::Constants(values) => {
            return constants(
                values
                    .into_iter()
                    .map(|(value, alias)| Projection {
                        expression: Expression::Literal(value),
                        alias,
                    })
                    .collect(),
                output,
            );
        }
        Statement::Expressions(projections)
            if projections.iter().any(|p| window::contains(&p.expression)) =>
        {
            Statement::Select {
                distinct: false,
                name: hive_sql::Name {
                    database: None,
                    name: "__single".into(),
                },
                derived: Some(Box::new(Statement::Constants(Vec::new()))),
                alias: Some("__single".into()),
                join: None,
                projections,
                predicate: None,
                where_expression: None,
                group_by: Vec::new(),
                having: None,
                order_by: Vec::new(),
                limit: None,
            }
        }
        Statement::Expressions(projections) => return constants(projections, output),
        query @ (Statement::Union { .. } | Statement::With { .. }) => {
            return compound::run(catalog, database, user, query, output, scope);
        }
        statement => statement,
    };
    let Statement::Select {
        name,
        alias,
        derived,
        join,
        projections,
        distinct,
        predicate,
        where_expression,
        group_by,
        having,
        order_by,
        limit,
        ..
    } = statement
    else {
        bail!("expected SELECT")
    };
    let qualifier = alias.as_deref().unwrap_or(&name.name);
    let (source, mut schema) = if let Some(inner) = derived {
        let mut schema = Vec::new();
        let mut rows = Vec::new();
        let mut budget = Budget(128 * 1024 * 1024);
        let mut collect =
            |names: &[String], types: &[DataType], row: Option<&[Value]>| -> Result<()> {
                if let Some(row) = row {
                    budget.reserve(row, 0)?;
                    rows.push(row.to_vec());
                } else {
                    let mut unique = BTreeSet::new();
                    for (name, ty) in names.iter().zip(types) {
                        ensure!(
                            unique.insert(name.to_ascii_lowercase()),
                            "duplicate column in derived table: {name}"
                        );
                        schema.push(Column {
                            name: format!("{qualifier}.{name}"),
                            data_type: ty.clone(),
                        });
                    }
                }
                Ok(())
            };
        run_scoped(
            catalog,
            database,
            user,
            *inner,
            &mut collect,
            &scope.child(),
        )?;
        (Source::Derived(rows), schema)
    } else if name.database.is_none() && scope.ctes.contains_key(&name.name) {
        let relation = scope.ctes[&name.name].clone();
        let columns = relation.qualified(qualifier)?;
        (Source::Shared(relation), columns)
    } else {
        let table = crate::lookup(
            catalog,
            name.database.as_deref().unwrap_or(database),
            &name.name,
        )?;
        (Source::Table(table), qualify(table, qualifier)?)
    };
    let left_width = schema.len();
    let join = if let Some(join) = join {
        let right_name = join.alias.as_deref().unwrap_or(&join.name.name);
        ensure!(
            !right_name.eq_ignore_ascii_case(qualifier),
            "duplicate table alias {qualifier}"
        );
        let (right, right_columns) =
            if join.name.database.is_none() && scope.ctes.contains_key(&join.name.name) {
                let relation = scope.ctes[&join.name.name].clone();
                let columns = relation.qualified(right_name)?;
                (Source::Shared(relation), columns)
            } else {
                let table = crate::lookup(
                    catalog,
                    join.name.database.as_deref().unwrap_or(database),
                    &join.name.name,
                )?;
                (Source::Table(table), qualify(table, right_name)?)
            };
        let width = right_columns.len();
        schema.extend(right_columns);
        let columns = schema.iter().collect::<Vec<_>>();
        let first = resolve(&columns, &join.first)?;
        let second = resolve(&columns, &join.second)?;
        let (a, b) = (first.min(second), first.max(second));
        ensure!(
            a < left_width && b >= left_width,
            "JOIN condition must refer to both tables"
        );
        let integral = |data_type: &DataType| {
            matches!(
                data_type,
                DataType::TinyInt | DataType::SmallInt | DataType::Int | DataType::BigInt
            )
        };
        ensure!(
            columns[a].data_type == columns[b].data_type
                || (integral(&columns[a].data_type) && integral(&columns[b].data_type)),
            "JOIN keys must have the same type or compatible integer types"
        );
        Some(JoinPlan {
            right,
            width,
            left_key: a,
            right_key: b - left_width,
            outer: join.left,
        })
    } else {
        None
    };
    let columns = schema.iter().collect::<Vec<_>>();
    let filter = Filter::bind(predicate.as_ref(), &columns)?;
    let where_expression = where_expression
        .as_ref()
        .map(|condition| {
            BoundCondition::bind(condition, &mut |expression| {
                let Expression::Column(name) = expression else {
                    bail!("WHERE cannot contain aggregates");
                };
                BoundExpression::bind_column(name, &columns)
            })
        })
        .transpose()?;
    let scan = |visit: &mut dyn FnMut(Vec<Value>) -> Result<bool>| {
        let mut filtered = |row: Vec<Value>| {
            if let Some(condition) = &where_expression {
                if !condition.matches(&row)? {
                    return Ok(true);
                }
            }
            visit(row)
        };
        match &join {
            Some(join) => join.scan(&source, user, &filter, &mut filtered),
            None => source.scan(user, &filter, &mut filtered),
        }
    };
    let projections = expand(&columns, projections)?;
    let grouped = !group_by.is_empty()
        || having.is_some()
        || projections
            .iter()
            .any(|projection| contains_aggregate(&projection.expression))
        || order_by
            .iter()
            .any(|item| contains_aggregate(&item.expression));
    let group = group_by
        .iter()
        .map(|column| resolve(&columns, column))
        .collect::<Result<Vec<_>>>()?;
    let mut binder = Binder {
        columns: &columns,
        group,
        grouped,
        aggregates: Vec::new(),
        windows: Vec::new(),
    };
    let names = projections
        .iter()
        .enumerate()
        .map(|(index, projection)| {
            projection
                .alias
                .clone()
                .unwrap_or_else(|| match &projection.expression {
                    Expression::Column(column) => short_name(column).to_owned(),
                    _ => format!("_c{index}"),
                })
        })
        .collect::<Vec<_>>();
    let projections = projections
        .iter()
        .map(|projection| binder.bind(&projection.expression))
        .collect::<Result<Vec<_>>>()?;
    let types = projections
        .iter()
        .map(|projection| projection.data_type.clone())
        .collect::<Vec<_>>();
    let having = having
        .as_ref()
        .map(|condition| {
            BoundCondition::bind(condition, &mut |expression| {
                bind_with_aliases(expression, &names, &projections, &mut binder)
            })
        })
        .transpose()?;
    let mut order = Vec::new();
    for item in order_by {
        let expression = bind_with_aliases(&item.expression, &names, &projections, &mut binder)?;
        ensure!(
            !distinct || projections.contains(&expression),
            "SELECT DISTINCT requires ORDER BY expressions in the projection"
        );
        order.push((expression, SortSpec::from(&item)));
    }
    output(&names, &types, None)?;
    let top_limit = limit.filter(|_| !order.is_empty());
    let limit = limit.unwrap_or(usize::MAX);
    if limit == 0 {
        return Ok(());
    }
    let mut seen = BTreeSet::new();
    let descending: Arc<[SortSpec]> = order
        .iter()
        .map(|(_, descending)| *descending)
        .collect::<Vec<_>>()
        .into();
    let mut top = top_limit.map(|limit| TopK::new(limit, descending.clone(), distinct));
    let mut sorted = spill::Sorter::new(descending);
    let mut emitted = 0usize;
    let mut budget = Budget(128 * 1024 * 1024);
    let mut emit = |source: Vec<Value>, budget: &mut Budget| -> Result<bool> {
        if let Some(having) = &having {
            if !having.matches(&source)? {
                return Ok(true);
            }
        }
        let row = projections
            .iter()
            .map(|projection| projection.evaluate(&source))
            .collect::<Result<Vec<_>>>()?;
        if distinct && top.is_none() {
            let key = Key(row.clone());
            if seen.contains(&key) {
                return Ok(true);
            }
            budget.reserve(&row, 0)?;
            seen.insert(key);
        }
        if order.is_empty() {
            output(&names, &types, Some(&row))?;
            emitted += 1;
            Ok(emitted < limit)
        } else {
            let keys = order
                .iter()
                .map(|(expression, _)| expression.evaluate(&source))
                .collect::<Result<Vec<_>>>()?;
            if let Some(top) = &mut top {
                top.push(row, keys, budget)?;
            } else {
                sorted.push(row, keys, budget)?;
            }
            Ok(true)
        }
    };

    if binder.grouped {
        let mut groups = BTreeMap::new();
        if binder.group.is_empty() {
            let state = binder.states();
            budget.reserve(&[], std::mem::size_of_val(state.as_slice()))?;
            groups.insert(Key(Vec::new()), state);
        }
        scan(&mut |row| {
            let key = Key(binder
                .group
                .iter()
                .map(|index| row[*index].clone())
                .collect());
            let aggregates = match groups.entry(key) {
                std::collections::btree_map::Entry::Vacant(entry) => {
                    let state = binder.states();
                    budget.reserve(&entry.key().0, std::mem::size_of_val(state.as_slice()))?;
                    entry.insert(state)
                }
                std::collections::btree_map::Entry::Occupied(entry) => entry.into_mut(),
            };
            for (plan, state) in binder.aggregates.iter().zip(aggregates) {
                let value = plan
                    .argument
                    .as_ref()
                    .map(|argument| argument.evaluate(&row))
                    .transpose()?;
                if let Some(distinct) = &mut state.distinct {
                    let value = value
                        .as_ref()
                        .context("DISTINCT aggregate requires an argument")?;
                    if *value == Value::Null {
                        continue;
                    }
                    let key = Key(vec![value.clone()]);
                    if distinct.contains(&key) {
                        continue;
                    }
                    budget.reserve(&key.0, 0)?;
                    distinct.insert(key);
                }
                budget.update_aggregate(&mut state.value, value.as_ref())?;
            }
            Ok(true)
        })?;
        for (key, aggregates) in groups {
            crate::control::checkpoint()?;
            let mut source = key.0;
            for state in aggregates {
                source.push(state.value.finish()?);
            }
            if !emit(source, &mut budget)? {
                break;
            }
        }
    } else if !binder.windows.is_empty() {
        let mut rows = Vec::new();
        scan(&mut |row| {
            budget.reserve(&row, 0)?;
            rows.push(row);
            Ok(true)
        })?;
        window::evaluate(&binder.windows, &mut rows, &mut budget)?;
        for row in rows {
            budget.release(Budget::row_bytes(&row, binder.windows.len() * 64))?;
            if !emit(row, &mut budget)? {
                break;
            }
        }
    } else {
        scan(&mut |row| emit(row, &mut budget))?;
    }

    if let Some(top) = top {
        for candidate in top.heap.into_sorted_vec() {
            crate::control::checkpoint()?;
            output(&names, &types, Some(&candidate.row))?;
            budget.release(candidate.bytes)?;
        }
        return Ok(());
    }
    crate::control::checkpoint()?;
    sorted.finish(|row| output(&names, &types, Some(row)))
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::Session;

    #[test]
    fn top_k_bounds_a_million_rows_and_distinct_candidates() -> Result<()> {
        for distinct in [false, true] {
            let mut top = TopK::new(
                20,
                Arc::from([SortSpec {
                    descending: false,
                    nulls_first: true,
                }]),
                distinct,
            );
            let mut budget = Budget(8192);
            for value in (1..=1_000_000).rev() {
                let row = vec![Value::Integer(value)];
                top.push(row.clone(), row.clone(), &mut budget)?;
                if distinct {
                    top.push(row.clone(), row, &mut budget)?;
                }
                assert!(top.heap.len() <= 20);
            }
            assert_eq!(
                budget.0,
                8192 - top.heap.iter().map(|row| row.bytes).sum::<usize>()
            );
            let actual: Vec<_> = top
                .heap
                .into_sorted_vec()
                .into_iter()
                .map(|r| r.row)
                .collect();
            let expected: Vec<_> = (1..=20).map(|n| vec![Value::Integer(n)]).collect();
            assert_eq!(actual, expected);
        }
        Ok(())
    }

    #[test]
    fn top_k_replacements_release_budget_and_fail_atomically() -> Result<()> {
        let mut top = TopK::new(
            1,
            Arc::from([SortSpec {
                descending: false,
                nulls_first: true,
            }]),
            true,
        );
        let mut budget = Budget(1024);
        top.push(
            vec![Value::String("x".repeat(100))],
            vec![Value::Integer(3)],
            &mut budget,
        )?;
        let before = budget.0;
        top.push(
            vec![Value::String("y".into())],
            vec![Value::Integer(2)],
            &mut budget,
        )?;
        assert_eq!(budget.0, before + 198);
        let remaining = budget.0;
        top.push(
            vec![Value::String("z".repeat(2000))],
            vec![Value::Integer(4)],
            &mut budget,
        )?;
        assert_eq!(budget.0, remaining);
        assert!(
            top.push(
                vec![Value::String("z".repeat(2000))],
                vec![Value::Integer(1)],
                &mut budget
            )
            .is_err()
        );
        assert_eq!(budget.0, remaining);
        assert_eq!(
            top.heap.peek().unwrap().row,
            vec![Value::String("y".into())]
        );
        assert_eq!(top.distinct.as_ref().unwrap().len(), 1);
        assert!(
            top.distinct
                .as_ref()
                .unwrap()
                .contains(&Key(vec![Value::String("y".into())]))
        );
        Ok(())
    }

    #[test]
    fn top_k_sql_matches_stable_sort_with_nulls_multiple_keys_and_distinct() -> Result<()> {
        let root = tempfile::tempdir()?;
        let mut session = Session::new(
            root.path().join("warehouse"),
            root.path().join("catalog.json"),
            "test".into(),
        );
        rows(
            &mut session,
            "CREATE TABLE topk (a INT, b INT, label STRING); INSERT INTO topk VALUES (2, 1, 'first'), (NULL, 2, 'null'), (1, NULL, 'empty'), (2, 1, 'second'), (1, 3, 'third'), (1, 3, 'third'), (2, 2, 'last')",
        )?;
        for distinct in ["", "DISTINCT "] {
            for order in ["a, b DESC", "a DESC, b", "b DESC, a DESC"] {
                let sql = format!("SELECT {distinct}a, b, label FROM topk ORDER BY {order}");
                let full = rows(&mut session, &sql)?;
                for limit in [0, 1, 3, 20] {
                    assert_eq!(
                        rows(&mut session, &format!("{sql} LIMIT {limit}"))?,
                        full.iter().take(limit).cloned().collect::<Vec<_>>(),
                        "{sql} LIMIT {limit}"
                    );
                }
            }
        }
        Ok(())
    }

    #[test]
    fn retained_string_extrema_charge_only_the_current_value() -> Result<()> {
        let mut budget = Budget(5);
        let mut state = Aggregate::new(Function::Max);
        budget.update_aggregate(&mut state, Some(&Value::String("alpha".into())))?;
        assert_eq!(budget.0, 0);
        budget.update_aggregate(&mut state, Some(&Value::String("a".into())))?;
        assert_eq!(budget.0, 0);
        budget.update_aggregate(&mut state, Some(&Value::String("b".into())))?;
        assert_eq!(budget.0, 4);
        assert!(
            budget
                .update_aggregate(&mut state, Some(&Value::String("cdefgh".into())))
                .is_err()
        );
        Ok(())
    }

    fn rows(session: &mut Session, sql: &str) -> Result<Vec<Vec<Value>>> {
        let mut result = Vec::new();
        session.execute(sql, &mut |_, row| {
            if let Some(row) = row {
                result.push(row.to_vec());
            }
            Ok(())
        })?;
        Ok(result)
    }

    #[test]
    fn distinct_orders_by_projected_source_through_aliases_and_grouping() -> Result<()> {
        let root = tempfile::tempdir()?;
        let mut session = Session::new(
            root.path().join("warehouse"),
            root.path().join("catalog.json"),
            "test".into(),
        );
        rows(
            &mut session,
            "CREATE TABLE t (id INT, other INT); INSERT INTO t VALUES (2, 8), (1, 9), (2, 8)",
        )?;
        for sql in [
            "SELECT DISTINCT t.id FROM t ORDER BY t.id",
            "SELECT DISTINCT x.id AS projected FROM t x ORDER BY x.id",
            "SELECT DISTINCT x.id AS projected FROM t x GROUP BY x.id ORDER BY x.id",
        ] {
            assert_eq!(
                rows(&mut session, sql)?,
                vec![vec![Value::Integer(1)], vec![Value::Integer(2)]],
                "{sql}"
            );
        }
        assert_eq!(
            rows(
                &mut session,
                "SELECT DISTINCT x.id AS projected FROM t x ORDER BY projected DESC"
            )?,
            vec![vec![Value::Integer(2)], vec![Value::Integer(1)]]
        );
        assert!(
            rows(
                &mut session,
                "SELECT DISTINCT x.id FROM t x ORDER BY x.other"
            )
            .is_err()
        );
        assert_eq!(
            rows(
                &mut session,
                "SELECT x.id FROM t x ORDER BY x.other, x.other, x.id DESC"
            )?,
            vec![
                vec![Value::Integer(2)],
                vec![Value::Integer(2)],
                vec![Value::Integer(1)]
            ]
        );
        Ok(())
    }

    #[test]
    fn distinct_join_order_resolves_qualified_duplicate_output_names() -> Result<()> {
        let root = tempfile::tempdir()?;
        let mut session = Session::new(
            root.path().join("warehouse"),
            root.path().join("catalog.json"),
            "test".into(),
        );
        rows(
            &mut session,
            "CREATE TABLE t (id INT); INSERT INTO t VALUES (2), (1), (2)",
        )?;
        let expected = vec![
            vec![Value::Integer(1), Value::Integer(1)],
            vec![Value::Integer(2), Value::Integer(2)],
        ];
        assert_eq!(
            rows(
                &mut session,
                "SELECT DISTINCT a.id, b.id FROM t a JOIN t b ON a.id=b.id ORDER BY b.id"
            )?,
            expected
        );
        assert!(
            rows(
                &mut session,
                "SELECT DISTINCT a.id, b.id FROM t a JOIN t b ON a.id=b.id ORDER BY id"
            )
            .is_err()
        );
        assert_eq!(
            rows(
                &mut session,
                "SELECT DISTINCT x.id, x.id FROM t x ORDER BY x.id"
            )?,
            expected
        );
        Ok(())
    }
}
