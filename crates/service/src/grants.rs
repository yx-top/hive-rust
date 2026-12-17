//! Optional database, table and column allowlists on top of certificate roles.
//! Never silently fall back to unrestricted access for an unknown SQL or RPC form.
use crate::hs2;
use anyhow::{Context, Result, ensure};
use hive_sql::{Condition as C, Expression as E, Name, Predicate as P, Statement as S};
use hive_thrift::{Fields, Value};
use serde::{Deserialize, Deserializer, de};

#[derive(Debug, Clone, Deserialize)]
#[serde(deny_unknown_fields)]
struct Grant {
    database: String,
    table: String,
    columns: Vec<String>,
    #[serde(default)]
    write: bool,
}
#[derive(Debug, Clone)]
pub struct Grants(Vec<Grant>);

pub fn parse<'de, D: Deserializer<'de>>(input: D) -> Result<Option<Grants>, D::Error> {
    let entries = Vec::<Grant>::deserialize(input)?;
    let ident =
        |s: &str| !s.is_empty() && s.bytes().all(|b| b.is_ascii_alphanumeric() || b == b'_');
    for g in &entries {
        if !ident(&g.database)
            || !(ident(&g.table) || g.table == "*")
            || g.columns.is_empty()
            || (!g.all() && (g.write || g.columns.iter().any(|c| !ident(c))))
        {
            return Err(de::Error::custom(
                "invalid grant: writes require all columns",
            ));
        }
    }
    Ok(Some(Grants(entries)))
}

impl Grant {
    fn all(&self) -> bool {
        self.columns.len() == 1 && self.columns[0] == "*"
    }
    fn column(&self, s: &str) -> bool {
        let name = s.rsplit('.').next().unwrap_or_default();
        self.all() || self.columns.iter().any(|v| v.eq_ignore_ascii_case(name))
    }
    fn predicate(&self, p: &P) -> bool {
        match p {
            P::Compare { column, .. } | P::IsNull { column, .. } => self.column(column),
            P::And(a, b) | P::Or(a, b) => self.predicate(a) && self.predicate(b),
        }
    }
    fn condition(&self, c: &C) -> bool {
        match c {
            C::Compare { left, right, .. } => self.expr(left) && self.expr(right),
            C::IsNull { expression, .. } | C::Truth(expression) => self.expr(expression),
            C::And(a, b) | C::Or(a, b) => self.condition(a) && self.condition(b),
            C::Not(a) => self.condition(a),
        }
    }
    fn expr(&self, e: &E) -> bool {
        match e {
            E::Window {
                partition_by,
                order_by,
                ..
            } => {
                partition_by.iter().all(|v| self.expr(v))
                    && order_by.iter().all(|o| self.expr(&o.expression))
            }
            E::Wildcard | E::QualifiedWildcard(_) => self.all(),
            E::Column(name) => self.column(name),
            E::Literal(_) => true,
            E::Aggregate { column, .. } => column.as_ref().is_none_or(|v| self.column(v)),
            E::AggregateExpression { expression, .. } => {
                expression.as_ref().is_none_or(|v| self.expr(v))
            }
            E::Condition(c) => self.condition(c),
            E::Unary { expression, .. } | E::Cast { expression, .. } => self.expr(expression),
            E::ScalarFunction { arguments, .. } => arguments.iter().all(|v| self.expr(v)),
            E::Subscript {
                expression: left,
                key: right,
            }
            | E::Binary { left, right, .. } => self.expr(left) && self.expr(right),
        }
    }
}

impl Grants {
    fn database(&self, db: &str) -> bool {
        self.0.iter().any(|g| g.database.eq_ignore_ascii_case(db))
    }
    fn check(&self, s: &S, current: &str) -> bool {
        let access = |n: &Name| {
            self.0
                .iter()
                .find(|g| {
                    g.database
                        .eq_ignore_ascii_case(n.database.as_deref().unwrap_or(current))
                        && g.table.eq_ignore_ascii_case(&n.name)
                })
                .or_else(|| {
                    self.0.iter().find(|g| {
                        g.database
                            .eq_ignore_ascii_case(n.database.as_deref().unwrap_or(current))
                            && g.table == "*"
                    })
                })
        };
        match s {
            S::Use(db) => self.database(db),
            S::StartTransaction { .. }
            | S::Commit
            | S::Rollback
            | S::Expressions(_)
            | S::Constants(_) => true,
            S::Union { left, right, .. } => self.check(left, current) && self.check(right, current),
            S::With { bindings, query } => {
                bindings.iter().all(|(_, s)| self.check(s, current)) && self.check(query, current)
            }
            S::Select {
                name,
                derived,
                join,
                projections,
                predicate,
                where_expression,
                group_by,
                having,
                order_by,
                ..
            } => {
                if let Some(query) = derived {
                    return join.is_none() && self.check(query, current);
                }
                let Some(g) = access(name) else { return false };
                if let Some(join) = join {
                    return g.all() && access(&join.name).is_some_and(Grant::all);
                }
                projections.iter().all(|p| g.expr(&p.expression))
                    && predicate.as_ref().is_none_or(|p| g.predicate(p))
                    && where_expression.as_ref().is_none_or(|c| g.condition(c))
                    && group_by.iter().all(|c| g.column(c))
                    && having.as_ref().is_none_or(|c| g.condition(c))
                    && order_by.iter().all(|o| g.expr(&o.expression))
            }
            S::Describe(name) | S::ShowPartitions(name) => access(name).is_some_and(Grant::all),
            S::Insert { name, .. } => access(name).is_some_and(|g| g.write),
            S::InsertSelect { name, query, .. } | S::DynamicInsert { name, query, .. } => {
                access(name).is_some_and(|g| g.write) && self.check(query, current)
            }
            _ => false,
        }
    }
    pub fn authorize(&self, session: &hs2::Server, method: &str, args: &Fields) -> Result<()> {
        match method {
            "OpenSession" => {
                let req = args.get(&1).context("missing session")?.fields()?;
                if let Some(Value::Map(_, _, pairs)) = req.get(&4) {
                    for (_, v) in pairs {
                        ensure!(self.database(v.as_str()?), "database permission denied")
                    }
                }
            }
            "ExecuteStatement" => {
                let req = args.get(&1).context("missing request")?.fields()?;
                let db = session.active_database(req)?;
                let sql = req.get(&2).context("missing statement")?.as_str()?;
                ensure!(sql.len() <= 1024 * 1024, "SQL too large");
                let statements = hive_sql::parse(sql)?;
                ensure!(
                    statements.len() == 1 && self.check(&statements[0], &db),
                    "permission denied"
                );
            }
            "GetInfo"
            | "GetTypeInfo"
            | "GetTableTypes"
            | "CloseSession"
            | "GetOperationStatus"
            | "GetResultSetMetadata"
            | "FetchResults"
            | "CloseOperation"
            | "CancelOperation"
            | "SetClientInfo" => {}
            _ => anyhow::bail!("metadata enumeration disabled for scoped identities"),
        }
        Ok(())
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    #[test]
    fn denies_hidden_reads_and_cross_db_writes() {
        let grants = Grants(vec![Grant {
            database: "d".into(),
            table: "t".into(),
            columns: vec!["id".into()],
            write: false,
        }]);
        for sql in [
            "SELECT * FROM t",
            "SELECT id FROM secret",
            "SELECT id FROM t WHERE secret=3",
            "SELECT id FROM t ORDER BY secret",
            "SELECT SUM(secret) FROM t",
            "SELECT id FROM t UNION ALL SELECT id FROM x.t",
            "SELECT * FROM (SELECT secret FROM t) q",
            "INSERT INTO t VALUES(1)",
            "USE x",
        ] {
            assert!(
                !grants.check(&hive_sql::parse(sql).unwrap()[0], "d"),
                "{sql}"
            );
        }
        for sql in [
            "SELECT id FROM t",
            "SELECT id FROM d.t WHERE id>1 ORDER BY id",
            "SELECT COUNT(*) FROM t",
        ] {
            assert!(
                grants.check(&hive_sql::parse(sql).unwrap()[0], "d"),
                "{sql}"
            );
        }
    }
}
