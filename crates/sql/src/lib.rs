//! Parser for the native Hive SQL execution surface.
use std::{
    collections::{BTreeMap, BTreeSet},
    fmt,
};
mod values;
pub use values::Decimal;

#[derive(Debug, Clone, PartialEq, serde::Serialize, serde::Deserialize)]
pub enum Value {
    Null,
    Boolean(bool),
    Integer(i64),
    Float(f64),
    String(String),
    Decimal(Decimal),
    Date(String),
    Timestamp(String),
    Array(Vec<Value>),
    Map(Vec<(Value, Value)>),
    Struct(Vec<(String, Value)>),
}
impl fmt::Display for Value {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::Null => write!(f, "NULL"),
            Self::Boolean(v) => write!(f, "{v}"),
            Self::Integer(v) => write!(f, "{v}"),
            Self::Float(v) => write!(f, "{v}"),
            Self::String(v) => write!(f, "{v}"),
            Self::Decimal(v) => write!(f, "{v}"),
            Self::Date(v) | Self::Timestamp(v) => write!(f, "{v}"),
            Self::Array(_) | Self::Map(_) | Self::Struct(_) => write!(f, "{}", self.json_text()),
        }
    }
}
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Name {
    pub database: Option<String>,
    pub name: String,
}
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Column {
    pub name: String,
    pub data_type: String,
}
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum CompareOp {
    Eq,
    Ne,
    Lt,
    Le,
    Gt,
    Ge,
}
#[derive(Debug, Clone, PartialEq)]
pub enum Predicate {
    Compare {
        column: String,
        op: CompareOp,
        value: Value,
    },
    IsNull {
        column: String,
        negated: bool,
    },
    And(Box<Predicate>, Box<Predicate>),
    Or(Box<Predicate>, Box<Predicate>),
}
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum AggregateFunction {
    Count,
    Sum,
    Min,
    Max,
    Avg,
}
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum ArithmeticOp {
    Add,
    Subtract,
    Multiply,
    Divide,
    Remainder,
    IntegerDivide,
}
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum WindowFunction {
    RowNumber,
    Rank,
    DenseRank,
}
#[derive(Debug, Clone, PartialEq)]
pub enum Expression {
    Window {
        function: WindowFunction,
        partition_by: Vec<Expression>,
        order_by: Vec<OrderBy>,
    },
    Wildcard,
    QualifiedWildcard(String),
    Column(String),
    Aggregate {
        function: AggregateFunction,
        column: Option<String>,
    },
    Literal(Value),
    Condition(Box<Condition>),
    Unary {
        negative: bool,
        expression: Box<Expression>,
    },
    Binary {
        left: Box<Expression>,
        op: ArithmeticOp,
        right: Box<Expression>,
    },
    ScalarFunction {
        name: String,
        arguments: Vec<Expression>,
    },
    Cast {
        expression: Box<Expression>,
        data_type: String,
    },
    Subscript {
        expression: Box<Expression>,
        key: Box<Expression>,
    },
    AggregateExpression {
        function: AggregateFunction,
        expression: Option<Box<Expression>>,
        distinct: bool,
    },
}
#[derive(Debug, Clone, PartialEq)]
pub struct Projection {
    pub expression: Expression,
    pub alias: Option<String>,
}
#[derive(Debug, Clone, PartialEq)]
pub struct OrderBy {
    pub column: String,
    pub expression: Expression,
    pub descending: bool,
    pub nulls_first: Option<bool>,
}
#[derive(Debug, Clone, PartialEq)]
pub enum Condition {
    Compare {
        left: Expression,
        op: CompareOp,
        right: Expression,
    },
    IsNull {
        expression: Expression,
        negated: bool,
    },
    Truth(Expression),
    And(Box<Condition>, Box<Condition>),
    Or(Box<Condition>, Box<Condition>),
    Not(Box<Condition>),
}
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Join {
    pub name: Name,
    pub alias: Option<String>,
    pub left: bool,
    pub first: String,
    pub second: String,
}
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum FileFormat {
    TextFile,
    Orc,
    Parquet,
}
#[derive(Debug, Clone, PartialEq)]
#[allow(
    clippy::large_enum_variant,
    reason = "statement trees are bounded by parser limits and recursive edges already use Box"
)]
pub enum Statement {
    StartTransaction {
        read_only: bool,
    },
    Commit,
    Rollback,
    Compact {
        name: Name,
        major: bool,
    },
    Union {
        left: Box<Statement>,
        right: Box<Statement>,
        all: bool,
        order_by: Vec<OrderBy>,
        limit: Option<usize>,
    },
    With {
        bindings: Vec<(String, Statement)>,
        query: Box<Statement>,
    },
    Constants(Vec<(Value, Option<String>)>),
    Expressions(Vec<Projection>),
    CreateDatabase {
        name: String,
        if_not_exists: bool,
    },
    Use(String),
    CreateTable {
        name: Name,
        format: FileFormat,
        columns: Vec<Column>,
        if_not_exists: bool,
        external: bool,
        partition_columns: Vec<Column>,
        delimiter: Option<String>,
        location: Option<String>,
        properties: BTreeMap<String, String>,
    },
    DropTable {
        name: Name,
        if_exists: bool,
    },
    DropDatabase {
        name: String,
        if_exists: bool,
    },
    AddPartition {
        name: Name,
        if_not_exists: bool,
        partition: Vec<(String, Value)>,
        location: Option<String>,
    },
    DropPartition {
        name: Name,
        if_exists: bool,
        partition: Vec<(String, Value)>,
    },
    Truncate {
        name: Name,
        partition: Vec<(String, Value)>,
    },
    DynamicInsert {
        name: Name,
        overwrite: bool,
        partition: Vec<(String, Value)>,
        dynamic: Vec<String>,
        query: Box<Statement>,
    },
    ShowDatabases,
    ShowTables {
        database: Option<String>,
    },
    ShowPartitions(Name),
    Describe(Name),
    Insert {
        name: Name,
        overwrite: bool,
        partition: Vec<(String, Value)>,
        rows: Vec<Vec<Value>>,
    },
    InsertSelect {
        name: Name,
        overwrite: bool,
        partition: Vec<(String, Value)>,
        query: Box<Statement>,
    },
    Select {
        distinct: bool,
        name: Name,
        derived: Option<Box<Statement>>,
        alias: Option<String>,
        join: Option<Join>,
        projections: Vec<Projection>,
        predicate: Option<Predicate>,
        where_expression: Option<Box<Condition>>,
        group_by: Vec<String>,
        having: Option<Box<Condition>>,
        order_by: Vec<OrderBy>,
        limit: Option<usize>,
    },
}
#[derive(Debug, thiserror::Error, PartialEq, Eq)]
#[error("SQL parse error at token {position}: {message}")]
pub struct ParseError {
    pub position: usize,
    pub message: String,
}
type Result<T> = std::result::Result<T, ParseError>;
fn is_query(statement: &Statement) -> bool {
    matches!(
        statement,
        Statement::Select { .. }
            | Statement::Constants(_)
            | Statement::Expressions(_)
            | Statement::Union { .. }
            | Statement::With { .. }
    )
}
#[derive(Debug, Clone, PartialEq)]
enum Token {
    Word(String),
    Quoted(String),
    String(String),
    Number(String),
    Symbol(char),
    Operator(String),
}

// Keep simple predicates available for the existing partition-pruning path.
fn simple_predicate(condition: &Condition) -> Option<Predicate> {
    Some(match condition {
        Condition::Compare {
            left: Expression::Column(column),
            op,
            right: Expression::Literal(value),
        } => Predicate::Compare {
            column: column.clone(),
            op: *op,
            value: value.clone(),
        },
        Condition::IsNull {
            expression: Expression::Column(column),
            negated,
        } => Predicate::IsNull {
            column: column.clone(),
            negated: *negated,
        },
        Condition::And(left, right) => Predicate::And(
            Box::new(simple_predicate(left)?),
            Box::new(simple_predicate(right)?),
        ),
        Condition::Or(left, right) => Predicate::Or(
            Box::new(simple_predicate(left)?),
            Box::new(simple_predicate(right)?),
        ),
        _ => return None,
    })
}

/// Parse a complete SQL script. Trailing unsupported syntax is always rejected.
pub fn parse(sql: &str) -> Result<Vec<Statement>> {
    let mut parser = Parser {
        tokens: tokenize(sql)?,
        position: 0,
        nesting: 0,
        subqueries: 0,
        predicate_nodes: 0,
        expression_nodes: 0,
    };
    let mut statements = Vec::new();
    while parser.position < parser.tokens.len() {
        if parser.symbol(';') {
            continue;
        }
        parser.expression_nodes = 0;
        statements.push(parser.statement()?);
        if parser.position < parser.tokens.len() && !parser.symbol(';') {
            return parser.error("expected semicolon or end of input");
        }
    }
    Ok(statements)
}
/// A prompt is complete when its last token is a semicolon outside quotes and comments.
pub fn is_complete(sql: &str) -> bool {
    tokenize(sql).is_ok_and(|tokens| tokens.last() == Some(&Token::Symbol(';')))
}
fn tokenize(sql: &str) -> Result<Vec<Token>> {
    let chars: Vec<char> = sql.chars().collect();
    let mut tokens = Vec::new();
    let mut index = 0;
    while index < chars.len() {
        let c = chars[index];
        if c.is_whitespace() {
            index += 1;
            continue;
        }
        if c == '-' && chars.get(index + 1) == Some(&'-') {
            while index < chars.len() && chars[index] != '\n' {
                index += 1;
            }
            continue;
        }
        if c == '/' && chars.get(index + 1) == Some(&'*') {
            index += 2;
            while index + 1 < chars.len() && !(chars[index] == '*' && chars[index + 1] == '/') {
                index += 1;
            }
            if index + 1 >= chars.len() {
                return Err(ParseError {
                    position: tokens.len(),
                    message: "unterminated comment".into(),
                });
            }
            index += 2;
            continue;
        }
        if matches!(c, '\'' | '`' | '"') {
            let quote = c;
            index += 1;
            let mut value = String::new();
            let mut closed = false;
            while index < chars.len() {
                let next = chars[index];
                index += 1;
                if next == quote {
                    if chars.get(index) == Some(&quote) {
                        value.push(quote);
                        index += 1;
                    } else {
                        closed = true;
                        break;
                    }
                } else if next == '\\' && quote != '`' {
                    let Some(escaped) = chars.get(index).copied() else {
                        break;
                    };
                    index += 1;
                    match escaped {
                        '0'..='1'
                            if chars
                                .get(index)
                                .is_some_and(|value| matches!(value, '0'..='7'))
                                && chars
                                    .get(index + 1)
                                    .is_some_and(|value| matches!(value, '0'..='7')) =>
                        {
                            let code = (escaped as u32 - '0' as u32) * 64
                                + (chars[index] as u32 - '0' as u32) * 8
                                + (chars[index + 1] as u32 - '0' as u32);
                            value.push(
                                char::from_u32(code).expect("octal byte is a Unicode scalar"),
                            );
                            index += 2;
                        }
                        '0' => value.push('\0'),
                        'b' => value.push('\u{0008}'),
                        'n' => value.push('\n'),
                        'r' => value.push('\r'),
                        't' => value.push('\t'),
                        'Z' => value.push('\u{001a}'),
                        '\\' | '\'' | '"' => value.push(escaped),
                        _ => {
                            value.push('\\');
                            value.push(escaped);
                        }
                    }
                } else {
                    value.push(next);
                }
            }
            if !closed {
                return Err(ParseError {
                    position: tokens.len(),
                    message: "unterminated quoted value".into(),
                });
            }
            tokens.push(if quote == '`' {
                Token::Quoted(value)
            } else {
                Token::String(value)
            });
            continue;
        }
        if c.is_ascii_digit()
            || (c == '.' && chars.get(index + 1).is_some_and(char::is_ascii_digit))
        {
            let start = index;
            index += 1;
            while index < chars.len()
                && (chars[index].is_ascii_digit()
                    || matches!(chars[index], '.' | 'e' | 'E')
                    || (matches!(chars[index], '+' | '-') && matches!(chars[index - 1], 'e' | 'E')))
            {
                index += 1;
            }
            if chars
                .get(index)
                .is_some_and(|c| c.eq_ignore_ascii_case(&'b'))
                && chars
                    .get(index + 1)
                    .is_some_and(|c| c.eq_ignore_ascii_case(&'d'))
            {
                index += 2;
            }
            tokens.push(Token::Number(chars[start..index].iter().collect()));
            continue;
        }
        if c.is_alphabetic() || c == '_' {
            let start = index;
            index += 1;
            while index < chars.len() && (chars[index].is_alphanumeric() || chars[index] == '_') {
                index += 1;
            }
            tokens.push(Token::Word(chars[start..index].iter().collect()));
            continue;
        }
        if "=<>!".contains(c) {
            let mut value = c.to_string();
            index += 1;
            if chars
                .get(index)
                .is_some_and(|v| *v == '=' || (c == '<' && *v == '>'))
            {
                value.push(chars[index]);
                index += 1;
            }
            tokens.push(Token::Operator(value));
            continue;
        }
        if "(),;.*+-/%:[]".contains(c) {
            tokens.push(Token::Symbol(c));
            index += 1;
            continue;
        }
        return Err(ParseError {
            position: tokens.len(),
            message: format!("unexpected character {c:?}"),
        });
    }
    Ok(tokens)
}
struct Parser {
    tokens: Vec<Token>,
    position: usize,
    nesting: usize,
    subqueries: usize,
    predicate_nodes: usize,
    expression_nodes: usize,
}
impl Parser {
    fn error<T>(&self, message: impl Into<String>) -> Result<T> {
        Err(ParseError {
            position: self.position,
            message: message.into(),
        })
    }
    fn keyword(&mut self, word: &str) -> bool {
        if matches!(self.tokens.get(self.position), Some(Token::Word(v)) if v.eq_ignore_ascii_case(word))
        {
            self.position += 1;
            true
        } else {
            false
        }
    }
    fn expect_keyword(&mut self, word: &str) -> Result<()> {
        if self.keyword(word) {
            Ok(())
        } else {
            self.error(format!("expected {word}"))
        }
    }
    fn symbol(&mut self, symbol: char) -> bool {
        if self.tokens.get(self.position) == Some(&Token::Symbol(symbol)) {
            self.position += 1;
            true
        } else {
            false
        }
    }
    fn expect_symbol(&mut self, symbol: char) -> Result<()> {
        if self.symbol(symbol) {
            Ok(())
        } else {
            self.error(format!("expected {symbol}"))
        }
    }
    fn identifier(&mut self) -> Result<String> {
        match self.tokens.get(self.position).cloned() {
            Some(Token::Word(value) | Token::Quoted(value)) if !value.is_empty() => {
                self.position += 1;
                Ok(value.to_lowercase())
            }
            _ => self.error("expected identifier"),
        }
    }
    fn name(&mut self) -> Result<Name> {
        let first = self.identifier()?;
        if self.symbol('.') {
            Ok(Name {
                database: Some(first),
                name: self.identifier()?,
            })
        } else {
            Ok(Name {
                database: None,
                name: first,
            })
        }
    }
    fn if_not_exists(&mut self) -> Result<bool> {
        if !self.keyword("IF") {
            return Ok(false);
        }
        self.expect_keyword("NOT")?;
        self.expect_keyword("EXISTS")?;
        Ok(true)
    }
    fn statement(&mut self) -> Result<Statement> {
        if self.subqueries >= 8 {
            return self.error("query nesting exceeds eight levels");
        }
        self.subqueries += 1;
        let result = self.query();
        self.subqueries -= 1;
        result
    }
    fn query(&mut self) -> Result<Statement> {
        if self.keyword("WITH") {
            if self.keyword("RECURSIVE") {
                return self.error("recursive CTEs are unsupported");
            }
            let mut bindings = Vec::new();
            let mut names = BTreeSet::new();
            loop {
                let name = self.identifier()?;
                if !names.insert(name.clone()) || bindings.len() >= 32 {
                    return self.error("duplicate CTE name or more than 32 CTEs");
                }
                self.expect_keyword("AS")?;
                self.expect_symbol('(')?;
                let query = self.statement()?;
                if !is_query(&query) {
                    return self.error("CTE must contain a query");
                }
                self.expect_symbol(')')?;
                bindings.push((name, query));
                if !self.symbol(',') {
                    break;
                }
            }
            let mut query = self.statement()?;
            if let Statement::InsertSelect { query: input, .. }
            | Statement::DynamicInsert { query: input, .. } = &mut query
            {
                let source = std::mem::replace(input, Box::new(Statement::Constants(Vec::new())));
                if !is_query(&source) {
                    return self.error("CTE INSERT must read a query");
                }
                **input = Statement::With {
                    bindings,
                    query: source,
                };
                return Ok(query);
            }
            if !is_query(&query) {
                return self.error("WITH must be followed by a query");
            }
            return Ok(Statement::With {
                bindings,
                query: Box::new(query),
            });
        }
        let mut parenthesized = self.tokens.get(self.position) == Some(&Token::Symbol('('));
        let mut left = self.query_operand()?;
        let mut branch_has_tail = matches!(&left, Statement::Select { order_by, limit, .. } if !order_by.is_empty() || limit.is_some());
        let mut branches = 1;
        while self.keyword("UNION") {
            if !is_query(&left) {
                return self.error("UNION requires queries");
            }
            if !parenthesized && branch_has_tail {
                return self.error("ORDER BY or LIMIT before UNION requires parentheses");
            }
            branches += 1;
            if branches > 64 {
                return self.error("UNION exceeds 64 branches");
            }
            let all = self.keyword("ALL");
            if !all {
                self.keyword("DISTINCT");
            }
            parenthesized = self.tokens.get(self.position) == Some(&Token::Symbol('('));
            let right = self.query_operand()?;
            branch_has_tail = matches!(&right, Statement::Select { order_by, limit, .. } if !order_by.is_empty() || limit.is_some());
            if !is_query(&right) {
                return self.error("UNION requires queries");
            }
            left = Statement::Union {
                left: Box::new(left),
                right: Box::new(right),
                all,
                order_by: Vec::new(),
                limit: None,
            };
        }
        // The unparenthesized final branch's tail belongs to the compound query.
        if !parenthesized {
            if let Statement::Union {
                right,
                order_by,
                limit,
                ..
            } = &mut left
            {
                if let Statement::Select {
                    order_by: tail_order,
                    limit: tail_limit,
                    ..
                } = right.as_mut()
                {
                    *order_by = std::mem::take(tail_order);
                    *limit = tail_limit.take();
                }
            }
        }
        if is_query(&left) && (!matches!(left, Statement::Select { .. }) || parenthesized) {
            let order = self.order_clause()?;
            let cap = self.limit_clause()?;
            if !order.is_empty() || cap.is_some() {
                match &mut left {
                    Statement::Union {
                        order_by, limit, ..
                    } if !parenthesized => {
                        if !order_by.is_empty() || limit.is_some() {
                            return self.error("duplicate or misplaced UNION ORDER BY / LIMIT");
                        }
                        *order_by = order;
                        *limit = cap;
                    }
                    _ => {
                        left = Statement::Select {
                            distinct: false,
                            name: Name {
                                database: None,
                                name: "__query".into(),
                            },
                            derived: Some(Box::new(left)),
                            alias: Some("__query".into()),
                            join: None,
                            projections: vec![Projection {
                                expression: Expression::Wildcard,
                                alias: None,
                            }],
                            predicate: None,
                            where_expression: None,
                            group_by: Vec::new(),
                            having: None,
                            order_by: order,
                            limit: cap,
                        };
                    }
                }
            }
        }
        Ok(left)
    }
    fn query_operand(&mut self) -> Result<Statement> {
        if self.symbol('(') {
            let query = self.statement()?;
            if !is_query(&query) {
                return self.error("parentheses require a query");
            }
            self.expect_symbol(')')?;
            Ok(query)
        } else {
            self.statement_inner()
        }
    }
    fn statement_inner(&mut self) -> Result<Statement> {
        if self.keyword("START") {
            self.expect_keyword("TRANSACTION")?;
            if self.keyword("ISOLATION") {
                self.expect_keyword("LEVEL")?;
                self.expect_keyword("SNAPSHOT")?;
            }
            let read_only = if self.keyword("READ") {
                if self.keyword("ONLY") {
                    true
                } else {
                    self.expect_keyword("WRITE")?;
                    false
                }
            } else {
                false
            };
            return Ok(Statement::StartTransaction { read_only });
        }
        if self.keyword("COMMIT") {
            self.keyword("WORK");
            return Ok(Statement::Commit);
        }
        if self.keyword("ROLLBACK") {
            self.keyword("WORK");
            return Ok(Statement::Rollback);
        }
        if self.keyword("CREATE") {
            if self.keyword("DATABASE") || self.keyword("SCHEMA") {
                return Ok(Statement::CreateDatabase {
                    if_not_exists: self.if_not_exists()?,
                    name: self.identifier()?,
                });
            }
            let external = self.keyword("EXTERNAL");
            self.expect_keyword("TABLE")?;
            let if_not_exists = self.if_not_exists()?;
            let name = self.name()?;
            let columns = self.columns()?;
            let mut partition_columns = Vec::new();
            let mut format = FileFormat::TextFile;
            let mut delimiter = None;
            let mut location = None;
            let mut properties = BTreeMap::new();
            let mut seen = BTreeSet::new();
            loop {
                if self.keyword("PARTITIONED") {
                    if !seen.insert("PARTITIONED") {
                        return self.error("duplicate PARTITIONED BY clause");
                    }
                    self.expect_keyword("BY")?;
                    partition_columns = self.columns()?;
                } else if self.keyword("ROW") {
                    if !seen.insert("ROW") {
                        return self.error("duplicate ROW FORMAT clause");
                    }
                    self.expect_keyword("FORMAT")?;
                    self.expect_keyword("DELIMITED")?;
                    self.expect_keyword("FIELDS")?;
                    self.expect_keyword("TERMINATED")?;
                    self.expect_keyword("BY")?;
                    delimiter = Some(self.string()?);
                } else if self.keyword("STORED") {
                    if !seen.insert("STORED") {
                        return self.error("duplicate STORED AS clause");
                    }
                    self.expect_keyword("AS")?;
                    format = if self.keyword("ORC") {
                        FileFormat::Orc
                    } else if self.keyword("PARQUET") {
                        FileFormat::Parquet
                    } else {
                        self.expect_keyword("TEXTFILE")?;
                        FileFormat::TextFile
                    };
                } else if self.keyword("LOCATION") {
                    if !seen.insert("LOCATION") {
                        return self.error("duplicate LOCATION clause");
                    }
                    location = Some(self.string()?);
                } else if self.keyword("TBLPROPERTIES") {
                    if !seen.insert("TBLPROPERTIES") {
                        return self.error("duplicate TBLPROPERTIES clause");
                    }
                    self.expect_symbol('(')?;
                    loop {
                        let key = self.string()?;
                        self.expect_equal()?;
                        let value = self.string()?;
                        if properties.insert(key, value).is_some() {
                            return self.error("duplicate table property");
                        }
                        if !self.symbol(',') {
                            break;
                        }
                    }
                    self.expect_symbol(')')?;
                } else {
                    break;
                }
            }
            if format != FileFormat::TextFile && delimiter.is_some() {
                return self.error("ROW FORMAT DELIMITED requires TEXTFILE");
            }
            return Ok(Statement::CreateTable {
                name,
                format,
                columns,
                if_not_exists,
                external,
                partition_columns,
                delimiter,
                location,
                properties,
            });
        }
        if self.keyword("USE") {
            return Ok(Statement::Use(self.identifier()?));
        }
        if self.keyword("DROP") {
            if self.keyword("DATABASE") || self.keyword("SCHEMA") {
                let if_exists = if self.keyword("IF") {
                    self.expect_keyword("EXISTS")?;
                    true
                } else {
                    false
                };
                let name = self.identifier()?;
                self.keyword("RESTRICT");
                return Ok(Statement::DropDatabase { name, if_exists });
            }
            self.expect_keyword("TABLE")?;
            let if_exists = if self.keyword("IF") {
                self.expect_keyword("EXISTS")?;
                true
            } else {
                false
            };
            return Ok(Statement::DropTable {
                name: self.name()?,
                if_exists,
            });
        }
        if self.keyword("TRUNCATE") {
            self.expect_keyword("TABLE")?;
            let name = self.name()?;
            let partition = if self.keyword("PARTITION") {
                self.partition_spec()?
            } else {
                Vec::new()
            };
            return Ok(Statement::Truncate { name, partition });
        }
        if self.keyword("ALTER") {
            self.expect_keyword("TABLE")?;
            let name = self.name()?;
            if self.keyword("COMPACT") {
                let kind = self.string()?;
                if !kind.eq_ignore_ascii_case("major") && !kind.eq_ignore_ascii_case("minor") {
                    return self.error("expected MAJOR or MINOR compaction");
                }
                if self.keyword("AND") {
                    self.expect_keyword("WAIT")?;
                }
                return Ok(Statement::Compact {
                    name,
                    major: kind.eq_ignore_ascii_case("major"),
                });
            }
            if self.keyword("DROP") {
                let if_exists = self.keyword("IF");
                if if_exists {
                    self.expect_keyword("EXISTS")?;
                }
                self.expect_keyword("PARTITION")?;
                return Ok(Statement::DropPartition {
                    name,
                    if_exists,
                    partition: self.partition_spec()?,
                });
            }
            self.expect_keyword("ADD")?;
            let if_not_exists = self.if_not_exists()?;
            self.expect_keyword("PARTITION")?;
            let partition = self.partition_spec()?;
            let location = if self.keyword("LOCATION") {
                Some(self.string()?)
            } else {
                None
            };
            return Ok(Statement::AddPartition {
                name,
                if_not_exists,
                partition,
                location,
            });
        }
        if self.keyword("SHOW") {
            if self.keyword("DATABASES") || self.keyword("SCHEMAS") {
                return Ok(Statement::ShowDatabases);
            }
            if self.keyword("PARTITIONS") {
                return Ok(Statement::ShowPartitions(self.name()?));
            }
            self.expect_keyword("TABLES")?;
            let database = if self.keyword("IN") || self.keyword("FROM") {
                Some(self.identifier()?)
            } else {
                None
            };
            return Ok(Statement::ShowTables { database });
        }
        if self.keyword("DESCRIBE") || self.keyword("DESC") {
            return Ok(Statement::Describe(self.name()?));
        }
        if self.keyword("INSERT") {
            let overwrite = self.keyword("OVERWRITE");
            if !overwrite {
                self.expect_keyword("INTO")?;
            }
            self.keyword("TABLE");
            let name = self.name()?;
            let mut partition = Vec::new();
            if self.keyword("PARTITION") {
                self.expect_symbol('(')?;
                let mut dynamic = Vec::new();
                loop {
                    let key = self.identifier()?;
                    if self.tokens.get(self.position) == Some(&Token::Operator("=".into())) {
                        if !dynamic.is_empty() {
                            return self.error("static partition keys must precede dynamic keys");
                        }
                        self.expect_equal()?;
                        partition.push((key, self.value()?));
                    } else {
                        dynamic.push(key);
                    }
                    if !self.symbol(',') {
                        break;
                    }
                }
                self.expect_symbol(')')?;
                if !dynamic.is_empty() {
                    if !matches!(self.tokens.get(self.position), Some(Token::Word(s)) if s.eq_ignore_ascii_case("SELECT") || s.eq_ignore_ascii_case("WITH"))
                    {
                        return self.error("dynamic partitions require INSERT SELECT");
                    }
                    return Ok(Statement::DynamicInsert {
                        name,
                        overwrite,
                        partition,
                        dynamic,
                        query: Box::new(self.statement()?),
                    });
                }
            }
            if matches!(self.tokens.get(self.position), Some(Token::Word(value)) if value.eq_ignore_ascii_case("SELECT") || value.eq_ignore_ascii_case("WITH"))
            {
                let query = Box::new(self.statement()?);
                return Ok(Statement::InsertSelect {
                    name,
                    overwrite,
                    partition,
                    query,
                });
            }
            self.expect_keyword("VALUES")?;
            let mut rows = Vec::new();
            loop {
                self.expect_symbol('(')?;
                let mut row = vec![self.value()?];
                while self.symbol(',') {
                    row.push(self.value()?);
                }
                self.expect_symbol(')')?;
                rows.push(row);
                if !self.symbol(',') {
                    break;
                }
            }
            return Ok(Statement::Insert {
                name,
                overwrite,
                partition,
                rows,
            });
        }
        if self.keyword("SELECT") {
            let distinct = self.keyword("DISTINCT");
            let mut projections = vec![self.projection()?];
            while self.symbol(',') {
                projections.push(self.projection()?);
            }
            if !self.keyword("FROM") {
                if projections
                    .iter()
                    .all(|projection| matches!(projection.expression, Expression::Literal(_)))
                {
                    return Ok(Statement::Constants(
                        projections
                            .into_iter()
                            .map(|projection| {
                                let Expression::Literal(value) = projection.expression else {
                                    unreachable!()
                                };
                                (value, projection.alias)
                            })
                            .collect(),
                    ));
                }
                return Ok(Statement::Expressions(projections));
            }
            let (name, alias, derived) = if self.symbol('(') {
                if self.subqueries >= 8
                    || !matches!(self.tokens.get(self.position),Some(Token::Word(s)) if s.eq_ignore_ascii_case("SELECT") || s.eq_ignore_ascii_case("WITH"))
                {
                    return self.error("expected SELECT with at most eight nested subqueries");
                }
                let inner = self.statement()?;
                if !is_query(&inner) {
                    return self.error("derived table must contain a query");
                }
                self.expect_symbol(')')?;
                let Some(alias) = self.optional_alias()? else {
                    return self.error("derived table requires an alias");
                };
                (
                    Name {
                        database: None,
                        name: alias.clone(),
                    },
                    Some(alias),
                    Some(Box::new(inner)),
                )
            } else {
                (self.name()?, self.optional_alias()?, None)
            };
            let join = if self.keyword("JOIN") {
                Some(self.join(false)?)
            } else if self.keyword("INNER") {
                self.expect_keyword("JOIN")?;
                Some(self.join(false)?)
            } else if self.keyword("LEFT") {
                self.keyword("OUTER");
                self.expect_keyword("JOIN")?;
                Some(self.join(true)?)
            } else {
                None
            };
            let (predicate, where_expression) = if self.keyword("WHERE") {
                self.predicate_nodes = 0;
                let condition = self.condition()?;
                match simple_predicate(&condition) {
                    Some(predicate) => (Some(predicate), None),
                    None => (None, Some(Box::new(condition))),
                }
            } else {
                (None, None)
            };
            let mut group_by = Vec::new();
            if self.keyword("GROUP") {
                self.expect_keyword("BY")?;
                group_by.push(self.column_ref()?);
                while self.symbol(',') {
                    group_by.push(self.column_ref()?);
                }
            }
            let having = if self.keyword("HAVING") {
                Some(Box::new(self.condition()?))
            } else {
                None
            };
            let order_by = self.order_clause()?;
            let limit = self.limit_clause()?;
            return Ok(Statement::Select {
                distinct,
                derived,
                name,
                alias,
                join,
                projections,
                predicate,
                where_expression,
                group_by,
                having,
                order_by,
                limit,
            });
        }
        self.error("unsupported SQL statement")
    }
    fn literal_start(&self) -> bool {
        matches!(
            self.tokens.get(self.position),
            Some(Token::String(_) | Token::Number(_))
        ) || matches!(self.tokens.get(self.position), Some(Token::Word(value)) if ["NULL", "TRUE", "FALSE"].iter().any(|word| value.eq_ignore_ascii_case(word)))
    }
    fn order_clause(&mut self) -> Result<Vec<OrderBy>> {
        if !self.keyword("ORDER") {
            return Ok(Vec::new());
        }
        self.expect_keyword("BY")?;
        self.order_items()
    }
    fn order_items(&mut self) -> Result<Vec<OrderBy>> {
        let mut items = Vec::new();
        loop {
            let expression = self.scalar_expression()?;
            let column = match &expression {
                Expression::Column(name) => name.clone(),
                _ => String::new(),
            };
            let descending = self.keyword("DESC");
            if !descending {
                self.keyword("ASC");
            }
            let nulls_first = if self.keyword("NULLS") {
                if self.keyword("FIRST") {
                    Some(true)
                } else {
                    self.expect_keyword("LAST")?;
                    Some(false)
                }
            } else {
                None
            };
            items.push(OrderBy {
                column,
                expression,
                descending,
                nulls_first,
            });
            if !self.symbol(',') {
                break;
            }
        }
        Ok(items)
    }
    fn limit_clause(&mut self) -> Result<Option<usize>> {
        if !self.keyword("LIMIT") {
            return Ok(None);
        }
        match self.tokens.get(self.position).cloned() {
            Some(Token::Number(value)) => {
                self.position += 1;
                Ok(Some(value.parse().map_err(|_| ParseError {
                    position: self.position - 1,
                    message: "LIMIT must be a nonnegative integer".into(),
                })?))
            }
            _ => self.error("expected integer LIMIT"),
        }
    }
    fn optional_alias(&mut self) -> Result<Option<String>> {
        if self.keyword("AS") {
            return Ok(Some(self.identifier()?));
        }
        match self.tokens.get(self.position) {
            Some(Token::Quoted(_)) => Ok(Some(self.identifier()?)),
            Some(Token::Word(value))
                if ![
                    "FROM", "WHERE", "GROUP", "ORDER", "LIMIT", "INNER", "LEFT", "RIGHT", "FULL",
                    "CROSS", "JOIN", "ON", "HAVING", "UNION", "AND", "OR",
                ]
                .iter()
                .any(|word| value.eq_ignore_ascii_case(word)) =>
            {
                Ok(Some(self.identifier()?))
            }
            _ => Ok(None),
        }
    }
    fn column_ref(&mut self) -> Result<String> {
        let first = self.identifier()?;
        if self.symbol('.') {
            Ok(format!("{first}.{}", self.identifier()?))
        } else {
            Ok(first)
        }
    }
    fn join(&mut self, left: bool) -> Result<Join> {
        let name = self.name()?;
        let alias = self.optional_alias()?;
        self.expect_keyword("ON")?;
        let first = self.column_ref()?;
        self.expect_equal()?;
        let second = self.column_ref()?;
        Ok(Join {
            name,
            alias,
            left,
            first,
            second,
        })
    }
    fn partition_spec(&mut self) -> Result<Vec<(String, Value)>> {
        self.expect_symbol('(')?;
        let mut partition = Vec::new();
        loop {
            let column = self.identifier()?;
            self.expect_equal()?;
            partition.push((column, self.value()?));
            if !self.symbol(',') {
                break;
            }
        }
        self.expect_symbol(')')?;
        Ok(partition)
    }
    fn expect_equal(&mut self) -> Result<()> {
        if self.tokens.get(self.position) == Some(&Token::Operator("=".into())) {
            self.position += 1;
            Ok(())
        } else {
            self.error("expected =")
        }
    }
    fn string(&mut self) -> Result<String> {
        if let Some(Token::String(value)) = self.tokens.get(self.position).cloned() {
            self.position += 1;
            Ok(value)
        } else {
            self.error("expected quoted string")
        }
    }
    fn columns(&mut self) -> Result<Vec<Column>> {
        self.expect_symbol('(')?;
        let mut columns = Vec::new();
        loop {
            columns.push(Column {
                name: self.identifier()?,
                data_type: self.type_name(0)?,
            });
            if !self.symbol(',') {
                break;
            }
        }
        self.expect_symbol(')')?;
        Ok(columns)
    }
    fn type_name(&mut self, depth: usize) -> Result<String> {
        if depth > 16 {
            return self.error("type nesting exceeds 16 levels");
        }
        let name = self.identifier()?.to_uppercase();
        if name == "DECIMAL" && self.symbol('(') {
            let precision = match self.tokens.get(self.position).cloned() {
                Some(Token::Number(n)) => {
                    self.position += 1;
                    n
                }
                _ => return self.error("expected DECIMAL precision"),
            };
            let scale = if self.symbol(',') {
                match self.tokens.get(self.position).cloned() {
                    Some(Token::Number(n)) => {
                        self.position += 1;
                        n
                    }
                    _ => return self.error("expected DECIMAL scale"),
                }
            } else {
                "0".into()
            };
            self.expect_symbol(')')?;
            return Ok(format!("DECIMAL({precision},{scale})"));
        }
        if matches!(name.as_str(), "ARRAY" | "MAP" | "STRUCT") {
            if self.tokens.get(self.position) != Some(&Token::Operator("<".into())) {
                return self.error("expected < in complex type");
            }
            self.position += 1;
            let mut fields = Vec::new();
            loop {
                if fields.len() >= 256 {
                    return self.error("complex type exceeds 256 fields");
                }
                let field = if name == "STRUCT" {
                    let field = self.identifier()?;
                    self.expect_symbol(':')?;
                    format!("{field}:")
                } else {
                    String::new()
                };
                fields.push(format!("{field}{}", self.type_name(depth + 1)?));
                if !self.symbol(',') {
                    break;
                }
            }
            if self.tokens.get(self.position) != Some(&Token::Operator(">".into())) {
                return self.error("expected > in complex type");
            }
            self.position += 1;
            return Ok(format!("{name}<{}>", fields.join(",")));
        }
        Ok(name)
    }
    fn projection(&mut self) -> Result<Projection> {
        let expression = self.scalar_expression()?;
        let alias = self.optional_alias()?;
        Ok(Projection { expression, alias })
    }
    fn scalar_expression(&mut self) -> Result<Expression> {
        Ok(match self.condition()? {
            Condition::Truth(expression) => expression,
            condition => Expression::Condition(Box::new(condition)),
        })
    }
    fn expression(&mut self, minimum: u8) -> Result<Expression> {
        self.expression_nodes += 1;
        if self.expression_nodes > 512 {
            return self.error("expression exceeds 512 nodes");
        }
        self.nesting += 1;
        if self.nesting > 32 {
            return self.error("expression nesting exceeds 32 levels");
        }
        let mut left = self.primary()?;
        loop {
            if self.symbol('[') {
                let key = self.scalar_expression()?;
                self.expect_symbol(']')?;
                left = Expression::Subscript {
                    expression: Box::new(left),
                    key: Box::new(key),
                };
                continue;
            }
            let (op, precedence) = match self.tokens.get(self.position) {
                Some(Token::Symbol('+')) => (ArithmeticOp::Add, 1),
                Some(Token::Symbol('-')) => (ArithmeticOp::Subtract, 1),
                Some(Token::Symbol('*')) => (ArithmeticOp::Multiply, 2),
                Some(Token::Symbol('/')) => (ArithmeticOp::Divide, 2),
                Some(Token::Symbol('%')) => (ArithmeticOp::Remainder, 2),
                Some(Token::Word(word)) if word.eq_ignore_ascii_case("DIV") => {
                    (ArithmeticOp::IntegerDivide, 2)
                }
                _ => break,
            };
            if precedence < minimum {
                break;
            }
            self.position += 1;
            let right = self.expression(precedence + 1)?;
            left = Expression::Binary {
                left: Box::new(left),
                op,
                right: Box::new(right),
            };
        }
        self.nesting -= 1;
        Ok(left)
    }
    fn primary(&mut self) -> Result<Expression> {
        if matches!(self.tokens.get(self.position), Some(Token::Word(name)) if name.eq_ignore_ascii_case("DATE") || name.eq_ignore_ascii_case("TIMESTAMP"))
            && matches!(self.tokens.get(self.position + 1), Some(Token::String(_)))
        {
            return Ok(Expression::Literal(self.value()?));
        }
        if matches!(
            self.tokens.get(self.position),
            Some(Token::Symbol('-' | '+'))
        ) {
            if matches!(self.tokens.get(self.position + 1), Some(Token::Number(_))) {
                return Ok(Expression::Literal(self.value()?));
            }
            let negative = self.symbol('-');
            if !negative {
                self.expect_symbol('+')?;
            }
            return Ok(Expression::Unary {
                negative,
                expression: Box::new(self.expression(3)?),
            });
        }
        if self.literal_start() {
            return Ok(Expression::Literal(self.value()?));
        }
        if self.symbol('(') {
            let expression = self.scalar_expression()?;
            self.expect_symbol(')')?;
            return Ok(expression);
        }
        if self.symbol('*') {
            return Ok(Expression::Wildcard);
        }
        if matches!(self.tokens.get(self.position), Some(Token::Word(word)) if [
            "FROM", "WHERE", "GROUP", "HAVING", "ORDER", "LIMIT", "JOIN", "INNER", "LEFT",
            "RIGHT", "FULL", "OUTER", "ON", "AS", "AND", "OR", "IS", "THEN", "ELSE", "END",
            "WHEN", "SELECT",
        ].iter().any(|keyword| word.eq_ignore_ascii_case(keyword)))
        {
            return self.error("expected expression before SQL keyword");
        }
        let name = self.identifier()?;
        if self.symbol('.') {
            return if self.symbol('*') {
                Ok(Expression::QualifiedWildcard(name))
            } else {
                let mut name = format!("{name}.{}", self.identifier()?);
                while self.symbol('.') {
                    name.push('.');
                    name.push_str(&self.identifier()?);
                }
                Ok(Expression::Column(name))
            };
        }
        if !self.symbol('(') {
            return Ok(Expression::Column(name));
        }
        let window = match name.as_str() {
            "row_number" => Some(WindowFunction::RowNumber),
            "rank" => Some(WindowFunction::Rank),
            "dense_rank" => Some(WindowFunction::DenseRank),
            _ => None,
        };
        if let Some(function) = window {
            self.expect_symbol(')')?;
            self.expect_keyword("OVER")?;
            self.expect_symbol('(')?;
            let mut partition_by = Vec::new();
            if self.keyword("PARTITION") {
                self.expect_keyword("BY")?;
                loop {
                    partition_by.push(self.scalar_expression()?);
                    if !self.symbol(',') {
                        break;
                    }
                }
            }
            let order_by = self.order_clause()?;
            self.expect_symbol(')')?;
            return Ok(Expression::Window {
                function,
                partition_by,
                order_by,
            });
        }
        if name == "cast" {
            let expression = Box::new(self.scalar_expression()?);
            self.expect_keyword("AS")?;
            let data_type = self.type_name(0)?;
            self.expect_symbol(')')?;
            return Ok(Expression::Cast {
                expression,
                data_type,
            });
        }
        if name == "if" {
            let condition = Expression::Condition(Box::new(self.condition()?));
            self.expect_symbol(',')?;
            let when_true = self.scalar_expression()?;
            self.expect_symbol(',')?;
            let when_false = self.scalar_expression()?;
            self.expect_symbol(')')?;
            return Ok(Expression::ScalarFunction {
                name,
                arguments: vec![condition, when_true, when_false],
            });
        }
        let function = match name.as_str() {
            "count" => Some(AggregateFunction::Count),
            "sum" => Some(AggregateFunction::Sum),
            "min" => Some(AggregateFunction::Min),
            "max" => Some(AggregateFunction::Max),
            "avg" => Some(AggregateFunction::Avg),
            _ => None,
        };
        if let Some(function) = function {
            let distinct = self.keyword("DISTINCT");
            let expression = self.scalar_expression()?;
            self.expect_symbol(')')?;
            if matches!(expression, Expression::Wildcard) {
                if distinct || function != AggregateFunction::Count {
                    return self.error("only COUNT(*) accepts a wildcard");
                }
                return Ok(Expression::Aggregate {
                    function,
                    column: None,
                });
            }
            if !distinct {
                if let Expression::Column(column) = expression {
                    return Ok(Expression::Aggregate {
                        function,
                        column: Some(column),
                    });
                }
            }
            return Ok(Expression::AggregateExpression {
                function,
                expression: Some(Box::new(expression)),
                distinct,
            });
        }
        let mut arguments = Vec::new();
        if !self.symbol(')') {
            loop {
                arguments.push(self.scalar_expression()?);
                if !self.symbol(',') {
                    break;
                }
            }
            self.expect_symbol(')')?;
        }
        Ok(Expression::ScalarFunction { name, arguments })
    }
    fn condition(&mut self) -> Result<Condition> {
        let mut value = self.condition_and()?;
        while self.keyword("OR") {
            value = Condition::Or(Box::new(value), Box::new(self.condition_and()?));
        }
        Ok(value)
    }
    fn condition_and(&mut self) -> Result<Condition> {
        let mut value = self.condition_atom()?;
        while self.keyword("AND") {
            value = Condition::And(Box::new(value), Box::new(self.condition_atom()?));
        }
        Ok(value)
    }
    fn condition_atom(&mut self) -> Result<Condition> {
        self.predicate_nodes += 1;
        if self.predicate_nodes > 128 {
            return self.error("predicate exceeds 128 terms");
        }
        self.nesting += 1;
        if self.nesting > 32 {
            return self.error("condition nesting exceeds 32 levels");
        }
        let value = self.condition_inner()?;
        self.nesting -= 1;
        Ok(value)
    }
    fn condition_inner(&mut self) -> Result<Condition> {
        if self.keyword("NOT") {
            return Ok(Condition::Not(Box::new(self.condition_atom()?)));
        }
        if self.boolean_parentheses() {
            self.expect_symbol('(')?;
            let value = self.condition()?;
            self.expect_symbol(')')?;
            return Ok(value);
        }
        let left = self.expression(0)?;
        if self.keyword("IS") {
            let negated = self.keyword("NOT");
            self.expect_keyword("NULL")?;
            return Ok(Condition::IsNull {
                expression: left,
                negated,
            });
        }
        let op = match self.tokens.get(self.position) {
            Some(Token::Operator(value)) => match value.as_str() {
                "=" | "==" => CompareOp::Eq,
                "!=" | "<>" => CompareOp::Ne,
                "<" => CompareOp::Lt,
                "<=" => CompareOp::Le,
                ">" => CompareOp::Gt,
                ">=" => CompareOp::Ge,
                _ => return self.error("invalid comparison operator"),
            },
            _ => return Ok(Condition::Truth(left)),
        };
        self.position += 1;
        Ok(Condition::Compare {
            left,
            op,
            right: self.expression(0)?,
        })
    }
    fn boolean_parentheses(&self) -> bool {
        if self.tokens.get(self.position) != Some(&Token::Symbol('(')) {
            return false;
        }
        let tokens = &self.tokens[self.position..];
        let mut functions = Vec::new();
        for (index, token) in tokens.iter().enumerate() {
            match token {
                Token::Symbol('(') => {
                    let function = index > 0
                        && matches!(&tokens[index - 1], Token::Word(word) if !["AND", "OR", "NOT"].iter().any(|value| word.eq_ignore_ascii_case(value)));
                    functions.push(function || functions.last().copied().unwrap_or(false));
                }
                Token::Symbol(')') => {
                    functions.pop();
                    if functions.is_empty() {
                        return false;
                    }
                }
                Token::Operator(_) if !functions.last().copied().unwrap_or(false) => return true,
                Token::Word(word)
                    if ["AND", "OR", "NOT", "IS"]
                        .iter()
                        .any(|value| word.eq_ignore_ascii_case(value))
                        && !functions.last().copied().unwrap_or(false) =>
                {
                    return true;
                }
                _ => {}
            }
        }
        false
    }
    fn value(&mut self) -> Result<Value> {
        if self.keyword("DATE") {
            let text = self.string()?;
            return Value::date(&text).ok_or_else(|| ParseError {
                position: self.position,
                message: "invalid DATE literal".into(),
            });
        }
        if self.keyword("TIMESTAMP") {
            let text = self.string()?;
            return Value::timestamp(&text).ok_or_else(|| ParseError {
                position: self.position,
                message: "invalid TIMESTAMP literal".into(),
            });
        }
        if matches!(
            self.tokens.get(self.position),
            Some(Token::Symbol('-' | '+'))
        ) {
            let sign = if self.symbol('-') {
                "-"
            } else {
                self.expect_symbol('+')?;
                "+"
            };
            let Some(Token::Number(number)) = self.tokens.get(self.position).cloned() else {
                return self.error("expected signed numeric literal");
            };
            self.tokens[self.position] = Token::Number(format!("{sign}{number}"));
        }
        if self.keyword("NULL") {
            return Ok(Value::Null);
        }
        if self.keyword("TRUE") {
            return Ok(Value::Boolean(true));
        }
        if self.keyword("FALSE") {
            return Ok(Value::Boolean(false));
        }
        match self.tokens.get(self.position).cloned() {
            Some(Token::String(value)) => {
                self.position += 1;
                Ok(Value::String(value))
            }
            Some(Token::Number(value)) => {
                self.position += 1;
                if value.to_ascii_uppercase().ends_with("BD") {
                    // TypeCheckProcFactory.NumExprProcessor uses endsWith("BD")
                    // on the original token, even though lexing is case-insensitive.
                    if !value.ends_with("BD") {
                        return self.error("[Error 10029]: Invalid numerical constant");
                    }
                    let text = &value[..value.len() - 2];
                    let unsigned = text.strip_prefix(['-', '+']).unwrap_or(text);
                    let (whole, fraction) = unsigned.split_once('.').unwrap_or((unsigned, ""));
                    if whole.trim_start_matches('0').len() + fraction.trim_end_matches('0').len()
                        > 38
                    {
                        return self.error("[Error 10029]: DECIMAL literal precision exceeds 38");
                    }
                    return Decimal::literal(text)
                        .map(Value::Decimal)
                        .ok_or_else(|| ParseError {
                            position: self.position - 1,
                            message: "invalid DECIMAL literal".into(),
                        });
                }
                if !value.contains(['.', 'e', 'E']) {
                    if let Ok(integer) = value.parse() {
                        return Ok(Value::Integer(integer));
                    }
                }
                // Hive ExprFactory prefers exact decimal for non-exponent
                // numbers when INT/BIGINT parsing cannot represent the token.
                if !value.contains(['e', 'E']) {
                    if let Some(decimal) = Decimal::literal(&value) {
                        return Ok(Value::Decimal(decimal));
                    }
                }
                match value.parse::<f64>() {
                    Ok(number) if number.is_finite() => Ok(Value::Float(number)),
                    _ => self.error("invalid finite numeric literal"),
                }
            }
            _ => self.error("expected literal value"),
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    #[test]
    fn decimal_suffixes_are_numeric_tokens_and_never_projection_aliases() {
        for sql in [
            "SELECT 1bd",
            "SELECT 3.14Bd",
            "SELECT 1 WHERE 1 > 1234567890123456789.0123456789bd",
            "SELECT 123456789012345678901234567890.123456789bd",
            "SELECT 999999999999999999999999999999999999999BD",
            "SELECT 0.000000000000000000000000000000000000001bd",
        ] {
            assert!(parse(sql).is_err(), "{sql}");
        }
        let parsed = parse("SELECT 123.4500BD, -2BD, .001BD, 9223372036854775808").unwrap();
        assert!(
            matches!(&parsed[0],Statement::Constants(values) if values[0].0==Value::Decimal(Decimal{unscaled:12345,scale:2}) && values[1].0==Value::Decimal(Decimal{unscaled:-2,scale:0}) && values[2].0==Value::Decimal(Decimal{unscaled:1,scale:3}) && values[3].0==Value::Decimal(Decimal{unscaled:9223372036854775808,scale:0}))
        );
    }
    #[test]
    fn compound_queries_windows_and_resource_boundaries() {
        assert!(matches!(&parse("WITH x AS (SELECT 1 AS id UNION ALL SELECT 2) SELECT ROW_NUMBER() OVER(PARTITION BY id ORDER BY id DESC NULLS LAST) AS rn FROM x").unwrap()[0], Statement::With { .. }));
        for sql in [
            "WITH RECURSIVE x AS (SELECT 1) SELECT * FROM x",
            "WITH x AS (SELECT 1), x AS (SELECT 2) SELECT * FROM x",
            "SELECT ROW_NUMBER(1) OVER ()",
            "SELECT RANK() OVER (ORDER BY id ROWS BETWEEN 1 PRECEDING AND CURRENT ROW) FROM t",
            "SELECT 1 UNION INSERT INTO t VALUES (1)",
            "SELECT id FROM t ORDER BY id NULLS MIDDLE",
        ] {
            assert!(parse(sql).is_err(), "{sql}");
        }
        assert!(
            parse(
                &std::iter::repeat_n("SELECT 1", 65)
                    .collect::<Vec<_>>()
                    .join(" UNION ALL ")
            )
            .is_err()
        );
        let mut nested = "SELECT 1 AS id".to_string();
        for _ in 0..9 {
            nested = format!("SELECT * FROM ({nested}) x");
        }
        assert!(parse(&nested).is_err());
    }
    #[test]
    fn malformed_projections_reject_the_entire_script_before_execution() {
        for tail in [
            "SELECT FROM",
            "SELECT WHERE",
            "SELECT 1 + FROM t",
            "SELECT 1, FROM t",
            "SELECT NOT FROM",
        ] {
            assert!(
                parse(&format!("INSERT INTO t VALUES (3); {tail};")).is_err(),
                "{tail}"
            );
        }
        assert!(parse("SELECT `from` FROM t").is_ok());
        assert!(parse("SELECT NOT TRUE, FALSE AND NULL, 1 + 2 = 3").is_ok());
    }
    #[test]
    fn script_handles_quotes_comments_and_qualified_names() {
        let script = "-- begin\n CREATE DATABASE IF NOT EXISTS analytics; USE analytics; CREATE TABLE events (id BIGINT, message STRING); INSERT INTO events VALUES (1, 'it''s; ready'), (2, NULL); SELECT message FROM analytics.events WHERE id >= 1 AND message IS NOT NULL LIMIT 10;";
        let statements = parse(script).unwrap();
        assert_eq!(statements.len(), 5);
        assert!(
            matches!(&statements[3], Statement::Insert { rows, .. } if rows[0][1] == Value::String("it's; ready".into()) && rows[1][1] == Value::Null)
        );
        assert!(
            matches!(&statements[4], Statement::Select { name, predicate: Some(Predicate::And(_, _)), limit: Some(10), .. } if name.database.as_deref() == Some("analytics"))
        );
    }
    #[test]
    fn rejects_unsupported_tails_and_invalid_numbers() {
        for sql in [
            "SELECT * FROM t QUALIFY id = 1",
            "SELECT * FROM t LIMIT -1",
            "INSERT INTO t VALUES (1e999)",
            "CREATE TABLE t ()",
            "SELECT * FROM t WHERE id ! 2",
            "/* incomplete",
            "INSERT INTO t VALUES ('incomplete)",
        ] {
            assert!(parse(sql).is_err(), "{sql}");
        }
    }
    #[test]
    fn predicate_precedence_preserves_parentheses() {
        let statements = parse("SELECT * FROM t WHERE a = 1 OR (b <> 2 AND c IS NULL)").unwrap();
        assert!(
            matches!(&statements[0], Statement::Select { predicate: Some(Predicate::Or(_, right)), .. } if matches!(right.as_ref(), Predicate::And(_, _)))
        );
    }
    #[test]
    fn text_table_partition_and_aggregates() {
        let sql = r"CREATE EXTERNAL TABLE db.logs (id BIGINT, amount DOUBLE) PARTITIONED BY (day STRING) ROW FORMAT DELIMITED FIELDS TERMINATED BY '\t' STORED AS TEXTFILE LOCATION '/tmp/logs' TBLPROPERTIES ('owner'='analytics'); INSERT OVERWRITE TABLE db.logs PARTITION (day='2026-12-17') VALUES (1, 2.5); SHOW PARTITIONS db.logs; SELECT day, COUNT(*) AS total, SUM(amount) AS amount FROM db.logs GROUP BY day ORDER BY total DESC LIMIT 2";
        let statements = parse(sql).unwrap();
        assert!(
            matches!(&statements[0], Statement::CreateTable { external: true, partition_columns, delimiter: Some(delimiter), properties, .. } if partition_columns[0].name == "day" && delimiter == "\t" && properties["owner"] == "analytics")
        );
        assert!(
            matches!(&statements[1], Statement::Insert { overwrite: true, partition, .. } if partition == &vec![("day".into(), Value::String("2026-12-17".into()))])
        );
        assert!(
            matches!(&statements[3], Statement::Select { projections, group_by, order_by, .. } if projections.len() == 3 && group_by == &["day"] && order_by[0].descending)
        );
    }
    #[test]
    fn metadata_changes_and_insert_select() {
        let statements = parse("DROP DATABASE IF EXISTS old RESTRICT; ALTER TABLE logs ADD IF NOT EXISTS PARTITION (day='today') LOCATION '/data/today'; INSERT INTO logs PARTITION (day='tomorrow') SELECT DISTINCT id, message FROM source WHERE id > 0").unwrap();
        assert!(
            matches!(&statements[0], Statement::DropDatabase { if_exists: true, name } if name == "old")
        );
        assert!(
            matches!(&statements[1], Statement::AddPartition { if_not_exists: true, location: Some(location), .. } if location == "/data/today")
        );
        assert!(
            matches!(&statements[2], Statement::InsertSelect { query, .. } if matches!(query.as_ref(), Statement::Select { distinct: true, .. }))
        );
        assert!(parse("DROP DATABASE old CASCADE").is_err());
    }
    #[test]
    fn completeness_uses_tokens_and_limits_nested_predicates() {
        assert!(is_complete("SELECT * FROM t; -- trailing comment"));
        assert!(is_complete(
            "INSERT INTO t VALUES ('semi;colon'); /* done */"
        ));
        assert!(!is_complete("INSERT INTO t VALUES ('semi;colon')"));
        assert!(!is_complete("INSERT INTO t VALUES ('unfinished;"));
        assert!(!is_complete("SELECT * FROM t; /* unfinished"));
        let sql = format!(
            "SELECT * FROM t WHERE {}id=1{}",
            "(".repeat(33),
            ")".repeat(33)
        );
        assert!(parse(&sql).unwrap_err().message.contains("nesting"));
        let sql = format!("SELECT * FROM t WHERE {}", vec!["id=1"; 129].join(" AND "));
        assert!(parse(&sql).unwrap_err().message.contains("128 terms"));
    }
    #[test]
    fn joins_aliases_and_qualified_columns() {
        let statements = parse("SELECT l.*, r.label, SUM(l.amount) AS total FROM db.left_table AS l LEFT OUTER JOIN right_table r ON l.id = r.id WHERE r.label IS NOT NULL GROUP BY l.id, r.label ORDER BY l.id DESC LIMIT 3").unwrap();
        let Statement::Select {
            alias,
            join: Some(join),
            projections,
            group_by,
            order_by,
            predicate,
            ..
        } = &statements[0]
        else {
            panic!("expected join query");
        };
        assert_eq!(alias.as_deref(), Some("l"));
        assert!(join.left);
        assert_eq!(join.alias.as_deref(), Some("r"));
        assert_eq!(
            (&join.first, &join.second),
            (&"l.id".to_owned(), &"r.id".to_owned())
        );
        assert_eq!(
            projections[0].expression,
            Expression::QualifiedWildcard("l".into())
        );
        assert!(
            matches!(&projections[2].expression, Expression::Aggregate { column: Some(column), .. } if column == "l.amount")
        );
        assert_eq!(group_by, &["l.id", "r.label"]);
        assert_eq!(order_by[0].column, "l.id");
        assert!(matches!(predicate, Some(Predicate::IsNull { column, .. }) if column == "r.label"));
        for modifier in ["JOIN", "INNER JOIN", "LEFT JOIN"] {
            assert!(parse(&format!("SELECT a.id FROM a {modifier} b ON a.id=b.id")).is_ok());
        }
        assert!(parse("SELECT * FROM a RIGHT JOIN b ON a.id=b.id").is_err());
        assert!(parse("SELECT * FROM a JOIN b ON a.id>b.id").is_err());
        assert!(parse("SELECT * FROM a JOIN b ON a.id=b.id JOIN c ON a.id=c.id").is_err());
    }
    #[test]
    fn constant_results_octal_escapes_and_duplicate_clauses() {
        let statements = parse("SELECT 1, 'hi' AS label, NULL, true AS enabled").unwrap();
        assert_eq!(
            statements,
            vec![Statement::Constants(vec![
                (Value::Integer(1), None),
                (Value::String("hi".into()), Some("label".into())),
                (Value::Null, None),
                (Value::Boolean(true), Some("enabled".into()))
            ])]
        );
        let statements =
            parse(r"CREATE TABLE t (s STRING) ROW FORMAT DELIMITED FIELDS TERMINATED BY '\001'")
                .unwrap();
        assert!(
            matches!(&statements[0], Statement::CreateTable { delimiter: Some(value), .. } if value == "\u{0001}")
        );
        for clause in [
            "LOCATION '/data'",
            "PARTITIONED BY (day STRING)",
            "ROW FORMAT DELIMITED FIELDS TERMINATED BY '\\t'",
            "STORED AS TEXTFILE",
            "TBLPROPERTIES ('k'='v')",
        ] {
            assert!(
                parse(&format!("CREATE TABLE t (id INT) {clause} {clause}")).is_err(),
                "duplicate {clause}"
            );
        }
    }
}
