//! Hive 4.2.1 TCLIService handler for binary Thrift connections.
//!
//! Field numbers follow service-rpc/if/TCLIService.thrift at rel/release-4.2.1.
use anyhow::{Context, Result, bail, ensure};
use hive_exec::Session;
use hive_metastore::DataType;
use hive_sql::Value as SqlValue;
use hive_thrift::{Fields, Value};
use std::{
    collections::BTreeMap,
    fmt,
    path::PathBuf,
    sync::{Arc, Mutex},
};

mod async_ops;
mod metadata;

const MAX_SESSIONS: usize = 16;
const MAX_OPERATIONS: usize = 64;
const MAX_ROWS: usize = 100_000;
const MAX_OPERATION_BYTES: usize = 4 * 1024 * 1024;
const MAX_CONNECTION_BYTES: usize = 64 * 1024 * 1024;
const MAX_FETCH_ROWS: usize = 10_000;
const MAX_FETCH_CELLS: usize = 16_000;
const MAX_STATEMENT_BYTES: usize = 1024 * 1024;

struct SessionState {
    engine: Arc<Mutex<Session>>,
    protocol: i32,
}

struct Operation {
    owner: Vec<u8>,
    names: Vec<String>,
    types: Vec<DataType>,
    rows: Vec<Vec<SqlValue>>,
    cursor: usize,
    bytes: usize,
    has_result: bool,
    protocol: i32,
    state: i32,
    error: Option<String>,
    error_sqlstate: &'static str,
    started: i64,
    completed: i64,
}

pub struct Server {
    warehouse: PathBuf,
    metastore: PathBuf,
    user: String,
    sessions: BTreeMap<Vec<u8>, SessionState>,
    operations: BTreeMap<Vec<u8>, Operation>,
    workers: BTreeMap<Vec<u8>, async_ops::Worker>,
    query_timeout: u64,
}

#[derive(Debug)]
struct InvalidHandle;
impl fmt::Display for InvalidHandle {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        formatter.write_str("invalid or closed handle")
    }
}
impl std::error::Error for InvalidHandle {}

impl Server {
    pub fn new(warehouse: PathBuf, metastore: PathBuf, user: String) -> Self {
        Self {
            warehouse,
            metastore,
            user,
            sessions: BTreeMap::new(),
            operations: BTreeMap::new(),
            workers: BTreeMap::new(),
            query_timeout: 300,
        }
    }

    /// Maximum statement lifetime in seconds. Zero is clamped to one second.
    /// A client may shorten this limit, but cannot disable or extend it.
    pub fn with_query_timeout(mut self, seconds: u64) -> Self {
        self.query_timeout = seconds.max(1);
        self
    }

    /// Return a generated-service result struct containing its success field 0.
    pub fn dispatch(&mut self, method: &str, args: &Fields) -> Result<Fields> {
        self.reap();
        let outcome = self.call(method, args);
        let response = match outcome {
            Ok(response) => response,
            Err(error) => {
                let code = if error.downcast_ref::<InvalidHandle>().is_some() {
                    4
                } else {
                    3
                };
                let mut response = response();
                let mut failure = status(code, Some(&format!("{error:#}")));
                failure.insert(3, Value::string(sql_error_state(&error)));
                response.insert(1, Value::Struct(failure));
                if method == "OpenSession" {
                    response.insert(2, Value::I32(10));
                }
                response
            }
        };
        Ok(fields([(0, Value::Struct(response))]))
    }

    fn call(&mut self, method: &str, args: &Fields) -> Result<Fields> {
        let request = required(args, 1)?.fields()?;
        match method {
            "OpenSession" => self.open(request),
            "CloseSession" => {
                let key = handle_key(required(request, 1)?)?;
                self.sessions.remove(&key).ok_or(InvalidHandle)?;
                for worker in self.workers.values().filter(|worker| worker.owner == key) {
                    worker.control.cancel();
                }
                self.operations
                    .retain(|_, operation| operation.owner != key);
                Ok(response())
            }
            "ExecuteStatement" => self.execute(request),
            "GetCatalogs" | "GetSchemas" | "GetTables" | "GetColumns" | "GetTableTypes"
            | "GetTypeInfo" => self.metadata(method, request),
            "GetOperationStatus" => self.operation_status(request),
            "GetResultSetMetadata" => {
                let operation = self.operation(request)?;
                operation.ensure_ready()?;
                ensure!(operation.has_result, "operation has no result set");
                let columns = operation
                    .names
                    .iter()
                    .zip(&operation.types)
                    .enumerate()
                    .map(|(index, (name, kind))| {
                        let description = type_descriptor(kind);
                        Value::Struct(fields([
                            (1, Value::string(name)),
                            (2, description),
                            (3, Value::I32((index + 1) as i32)),
                        ]))
                    })
                    .collect();
                let mut response = response();
                response.insert(2, Value::Struct(fields([(1, Value::List(12, columns))])));
                Ok(response)
            }
            "FetchResults" => self.fetch(request),
            "CloseOperation" => {
                let key = handle_key(required(request, 1)?)?;
                self.operations.remove(&key).ok_or(InvalidHandle)?;
                if let Some(worker) = self.workers.get(&key) {
                    worker.control.cancel();
                }
                Ok(response())
            }
            "CancelOperation" => {
                self.cancel(request)?;
                Ok(response())
            }
            "GetInfo" => {
                self.session(request)?;
                let info = required(request, 2)?.as_i32()?;
                let value = match info {
                    2 | 13 => "hive-rust",
                    17 => "Apache Hive",
                    18 => "4.2.1",
                    29 => "`",
                    _ => bail!("unsupported information type {info}"),
                };
                let mut response = response();
                response.insert(2, Value::Struct(fields([(1, Value::string(value))])));
                Ok(response)
            }
            "SetClientInfo" => {
                self.session(request)?;
                Ok(response())
            }
            _ => bail!("unsupported TCLIService method {method}"),
        }
    }

    pub fn active_database(&self, request: &Fields) -> Result<String> {
        let state = self.session(request)?;
        let engine = state
            .engine
            .try_lock()
            .map_err(|_| anyhow::anyhow!("session is busy"))?;
        Ok(engine.database().to_owned())
    }
    fn session(&self, request: &Fields) -> Result<&SessionState> {
        let key = handle_key(required(request, 1)?)?;
        self.sessions.get(&key).ok_or_else(|| InvalidHandle.into())
    }

    fn operation(&self, request: &Fields) -> Result<&Operation> {
        let key = handle_key(required(request, 1)?)?;
        self.operations
            .get(&key)
            .ok_or_else(|| InvalidHandle.into())
    }

    fn open(&mut self, request: &Fields) -> Result<Fields> {
        ensure!(
            self.sessions.len() < MAX_SESSIONS,
            "connection session limit exceeded"
        );
        let requested = required(request, 1)?.as_i32()?;
        ensure!(requested >= 0, "invalid client protocol version");
        let protocol = requested.min(10);
        let user = match request.get(&2) {
            Some(value) => value.as_str()?.to_owned(),
            None => self.user.clone(),
        };
        ensure!(
            !user.trim().is_empty() && user.len() <= 256,
            "invalid session user name"
        );
        // Transport usernames are informational in this unauthenticated endpoint.
        let mut engine = Session::new(
            self.warehouse.clone(),
            self.metastore.clone(),
            self.user.clone(),
        );
        if self.workers.is_empty() {
            engine.use_database("default")?;
        }
        if let Some(configuration) = request.get(&4) {
            match configuration {
                Value::Map(11, 11, pairs) => {
                    for (key, value) in pairs {
                        ensure!(
                            self.workers.is_empty(),
                            "session configuration unavailable while queries run"
                        );
                        let key = key.as_str()?;
                        let value = value.as_str()?;
                        ensure!(
                            key == "use:database",
                            "unsupported session configuration {key}"
                        );
                        engine.use_database(value)?;
                    }
                }
                _ => bail!("configuration must be a string map"),
            }
        }
        let key = random_key()?;
        let handle = session_handle(&key);
        self.sessions.insert(
            key,
            SessionState {
                engine: Arc::new(Mutex::new(engine)),
                protocol,
            },
        );
        let mut response = response();
        response.insert(2, Value::I32(protocol));
        response.insert(3, handle);
        response.insert(4, Value::Map(11, 11, vec![]));
        Ok(response)
    }

    fn metadata(&mut self, method: &str, request: &Fields) -> Result<Fields> {
        let session = self.session(request)?;
        ensure!(
            self.workers.is_empty(),
            "metadata unavailable while queries run"
        );
        let protocol = session.protocol;
        let owner = handle_key(required(request, 1)?)?;
        ensure!(
            self.operations.len() < MAX_OPERATIONS,
            "connection operation limit exceeded"
        );
        let available = MAX_CONNECTION_BYTES.saturating_sub(self.memory_used());
        let result = metadata::build(method, request, &self.warehouse, &self.metastore, available)?;
        let key = random_key()?;
        let handle = Value::Struct(fields([
            (1, identifier(&key)),
            (2, Value::I32(result.kind)),
            (3, Value::Bool(true)),
        ]));
        self.operations.insert(
            key,
            Operation {
                owner,
                names: result.names,
                types: result.types,
                rows: result.rows,
                cursor: 0,
                bytes: result.bytes,
                has_result: true,
                protocol,
                state: 2,
                error: None,
                error_sqlstate: "HY000",
                started: async_ops::now(),
                completed: async_ops::now(),
            },
        );
        let mut response = response();
        response.insert(2, handle);
        Ok(response)
    }

    fn fetch(&mut self, request: &Fields) -> Result<Fields> {
        let key = handle_key(required(request, 1)?)?;
        let operation = self.operations.get_mut(&key).ok_or(InvalidHandle)?;
        operation.ensure_ready()?;
        ensure!(operation.has_result, "operation has no result set");
        let orientation = required(request, 2)?.as_i32()?;
        ensure!(
            matches!(orientation, 0 | 4),
            "only FETCH_NEXT and FETCH_FIRST are supported"
        );
        let max_rows = required(request, 3)?.as_i64()?;
        ensure!(max_rows >= 0, "maxRows must be nonnegative");
        if let Some(fetch_type) = request.get(&4) {
            match fetch_type {
                Value::I16(0) => {}
                Value::I16(1) => return Ok(empty_logs()),
                _ => bail!("invalid fetch type"),
            }
        }
        ensure!(max_rows > 0, "maxRows must be positive");
        ensure!(
            operation.types.len() <= MAX_FETCH_CELLS,
            "result exceeds {MAX_FETCH_CELLS} columns"
        );
        let start = if orientation == 4 {
            0
        } else {
            operation.cursor
        };
        let count = usize::try_from(max_rows)
            .unwrap_or(usize::MAX)
            .min(MAX_FETCH_ROWS)
            .min(MAX_FETCH_CELLS / operation.types.len().max(1));
        let end = start.saturating_add(count).min(operation.rows.len());
        let slice = &operation.rows[start..end];
        let mut rowset = fields([(1, Value::I64(start as i64)), (2, Value::List(12, vec![]))]);
        if operation.protocol >= 5 {
            let columns = operation
                .types
                .iter()
                .enumerate()
                .map(|(index, kind)| column_values(slice, index, kind))
                .collect::<Result<Vec<_>>>()?;
            rowset.insert(3, Value::List(12, columns));
        } else {
            let rows = slice
                .iter()
                .map(|row| {
                    let values = row
                        .iter()
                        .zip(&operation.types)
                        .map(|(value, kind)| row_value(value, kind))
                        .collect::<Result<Vec<_>>>()?;
                    Ok(Value::Struct(fields([(1, Value::List(12, values))])))
                })
                .collect::<Result<Vec<_>>>()?;
            rowset.insert(2, Value::List(12, rows));
        }
        operation.cursor = end;
        let mut response = response();
        response.insert(2, Value::Bool(end < operation.rows.len()));
        response.insert(3, Value::Struct(rowset));
        Ok(response)
    }
}

fn metadata_bytes(names: &[String]) -> Result<usize> {
    ensure!(
        names.len() <= MAX_FETCH_CELLS,
        "result exceeds {MAX_FETCH_CELLS} columns"
    );
    names.iter().try_fold(0usize, |bytes, name| {
        bytes
            .checked_add(name.len())
            .and_then(|bytes| {
                bytes.checked_add(std::mem::size_of::<String>() + std::mem::size_of::<DataType>())
            })
            .context("result metadata byte count overflow")
    })
}

fn fields<const N: usize>(entries: [(i16, Value); N]) -> Fields {
    entries.into_iter().collect()
}
fn required(fields: &Fields, id: i16) -> Result<&Value> {
    fields
        .get(&id)
        .with_context(|| format!("missing required field {id}"))
}
fn status(code: i32, message: Option<&str>) -> Fields {
    let mut status = fields([(1, Value::I32(code))]);
    if let Some(message) = message {
        status.insert(3, Value::string("HY000"));
        status.insert(4, Value::I32(1));
        status.insert(5, Value::string(message));
    }
    status
}

/// Hive reports syntax and name-resolution failures as 42000. Execution errors
/// remain HY000. Inspect the typed parse error or the leaf engine diagnostic,
/// never SQL statement text or an enclosing I/O/context message.
fn sql_error_state(error: &anyhow::Error) -> &'static str {
    if error.downcast_ref::<std::io::Error>().is_some() {
        return "HY000";
    }
    if error.downcast_ref::<hive_sql::ParseError>().is_some() {
        return "42000";
    }
    let diagnostic = error.root_cause().to_string();
    if diagnostic.starts_with("unknown column ")
        || diagnostic.starts_with("unsupported scalar function ")
    {
        "42000"
    } else {
        "HY000"
    }
}
fn response() -> Fields {
    fields([(1, Value::Struct(status(0, None)))])
}
fn random_key() -> Result<Vec<u8>> {
    let mut bytes = vec![0; 32];
    getrandom::fill(&mut bytes)
        .map_err(|error| anyhow::anyhow!("handle randomness unavailable: {error}"))?;
    Ok(bytes)
}
fn identifier(key: &[u8]) -> Value {
    Value::Struct(fields([
        (1, Value::Binary(key[..16].to_vec())),
        (2, Value::Binary(key[16..].to_vec())),
    ]))
}
fn session_handle(key: &[u8]) -> Value {
    Value::Struct(fields([(1, identifier(key))]))
}
fn operation_handle(key: &[u8], has_result: bool) -> Value {
    Value::Struct(fields([
        (1, identifier(key)),
        (2, Value::I32(0)),
        (3, Value::Bool(has_result)),
    ]))
}
fn handle_key(value: &Value) -> Result<Vec<u8>> {
    let handle = value.fields()?;
    let id = required(handle, 1)?.fields()?;
    let guid = required(id, 1)?.as_binary()?;
    let secret = required(id, 2)?.as_binary()?;
    ensure!(guid.len() == 16 && secret.len() == 16, InvalidHandle);
    Ok([guid, secret].concat())
}
fn type_descriptor(kind: &DataType) -> Value {
    fn append(kind: &DataType, entries: &mut Vec<Value>) -> i32 {
        let index = entries.len() as i32;
        entries.push(Value::Struct(Fields::new()));
        let entry = match kind {
            DataType::Array(element) => fields([(
                2,
                Value::Struct(fields([(1, Value::I32(append(element, entries)))])),
            )]),
            DataType::Map(key, value) => {
                let key = append(key, entries);
                let value = append(value, entries);
                fields([(
                    3,
                    Value::Struct(fields([(1, Value::I32(key)), (2, Value::I32(value))])),
                )])
            }
            DataType::Struct(members) => {
                let pointers = members
                    .iter()
                    .map(|(name, ty)| (Value::string(name), Value::I32(append(ty, entries))))
                    .collect();
                fields([(4, Value::Struct(fields([(1, Value::Map(11, 8, pointers))])))])
            }
            _ => {
                let mut primitive = fields([(1, Value::I32(type_id(kind)))]);
                if let DataType::Decimal { precision, scale } = kind {
                    let qualifiers = [("precision", *precision), ("scale", *scale)]
                        .into_iter()
                        .map(|(name, value)| {
                            (
                                Value::string(name),
                                Value::Struct(fields([(1, Value::I32(i32::from(value)))])),
                            )
                        })
                        .collect();
                    primitive.insert(
                        2,
                        Value::Struct(fields([(1, Value::Map(11, 12, qualifiers))])),
                    );
                }
                fields([(1, Value::Struct(primitive))])
            }
        };
        entries[index as usize] = Value::Struct(entry);
        index
    }
    let mut entries = Vec::new();
    append(kind, &mut entries);
    Value::Struct(fields([(1, Value::List(12, entries))]))
}

fn type_id(kind: &DataType) -> i32 {
    match kind {
        DataType::Null => 16,
        DataType::Boolean => 0,
        DataType::TinyInt => 1,
        DataType::SmallInt => 2,
        DataType::Int => 3,
        DataType::BigInt => 4,
        DataType::Float => 5,
        DataType::Double => 6,
        DataType::String => 7,
        DataType::Timestamp => 8,
        DataType::Array(_) => 10,
        DataType::Map(_, _) => 11,
        DataType::Struct(_) => 12,
        DataType::Decimal { .. } => 15,
        DataType::Date => 17,
    }
}
fn column_type(kind: &DataType) -> (i16, i8) {
    match kind {
        DataType::Null => (7, 11),
        DataType::Boolean => (1, 2),
        DataType::TinyInt => (2, 3),
        DataType::SmallInt => (3, 6),
        DataType::Int => (4, 8),
        DataType::BigInt => (5, 10),
        DataType::Float | DataType::Double => (6, 4),
        DataType::String
        | DataType::Decimal { .. }
        | DataType::Date
        | DataType::Timestamp
        | DataType::Array(_)
        | DataType::Map(_, _)
        | DataType::Struct(_) => (7, 11),
    }
}
fn scalar(value: &SqlValue, kind: &DataType) -> Result<Value> {
    let integer = match value {
        SqlValue::Integer(value) => *value,
        SqlValue::Null => 0,
        _ => 0,
    };
    Ok(match (kind, value) {
        (DataType::Null, SqlValue::Null) => Value::string(""),
        (DataType::Boolean, SqlValue::Boolean(value)) => Value::Bool(*value),
        (DataType::Boolean, SqlValue::Null) => Value::Bool(false),
        (DataType::TinyInt, SqlValue::Integer(_) | SqlValue::Null) => {
            Value::Byte(integer.try_into()?)
        }
        (DataType::SmallInt, SqlValue::Integer(_) | SqlValue::Null) => {
            Value::I16(integer.try_into()?)
        }
        (DataType::Int, SqlValue::Integer(_) | SqlValue::Null) => Value::I32(integer.try_into()?),
        (DataType::BigInt, SqlValue::Integer(_) | SqlValue::Null) => Value::I64(integer),
        (DataType::Float | DataType::Double, SqlValue::Float(value)) => Value::Double(*value),
        (DataType::Float | DataType::Double, SqlValue::Integer(value)) => {
            Value::Double(*value as f64)
        }
        (DataType::Float | DataType::Double, SqlValue::Null) => Value::Double(0.0),
        (DataType::String, SqlValue::String(value)) => Value::string(value),
        (DataType::String, SqlValue::Null) => Value::string(""),
        (DataType::Decimal { .. }, SqlValue::Decimal(_))
        | (DataType::Date, SqlValue::Date(_))
        | (DataType::Timestamp, SqlValue::Timestamp(_))
        | (DataType::Array(_), SqlValue::Array(_))
        | (DataType::Map(_, _), SqlValue::Map(_))
        | (DataType::Struct(_), SqlValue::Struct(_)) => Value::string(value.to_string()),
        (
            DataType::Decimal { .. }
            | DataType::Date
            | DataType::Timestamp
            | DataType::Array(_)
            | DataType::Map(_, _)
            | DataType::Struct(_),
            SqlValue::Null,
        ) => Value::string(""),
        _ => bail!("result value does not match its declared type"),
    })
}
fn row_value(value: &SqlValue, kind: &DataType) -> Result<Value> {
    let (field, _) = column_type(kind);
    let inner = if matches!(value, SqlValue::Null) {
        Fields::new()
    } else {
        fields([(1, scalar(value, kind)?)])
    };
    Ok(Value::Struct(fields([(field, Value::Struct(inner))])))
}
fn column_values(rows: &[Vec<SqlValue>], index: usize, kind: &DataType) -> Result<Value> {
    let (field, element_type) = column_type(kind);
    let mut nulls = vec![0u8; rows.len().div_ceil(8)];
    let values = rows
        .iter()
        .enumerate()
        .map(|(row_index, row)| {
            let value = &row[index];
            if matches!(value, SqlValue::Null) {
                nulls[row_index / 8] |= 1 << (row_index % 8);
            }
            scalar(value, kind)
        })
        .collect::<Result<Vec<_>>>()?;
    Ok(Value::Struct(fields([(
        field,
        Value::Struct(fields([
            (1, Value::List(element_type, values)),
            (2, Value::Binary(nulls)),
        ])),
    )])))
}
fn empty_logs() -> Fields {
    let mut response = response();
    let column = Value::Struct(fields([(
        7,
        Value::Struct(fields([
            (1, Value::List(11, vec![])),
            (2, Value::Binary(vec![])),
        ])),
    )]));
    response.insert(2, Value::Bool(false));
    response.insert(
        3,
        Value::Struct(fields([
            (1, Value::I64(0)),
            (2, Value::List(12, vec![])),
            (3, Value::List(12, vec![column])),
        ])),
    );
    response
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn sqlstate_syntax_and_name_errors_match_hive_without_reclassifying_runtime_errors() {
        let directory = tempfile::tempdir().unwrap();
        let mut server = Server::new(
            directory.path().join("warehouse"),
            directory.path().join("catalog.json"),
            "service".into(),
        );
        let session = open_session(&mut server, 10);
        execute_statement(
            &mut server,
            &session,
            "CREATE TABLE state_probe (present INT)",
        );
        for sql in [
            "SELECT 2 *",
            "SELECT (",
            "SELECT missing_a FROM state_probe",
            "SELECT another_missing_b FROM state_probe",
            "SELECT nonexistent_alpha(2)",
            "SELECT nonexistent_beta('value')",
        ] {
            let result = request(
                &mut server,
                "ExecuteStatement",
                fields([(1, session.clone()), (2, Value::string(sql))]),
            );
            let failure = result[&1].fields().unwrap();
            assert_eq!(failure[&1], Value::I32(3), "{sql}: {result:?}");
            assert_eq!(failure[&3], Value::string("42000"), "{sql}: {result:?}");
        }
        let result = request(
            &mut server,
            "ExecuteStatement",
            fields([
                (1, session),
                (2, Value::string("SELECT * FROM never_created_table")),
            ]),
        );
        assert_eq!(result[&1].fields().unwrap()[&3], Value::string("HY000"));
    }

    #[test]
    fn sqlstate_runtime_and_io_context_are_not_compile_errors() {
        let runtime =
            anyhow::anyhow!("numeric overflow").context("unknown column misleading_context");
        assert_eq!(sql_error_state(&runtime), "HY000");
        let io = anyhow::Error::new(std::io::Error::other("unknown column io_diagnostic"));
        assert_eq!(sql_error_state(&io), "HY000");
        assert_eq!(
            sql_error_state(&anyhow::anyhow!("execution worker panicked")),
            "HY000"
        );
        let binding = anyhow::anyhow!("unknown column arbitrary_identifier").context("statement 9");
        assert_eq!(sql_error_state(&binding), "42000");
    }

    fn request(server: &mut Server, method: &str, request: Fields) -> Fields {
        server
            .dispatch(method, &fields([(1, Value::Struct(request))]))
            .unwrap()[&0]
            .fields()
            .unwrap()
            .clone()
    }

    fn open_session(server: &mut Server, protocol: i32) -> Value {
        request(server, "OpenSession", fields([(1, Value::I32(protocol))]))[&3].clone()
    }

    fn execute_statement(server: &mut Server, session: &Value, sql: &str) -> Value {
        let response = request(
            server,
            "ExecuteStatement",
            fields([(1, session.clone()), (2, Value::string(sql))]),
        );
        assert_eq!(
            response[&1].fields().unwrap()[&1],
            Value::I32(0),
            "{response:?}"
        );
        response[&2].clone()
    }

    fn result_server(
        protocol: i32,
        types: Vec<DataType>,
        rows: Vec<Vec<SqlValue>>,
    ) -> (Server, Value) {
        let mut server = Server::new("warehouse".into(), "catalog.json".into(), "service".into());
        let key = vec![42; 32];
        let handle = operation_handle(&key, true);
        server.operations.insert(
            key,
            Operation {
                owner: vec![7; 32],
                names: (0..types.len()).map(|index| format!("c{index}")).collect(),
                types,
                rows,
                cursor: 0,
                bytes: 0,
                has_result: true,
                protocol,
                state: 2,
                error: None,
                error_sqlstate: "HY000",
                started: 0,
                completed: 0,
            },
        );
        (server, handle)
    }

    fn fetch_result(
        server: &mut Server,
        operation: &Value,
        orientation: i32,
        max_rows: i64,
    ) -> Fields {
        request(
            server,
            "FetchResults",
            fields([
                (1, operation.clone()),
                (2, Value::I32(orientation)),
                (3, Value::I64(max_rows)),
            ]),
        )
    }

    fn fetched_row_count(response: &Fields) -> usize {
        let rowset = response[&3].fields().unwrap();
        if let Some(Value::List(12, columns)) = rowset.get(&3) {
            let column = columns[0]
                .fields()
                .unwrap()
                .values()
                .next()
                .unwrap()
                .fields()
                .unwrap();
            let Value::List(_, values) = &column[&1] else {
                panic!("column values")
            };
            values.len()
        } else {
            let Value::List(12, rows) = &rowset[&2] else {
                panic!("row values")
            };
            rows.len()
        }
    }

    #[test]
    fn fetch_pages_exhaust_then_rewind_in_both_protocols() {
        for protocol in [4, 5] {
            let (mut server, operation) = result_server(
                protocol,
                vec![DataType::Int],
                vec![
                    vec![SqlValue::Integer(1)],
                    vec![SqlValue::Integer(2)],
                    vec![SqlValue::Integer(3)],
                ],
            );
            for (offset, count, more) in [(0, 2, true), (2, 1, false), (3, 0, false), (3, 0, false)]
            {
                let response = fetch_result(&mut server, &operation, 0, 2);
                assert_eq!(response[&1].fields().unwrap()[&1], Value::I32(0));
                assert_eq!(response[&3].fields().unwrap()[&1], Value::I64(offset));
                assert_eq!(fetched_row_count(&response), count);
                assert_eq!(response[&2], Value::Bool(more));
            }
            let zero = fetch_result(&mut server, &operation, 4, 0);
            assert_eq!(zero[&1].fields().unwrap()[&1], Value::I32(3));
            let exhausted = fetch_result(&mut server, &operation, 0, 2);
            assert_eq!(exhausted[&3].fields().unwrap()[&1], Value::I64(3));
            let first = fetch_result(&mut server, &operation, 4, 2);
            assert_eq!(first[&3].fields().unwrap()[&1], Value::I64(0));
            assert_eq!(fetched_row_count(&first), 2);
            assert_eq!(first[&2], Value::Bool(true));
        }
    }

    #[test]
    fn empty_result_pages_have_no_more_rows() {
        for protocol in [4, 5] {
            let (mut server, operation) = result_server(protocol, vec![DataType::Int], vec![]);
            for orientation in [0, 4, 0] {
                let response = fetch_result(&mut server, &operation, orientation, i64::MAX);
                assert_eq!(response[&1].fields().unwrap()[&1], Value::I32(0));
                assert_eq!(response[&2], Value::Bool(false));
                assert_eq!(response[&3].fields().unwrap()[&1], Value::I64(0));
                assert_eq!(fetched_row_count(&response), 0);
            }
        }
    }

    #[test]
    fn wide_results_advance_and_overwide_metadata_is_rejected() {
        let width = MAX_FETCH_CELLS / 2 + 1;
        let (mut server, operation) = result_server(
            5,
            vec![DataType::Int; width],
            vec![
                vec![SqlValue::Integer(1); width],
                vec![SqlValue::Integer(2); width],
            ],
        );
        let first = fetch_result(&mut server, &operation, 0, i64::MAX);
        assert_eq!(fetched_row_count(&first), 1);
        assert_eq!(first[&2], Value::Bool(true));
        drop(first);
        let second = fetch_result(&mut server, &operation, 0, i64::MAX);
        assert_eq!(fetched_row_count(&second), 1);
        assert_eq!(second[&2], Value::Bool(false));
        assert_eq!(second[&3].fields().unwrap()[&1], Value::I64(1));
        drop(second);

        let names = vec!["column".to_owned(); MAX_FETCH_CELLS + 1];
        assert!(metadata_bytes(&names).is_err());
        let (mut server, operation) = result_server(5, vec![DataType::Int; names.len()], vec![]);
        let response = fetch_result(&mut server, &operation, 0, 1);
        assert_eq!(response[&1].fields().unwrap()[&1], Value::I32(3));
        assert!(!response.contains_key(&3));
    }

    #[test]
    fn failed_rewind_does_not_change_the_fetch_cursor() {
        let (mut server, operation) = result_server(
            5,
            vec![DataType::Int],
            vec![
                vec![SqlValue::Integer(1)],
                vec![SqlValue::String("invalid".into())],
            ],
        );
        fetch_result(&mut server, &operation, 0, 1);
        let failed = fetch_result(&mut server, &operation, 4, 2);
        assert_eq!(failed[&1].fields().unwrap()[&1], Value::I32(3));
        assert_eq!(
            server.operations[&handle_key(&operation).unwrap()].cursor,
            1
        );
    }

    #[test]
    fn typed_columns_null_bitmap_fetch_and_handle_isolation() {
        let dir = tempfile::tempdir().unwrap();
        let mut server = Server::new(
            dir.path().join("warehouse"),
            dir.path().join("catalog.json"),
            "service".into(),
        );
        let session = open_session(&mut server, 5);
        execute_statement(
            &mut server,
            &session,
            "CREATE TABLE typed (id INT, active BOOLEAN, label STRING)",
        );
        execute_statement(
            &mut server,
            &session,
            "INSERT INTO typed VALUES (1, true, 'first'), (NULL, NULL, NULL), (3, false, 'last')",
        );
        let operation = execute_statement(&mut server, &session, "SELECT * FROM typed");
        let metadata = request(
            &mut server,
            "GetResultSetMetadata",
            fields([(1, operation.clone())]),
        );
        let Value::List(12, descriptions) = &metadata[&2].fields().unwrap()[&1] else {
            panic!("schema list");
        };
        assert_eq!(descriptions.len(), 3);
        let first = descriptions[0].fields().unwrap();
        let Value::List(12, types) = &first[&2].fields().unwrap()[&1] else {
            panic!("type list");
        };
        assert_eq!(
            types[0].fields().unwrap()[&1].fields().unwrap()[&1],
            Value::I32(3)
        );
        let fetch = fields([
            (1, operation.clone()),
            (2, Value::I32(0)),
            (3, Value::I64(2)),
        ]);
        let response = request(&mut server, "FetchResults", fetch.clone());
        assert_eq!(response[&2], Value::Bool(true));
        let rowset = response[&3].fields().unwrap();
        let Value::List(12, columns) = &rowset[&3] else {
            panic!("column list");
        };
        let ints = columns[0].fields().unwrap()[&4].fields().unwrap();
        assert_eq!(ints[&1], Value::List(8, vec![Value::I32(1), Value::I32(0)]));
        assert_eq!(ints[&2], Value::Binary(vec![2]));
        let response = request(&mut server, "FetchResults", fetch);
        assert_eq!(response[&2], Value::Bool(false));
        assert_eq!(response[&3].fields().unwrap()[&1], Value::I64(2));
        let mut other = Server::new(
            dir.path().join("warehouse"),
            dir.path().join("catalog.json"),
            "service".into(),
        );
        let response = request(
            &mut other,
            "GetOperationStatus",
            fields([(1, operation.clone())]),
        );
        assert_eq!(response[&1].fields().unwrap()[&1], Value::I32(4));
        request(&mut server, "CloseSession", fields([(1, session)]));
        let response = request(&mut server, "GetOperationStatus", fields([(1, operation)]));
        assert_eq!(response[&1].fields().unwrap()[&1], Value::I32(4));
    }

    #[test]
    fn old_protocol_rows_and_statement_validation() {
        let dir = tempfile::tempdir().unwrap();
        let mut server = Server::new(
            dir.path().join("warehouse"),
            dir.path().join("catalog.json"),
            "service".into(),
        );
        let session = open_session(&mut server, 4);
        execute_statement(&mut server, &session, "CREATE TABLE old (id BIGINT)");
        execute_statement(&mut server, &session, "INSERT INTO old VALUES (NULL), (42)");
        let operation = execute_statement(&mut server, &session, "SELECT * FROM old");
        let response = request(
            &mut server,
            "FetchResults",
            fields([(1, operation), (2, Value::I32(0)), (3, Value::I64(10))]),
        );
        let rowset = response[&3].fields().unwrap();
        assert!(!rowset.contains_key(&3));
        let Value::List(12, rows) = &rowset[&2] else {
            panic!("rows list");
        };
        assert_eq!(rows.len(), 2);
        let response = request(
            &mut server,
            "ExecuteStatement",
            fields([
                (1, session),
                (
                    2,
                    Value::string("CREATE TABLE forbidden (id INT); SELECT * FROM old"),
                ),
            ]),
        );
        assert_eq!(response[&1].fields().unwrap()[&1], Value::I32(3));
    }

    #[test]
    fn extended_type_descriptors_and_exact_string_results() {
        let kind = DataType::Map(
            Box::new(DataType::String),
            Box::new(DataType::Array(Box::new(DataType::Decimal {
                precision: 24,
                scale: 4,
            }))),
        );
        let descriptor = type_descriptor(&kind);
        let Value::List(12, entries) = &descriptor.fields().unwrap()[&1] else {
            panic!("type entries")
        };
        assert_eq!(entries.len(), 4);
        let map = entries[0].fields().unwrap()[&3].fields().unwrap();
        assert_eq!(map[&1], Value::I32(1));
        assert_eq!(map[&2], Value::I32(2));
        assert_eq!(
            entries[2].fields().unwrap()[&2].fields().unwrap()[&1],
            Value::I32(3)
        );
        let decimal = entries[3].fields().unwrap()[&1].fields().unwrap();
        assert_eq!(decimal[&1], Value::I32(15));
        let Value::Map(11, 12, qualifiers) = &decimal[&2].fields().unwrap()[&1] else {
            panic!("decimal qualifiers")
        };
        for (name, expected) in [("precision", 24), ("scale", 4)] {
            let (_, value) = qualifiers
                .iter()
                .find(|(key, _)| *key == Value::string(name))
                .unwrap();
            assert_eq!(value.fields().unwrap()[&1], Value::I32(expected));
        }
        let value =
            SqlValue::Decimal(hive_sql::Decimal::parse("9007199254740993.1250", 24, 4).unwrap());
        assert_eq!(
            scalar(
                &value,
                &DataType::Decimal {
                    precision: 24,
                    scale: 4
                }
            )
            .unwrap(),
            Value::string("9007199254740993.1250")
        );
        assert_eq!(
            scalar(
                &SqlValue::Array(vec![value]),
                &DataType::Array(Box::new(DataType::Decimal {
                    precision: 24,
                    scale: 4
                }))
            )
            .unwrap(),
            Value::string("[9007199254740993.1250]")
        );
    }

    #[test]
    fn hive_null_and_decimal_expression_metadata_matches_421() {
        let dir = tempfile::tempdir().unwrap();
        let mut server = Server::new(
            dir.path().join("warehouse"),
            dir.path().join("catalog.json"),
            "service".into(),
        );
        let session = open_session(&mut server, 5);
        for (sql, expected) in [
            (
                "SELECT NULL, CAST(NULL AS INT), CAST(NULL AS STRING)",
                vec![DataType::Null, DataType::Int, DataType::String],
            ),
            (
                "SELECT 7/2, 1.0/0.0",
                vec![
                    DataType::Double,
                    DataType::Decimal {
                        precision: 7,
                        scale: 6,
                    },
                ],
            ),
            (
                "SELECT COALESCE(NULL,4),COALESCE(NULL,NULL)",
                vec![DataType::Int, DataType::Null],
            ),
            (
                "SELECT ABS(-5),ROUND(2.25,1)",
                vec![
                    DataType::Int,
                    DataType::Decimal {
                        precision: 3,
                        scale: 1,
                    },
                ],
            ),
            (
                "SELECT ROUND(1.2,4),1e0,COALESCE(CAST(NULL AS BIGINT),NULL)",
                vec![
                    DataType::Decimal {
                        precision: 5,
                        scale: 4,
                    },
                    DataType::Double,
                    DataType::BigInt,
                ],
            ),
        ] {
            let operation = execute_statement(&mut server, &session, sql);
            let response = request(
                &mut server,
                "GetResultSetMetadata",
                fields([(1, operation.clone())]),
            );
            let Value::List(12, columns) = &response[&2].fields().unwrap()[&1] else {
                panic!("columns")
            };
            assert_eq!(columns.len(), expected.len(), "{sql}");
            for (column, kind) in columns.iter().zip(expected) {
                assert_eq!(
                    column.fields().unwrap()[&2],
                    type_descriptor(&kind),
                    "{sql}"
                );
            }
            let response = request(
                &mut server,
                "FetchResults",
                fields([(1, operation), (2, Value::I32(0)), (3, Value::I64(10))]),
            );
            assert_eq!(response[&1].fields().unwrap()[&1], Value::I32(0), "{sql}");
        }
        assert_eq!(type_id(&DataType::Null), 16);
        assert_eq!(
            type_id(&DataType::Decimal {
                precision: 3,
                scale: 1
            }),
            15
        );
    }
}
