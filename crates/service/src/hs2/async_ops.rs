//! Bounded worker lifecycle. Only the connection thread mutates handles and cursors.
use super::*;
use hive_exec::control::{self, Control, StopReason, Stopped};
use std::{
    panic::{AssertUnwindSafe, catch_unwind},
    sync::{
        atomic::{AtomicUsize, Ordering},
        mpsc,
    },
    thread::{self, JoinHandle},
    time::{Duration, SystemTime, UNIX_EPOCH},
};

static ACTIVE_WORKERS: AtomicUsize = AtomicUsize::new(0);
const MAX_ACTIVE_WORKERS: usize = 64;

struct Permit;
impl Permit {
    fn acquire() -> Result<Self> {
        let mut count = ACTIVE_WORKERS.load(Ordering::Acquire);
        loop {
            ensure!(
                count < MAX_ACTIVE_WORKERS,
                "server async worker limit exceeded"
            );
            match ACTIVE_WORKERS.compare_exchange_weak(
                count,
                count + 1,
                Ordering::AcqRel,
                Ordering::Acquire,
            ) {
                Ok(_) => break,
                Err(current) => count = current,
            }
        }
        Ok(Self)
    }
}
impl Drop for Permit {
    fn drop(&mut self) {
        ACTIVE_WORKERS.fetch_sub(1, Ordering::AcqRel);
    }
}

pub(super) struct Worker {
    pub owner: Vec<u8>,
    pub control: Control,
    reserved: usize,
    receiver: mpsc::Receiver<Operation>,
    thread: Option<JoinHandle<()>>,
}

pub(super) fn now() -> i64 {
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .unwrap_or_default()
        .as_millis()
        .min(i64::MAX as u128) as i64
}

impl Operation {
    fn empty(owner: Vec<u8>, protocol: i32) -> Self {
        Self {
            owner,
            protocol,
            names: Vec::new(),
            types: Vec::new(),
            rows: Vec::new(),
            cursor: 0,
            bytes: 0,
            has_result: false,
            state: 1,
            error: None,
            error_sqlstate: "HY000",
            started: now(),
            completed: 0,
        }
    }
    pub(super) fn ensure_ready(&self) -> Result<()> {
        ensure!(
            self.state == 2,
            "operation is not finished: {}",
            self.error.as_deref().unwrap_or("still running")
        );
        Ok(())
    }
    fn fail(&mut self, state: i32, message: &str) {
        self.state = state;
        self.error_sqlstate = "HY000";
        self.error = Some(message.chars().take(4096).collect());
        self.completed = now();
        // A partial result is never fetchable after failure/cancellation.
        self.rows = Vec::new();
        self.names = Vec::new();
        self.types = Vec::new();
        self.bytes = 0;
        self.has_result = false;
    }
}

fn stop_state(reason: StopReason) -> i32 {
    match reason {
        StopReason::Cancelled => 3,
        StopReason::TimedOut => 8,
    }
}

fn collect(
    engine: &mut Session,
    sql: &str,
    operation: &mut Operation,
    available: usize,
    control: &Control,
) -> Result<()> {
    control.check()?;
    engine.execute_typed(sql, &mut |names, types, row| {
        control.check()?;
        ensure!(
            names.len() == types.len(),
            "result metadata has inconsistent column types"
        );
        if let Some(row) = row {
            ensure!(
                row.len() == operation.names.len(),
                "result row has inconsistent column count"
            );
            ensure!(
                operation.rows.len() < MAX_ROWS,
                "result exceeds {MAX_ROWS} rows"
            );
            let bytes = std::mem::size_of_val(row)
                + std::mem::size_of::<Vec<SqlValue>>()
                + row.iter().map(SqlValue::heap_bytes).sum::<usize>();
            operation.bytes = operation
                .bytes
                .checked_add(bytes)
                .context("result byte count overflow")?;
            ensure!(
                operation.bytes <= available,
                "result exceeds connection or operation byte limit"
            );
            operation.rows.push(row.to_vec());
        } else {
            ensure!(
                !operation.has_result,
                "multiple result sets are unsupported"
            );
            let bytes = metadata_bytes(names)?;
            ensure!(bytes <= available, "result metadata exceeds byte limit");
            operation.has_result = true;
            operation.names = names.to_vec();
            operation.types = types.to_vec();
            operation.bytes = bytes;
        }
        Ok(())
    })?;
    control.check()?;
    operation.state = 2;
    operation.completed = now();
    Ok(())
}

impl Server {
    pub(super) fn memory_used(&self) -> usize {
        self.operations
            .values()
            .map(|operation| operation.bytes)
            .sum::<usize>()
            + self
                .workers
                .values()
                .map(|worker| worker.reserved)
                .sum::<usize>()
    }

    pub(super) fn reap(&mut self) {
        let mut completed = Vec::new();
        for (key, worker) in &self.workers {
            match worker.receiver.try_recv() {
                Ok(result) => {
                    if let Some(operation) = self.operations.get_mut(key) {
                        if operation.state == 1 {
                            *operation = result;
                        }
                    }
                    completed.push(key.clone());
                }
                Err(mpsc::TryRecvError::Disconnected) => {
                    if let Some(operation) = self.operations.get_mut(key) {
                        if operation.state == 1 {
                            operation.fail(5, "execution worker exited unexpectedly");
                        }
                    }
                    completed.push(key.clone());
                }
                // Only the worker can acknowledge a terminal stop. A stop may race
                // with a successful DML publication; until that is known it is RUNNING.
                Err(mpsc::TryRecvError::Empty) => {}
            }
        }
        for key in completed {
            if let Some(mut worker) = self.workers.remove(&key) {
                if let Some(handle) = worker.thread.take() {
                    let _ = handle.join();
                }
            }
        }
    }

    pub(super) fn operation_status(&self, request: &Fields) -> Result<Fields> {
        let operation = self.operation(request)?;
        let mut response = response();
        response.insert(2, Value::I32(operation.state));
        response.insert(7, Value::I64(operation.started));
        if operation.completed != 0 {
            response.insert(8, Value::I64(operation.completed));
        }
        response.insert(9, Value::Bool(operation.has_result));
        if let Some(error) = &operation.error {
            response.insert(
                3,
                Value::string(if operation.state == 8 {
                    "HYT00"
                } else if operation.state == 3 {
                    "HY008"
                } else {
                    operation.error_sqlstate
                }),
            );
            response.insert(4, Value::I32(1));
            response.insert(5, Value::string(error));
        }
        Ok(response)
    }

    pub(super) fn cancel(&mut self, request: &Fields) -> Result<()> {
        let key = handle_key(required(request, 1)?)?;
        let operation = self.operations.get(&key).ok_or(InvalidHandle)?;
        if let Some(worker) = self.workers.get(&key) {
            if operation.state == 1 {
                worker.control.cancel();
            }
        }
        Ok(())
    }

    pub(super) fn execute(&mut self, request: &Fields) -> Result<Fields> {
        ensure!(
            self.operations.len() < MAX_OPERATIONS,
            "connection operation limit exceeded"
        );
        let owner = handle_key(required(request, 1)?)?;
        let session = self.sessions.get(&owner).ok_or(InvalidHandle)?;
        ensure!(
            !self.workers.values().any(|worker| worker.owner == owner),
            "session has an active query; wait for it to stop before submitting another"
        );
        let sql = required(request, 2)?.as_str()?;
        ensure!(sql.len() <= MAX_STATEMENT_BYTES, "statement exceeds 1 MiB");
        let statements = hive_sql::parse(sql)?;
        ensure!(
            statements.len() == 1,
            "ExecuteStatement requires one SQL statement"
        );
        let asynchronous = match request.get(&4) {
            None | Some(Value::Bool(false)) => false,
            Some(Value::Bool(true)) => true,
            _ => bail!("runAsync must be a boolean"),
        };
        ensure!(
            asynchronous || self.workers.is_empty(),
            "connection has active queries; use runAsync to avoid blocking operation control"
        );
        let timeout = request.get(&5).map(Value::as_i64).transpose()?.unwrap_or(0);
        ensure!(timeout >= 0, "queryTimeout must be nonnegative");
        if let Some(overlay) = request.get(&3) {
            match overlay {
                Value::Map(11, 11, entries) if entries.is_empty() => {}
                _ => bail!("statement configuration overlays are unsupported"),
            }
        }
        let available = MAX_CONNECTION_BYTES
            .saturating_sub(self.memory_used())
            .min(MAX_OPERATION_BYTES);
        ensure!(available > 0, "connection result memory limit exceeded");
        let control = Control::new(Some(self.effective_timeout(timeout)));
        let mut operation = Operation::empty(owner.clone(), session.protocol);
        let key = random_key()?;
        if asynchronous {
            let permit = Permit::acquire()?;
            let engine = Arc::clone(&session.engine);
            let sql = sql.to_owned();
            let worker_control = control.clone();
            let mut result = Operation::empty(owner.clone(), session.protocol);
            operation.has_result = matches!(
                &statements[0],
                hive_sql::Statement::Constants(_)
                    | hive_sql::Statement::Expressions(_)
                    | hive_sql::Statement::Select { .. }
                    | hive_sql::Statement::With { .. }
                    | hive_sql::Statement::Union { .. }
                    | hive_sql::Statement::ShowDatabases
                    | hive_sql::Statement::ShowTables { .. }
                    | hive_sql::Statement::ShowPartitions(_)
                    | hive_sql::Statement::Describe(_)
            );
            let (sender, receiver) = mpsc::sync_channel(1);
            let handle = thread::Builder::new()
                .name("hs2-query".into())
                .spawn(move || {
                    let _permit = permit;
                    let outcome = catch_unwind(AssertUnwindSafe(|| {
                        control::with_control(worker_control.clone(), || {
                            let mut engine = engine.lock().map_err(|_| {
                                anyhow::anyhow!("session execution state is unavailable")
                            })?;
                            collect(&mut engine, &sql, &mut result, available, &worker_control)
                        })
                    }));
                    match outcome {
                        Ok(Ok(())) => {}
                        Ok(Err(error)) => {
                            let state = worker_control
                                .status()
                                .or_else(|| error.downcast_ref::<Stopped>().map(|stop| stop.0))
                                .map(stop_state)
                                .unwrap_or(5);
                            result.fail(state, &format!("{error:#}"));
                            if state == 5 {
                                result.error_sqlstate = sql_error_state(&error);
                            }
                        }
                        Err(_) => result.fail(5, "execution worker panicked"),
                    }
                    let _ = sender.send(result);
                })
                .context("cannot start query worker")?;
            self.workers.insert(
                key.clone(),
                Worker {
                    owner,
                    control,
                    reserved: available,
                    receiver,
                    thread: Some(handle),
                },
            );
        } else {
            let mut engine = session
                .engine
                .lock()
                .map_err(|_| anyhow::anyhow!("session execution state is unavailable"))?;
            control::with_control(control.clone(), || {
                collect(&mut engine, sql, &mut operation, available, &control)
            })?;
        }
        let handle = operation_handle(&key, operation.has_result);
        self.operations.insert(key, operation);
        let mut response = response();
        response.insert(2, handle);
        Ok(response)
    }

    fn effective_timeout(&self, client_seconds: i64) -> Duration {
        Duration::from_secs(if client_seconds > 0 {
            self.query_timeout.min(client_seconds as u64)
        } else {
            self.query_timeout
        })
    }
}

impl Drop for Server {
    fn drop(&mut self) {
        for worker in self.workers.values() {
            worker.control.cancel();
        }
        for worker in self.workers.values_mut() {
            if let Some(handle) = worker.thread.take() {
                let _ = handle.join();
            }
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::time::Instant;

    fn call(server: &mut Server, method: &str, request: Fields) -> Fields {
        server
            .dispatch(method, &fields([(1, Value::Struct(request))]))
            .unwrap()[&0]
            .fields()
            .unwrap()
            .clone()
    }
    fn open(server: &mut Server) -> Value {
        call(server, "OpenSession", fields([(1, Value::I32(10))]))[&3].clone()
    }
    fn submit(server: &mut Server, session: &Value, sql: &str, timeout: i64) -> Fields {
        call(
            server,
            "ExecuteStatement",
            fields([
                (1, session.clone()),
                (2, Value::string(sql)),
                (4, Value::Bool(true)),
                (5, Value::I64(timeout)),
            ]),
        )
    }
    fn drain(server: &mut Server) {
        let deadline = Instant::now() + Duration::from_secs(5);
        while !server.workers.is_empty() {
            server.reap();
            assert!(
                Instant::now() < deadline,
                "worker did not release its reservation"
            );
            thread::sleep(Duration::from_millis(1));
        }
    }

    #[test]
    fn running_cancel_close_and_other_session_do_not_share_mutable_execution_state() {
        let dir = tempfile::tempdir().unwrap();
        let mut server = Server::new(
            dir.path().join("warehouse"),
            dir.path().join("catalog.json"),
            "service".into(),
        );
        let first = open(&mut server);
        let second = open(&mut server);
        let engine = Arc::clone(&server.sessions[&handle_key(&first).unwrap()].engine);
        let held = engine.lock().unwrap();
        let operation = submit(&mut server, &first, "SELECT 1", 0)[&2].clone();
        let key = handle_key(&operation).unwrap();
        assert_eq!(server.operations[&key].state, 1);
        assert_eq!(server.memory_used(), MAX_OPERATION_BYTES);
        let duplicate = submit(&mut server, &first, "SELECT 2", 0);
        assert_eq!(duplicate[&1].fields().unwrap()[&1], Value::I32(3));
        let other = submit(&mut server, &second, "SELECT 3", 0)[&2].clone();
        let other_key = handle_key(&other).unwrap();
        let deadline = Instant::now() + Duration::from_secs(5);
        while server.operations[&other_key].state == 1 {
            server.reap();
            assert!(Instant::now() < deadline);
            thread::sleep(Duration::from_millis(1));
        }
        assert_eq!(server.operations[&other_key].state, 2);
        call(
            &mut server,
            "CancelOperation",
            fields([(1, operation.clone())]),
        );
        assert_eq!(
            server.operations[&key].state, 1,
            "cancellation must await worker acknowledgement"
        );
        assert!(server.operations[&key].ensure_ready().is_err());
        call(&mut server, "CloseOperation", fields([(1, operation)]));
        assert!(!server.operations.contains_key(&key));
        assert!(
            server.memory_used() >= MAX_OPERATION_BYTES,
            "closing a pending worker must retain its memory reservation"
        );
        drop(held);
        drain(&mut server);
        let result = submit(&mut server, &first, "SELECT 4", 0);
        assert!(result.contains_key(&2));
        drain(&mut server);
    }

    #[test]
    fn worker_errors_and_deadlines_are_terminal_and_do_not_expose_partial_rows() {
        let dir = tempfile::tempdir().unwrap();
        let mut server = Server::new(
            dir.path().join("warehouse"),
            dir.path().join("catalog.json"),
            "service".into(),
        );
        let session = open(&mut server);
        let operation = submit(&mut server, &session, "SELECT * FROM missing", 0)[&2].clone();
        drain(&mut server);
        let failed = &server.operations[&handle_key(&operation).unwrap()];
        assert_eq!(failed.state, 5);
        assert!(failed.error.is_some());
        assert_eq!(failed.bytes, 0);
        assert!(failed.rows.is_empty());
        let engine = Arc::clone(&server.sessions[&handle_key(&session).unwrap()].engine);
        let held = engine.lock().unwrap();
        let operation = submit(&mut server, &session, "SELECT 1", 1)[&2].clone();
        thread::sleep(Duration::from_millis(1050));
        server.reap();
        assert_eq!(server.operations[&handle_key(&operation).unwrap()].state, 1);
        drop(held);
        drain(&mut server);
        assert_eq!(server.operations[&handle_key(&operation).unwrap()].state, 8);
    }

    #[test]
    fn sqlstate_async_name_errors_preserve_compile_state_and_runtime_errors_stay_general() {
        let dir = tempfile::tempdir().unwrap();
        let mut server = Server::new(
            dir.path().join("warehouse"),
            dir.path().join("catalog.json"),
            "service".into(),
        );
        let session = open(&mut server);
        let setup = call(
            &mut server,
            "ExecuteStatement",
            fields([
                (1, session.clone()),
                (
                    2,
                    Value::string("CREATE TABLE async_state_probe (present INT)"),
                ),
            ]),
        );
        assert!(setup.contains_key(&2), "{setup:?}");
        for (sql, expected) in [
            ("SELECT absent FROM async_state_probe", "42000"),
            ("SELECT missing_gamma(3)", "42000"),
            ("SELECT * FROM nonexistent_async_table", "HY000"),
        ] {
            let handle = submit(&mut server, &session, sql, 0)[&2].clone();
            drain(&mut server);
            let result = call(&mut server, "GetOperationStatus", fields([(1, handle)]));
            assert_eq!(result[&2], Value::I32(5), "{sql}: {result:?}");
            assert_eq!(result[&3], Value::string(expected), "{sql}: {result:?}");
        }
    }

    #[test]
    fn server_timeout_is_always_applied_and_clients_can_only_shorten_it() {
        let server = Server::new("warehouse".into(), "catalog.json".into(), "service".into());
        assert_eq!(server.effective_timeout(0), Duration::from_secs(300));
        assert_eq!(server.effective_timeout(999), Duration::from_secs(300));
        assert_eq!(server.effective_timeout(2), Duration::from_secs(2));
        let server = server.with_query_timeout(7);
        assert_eq!(server.effective_timeout(0), Duration::from_secs(7));
        assert_eq!(server.effective_timeout(8), Duration::from_secs(7));
        assert_eq!(server.effective_timeout(1), Duration::from_secs(1));
    }

    #[test]
    fn cancellation_after_insert_commit_cannot_report_an_uncommitted_terminal_state() {
        let dir = tempfile::tempdir().unwrap();
        let mut server = Server::new(
            dir.path().join("warehouse"),
            dir.path().join("catalog.json"),
            "service".into(),
        );
        let session = open(&mut server);
        let setup = call(
            &mut server,
            "ExecuteStatement",
            fields([
                (1, session.clone()),
                (2, Value::string("CREATE TABLE committed (id INT)")),
            ]),
        );
        assert!(setup.contains_key(&2), "{setup:?}");
        let owner = handle_key(&session).unwrap();
        let engine = Arc::clone(&server.sessions[&owner].engine);
        let control = Control::new(None);
        let worker_control = control.clone();
        let key = random_key().unwrap();
        let handle = operation_handle(&key, false);
        let mut result = Operation::empty(owner.clone(), 10);
        let (sender, receiver) = mpsc::sync_channel(1);
        let (committed, observed) = mpsc::sync_channel(1);
        let (release, delayed) = mpsc::sync_channel(1);
        let thread = thread::spawn(move || {
            control::with_control(worker_control.clone(), || {
                collect(
                    &mut engine.lock().unwrap(),
                    "INSERT INTO committed VALUES (7)",
                    &mut result,
                    MAX_OPERATION_BYTES,
                    &worker_control,
                )
                .unwrap();
            });
            committed.send(()).unwrap();
            delayed.recv().unwrap();
            sender.send(result).unwrap();
        });
        server
            .operations
            .insert(key.clone(), Operation::empty(owner.clone(), 10));
        server.workers.insert(
            key.clone(),
            Worker {
                owner,
                control: control.clone(),
                reserved: MAX_OPERATION_BYTES,
                receiver,
                thread: Some(thread),
            },
        );
        observed.recv_timeout(Duration::from_secs(5)).unwrap();
        assert!(control.is_committed());
        call(&mut server, "CancelOperation", fields([(1, handle)]));
        assert_eq!(
            server.operations[&key].state, 1,
            "a terminal state awaits the worker's commit acknowledgement"
        );
        assert_eq!(control.status(), None);
        release.send(()).unwrap();
        drain(&mut server);
        assert_eq!(server.operations[&key].state, 2);
        let query = call(
            &mut server,
            "ExecuteStatement",
            fields([
                (1, session),
                (2, Value::string("SELECT COUNT(*) FROM committed")),
            ]),
        );
        let result_key = handle_key(&query[&2]).unwrap();
        assert_eq!(
            server.operations[&result_key].rows,
            vec![vec![SqlValue::Integer(1)]]
        );
    }
}
