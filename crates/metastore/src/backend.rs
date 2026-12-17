//! Authoritative PostgreSQL/MySQL storage. Credentials never enter Catalog JSON,
//! Debug output, SQL text, or user-facing driver diagnostics.
use crate::{Error, Result};
use sqlx::{
    ConnectOptions, Connection, Row,
    mysql::{MySqlConnectOptions, MySqlConnection},
    postgres::{PgConnectOptions, PgConnection},
};
use std::{fmt, sync::mpsc, time::Duration};

enum Settings {
    Pg(PgConnectOptions),
    My(MySqlConnectOptions),
}
enum Session {
    Pg(PgConnection),
    My(MySqlConnection),
}
enum Bind<'a> {
    Text(&'a str),
    Int(i64),
}
enum Command {
    Lock(bool),
    Read,
    Save(String),
}
enum Response {
    Locked(bool),
    Snapshot(Option<String>),
    Saved,
}
type Message = (Command, mpsc::Sender<Result<Response>>);

pub(super) struct Backend {
    sender: mpsc::Sender<Message>,
    kind: &'static str,
}
impl fmt::Debug for Backend {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("Backend")
            .field("kind", &self.kind)
            .finish_non_exhaustive()
    }
}
fn failure(stage: &str, error: &sqlx::Error) -> Error {
    let code = error
        .as_database_error()
        .and_then(|e| e.code())
        .filter(|s| s.len() <= 8 && s.bytes().all(|b| b.is_ascii_alphanumeric()));
    Error::Backend(match code {
        Some(code) => format!("{stage} (SQLSTATE {code})"),
        None => stage.to_owned(),
    })
}
fn code(error: &sqlx::Error, wanted: &[&str]) -> bool {
    error
        .as_database_error()
        .and_then(|e| e.code())
        .is_some_and(|code| wanted.contains(&code.as_ref()))
}
fn lock_busy(error: &sqlx::Error) -> bool {
    code(error, &["55P03"])
        || error
            .as_database_error()
            .and_then(|e| e.try_downcast_ref::<sqlx::mysql::MySqlDatabaseError>())
            .is_some_and(|e| e.number() == 3572)
}
fn variable(name: &str) -> Result<Option<String>> {
    match std::env::var(name) {
        Ok(value) => Ok(Some(value)),
        Err(std::env::VarError::NotPresent) => Ok(None),
        Err(_) => Err(Error::Backend(
            "invalid database environment setting".into(),
        )),
    }
}
impl Settings {
    fn environment() -> Result<Option<(Self, String)>> {
        let url = variable("HIVE_METASTORE_DB_URL")?;
        let file = variable("HIVE_METASTORE_DB_URL_FILE")?;
        if url.is_some() && file.is_some() {
            return Err(Error::Backend("set DB_URL or DB_URL_FILE, not both".into()));
        }
        let secret = match (url, file) {
            (Some(url), None) => url,
            (None, Some(file)) => {
                let metadata = std::fs::metadata(&file)
                    .map_err(|_| Error::Backend("cannot read database credential file".into()))?;
                if !metadata.is_file() || metadata.len() > 65536 {
                    return Err(Error::Backend("invalid database credential file".into()));
                }
                std::fs::read_to_string(file)
                    .map_err(|_| Error::Backend("cannot read database credential file".into()))?
            }
            (None, None) => return Ok(None),
            _ => unreachable!(),
        };
        let secret = secret.trim();
        let settings = if secret.starts_with("postgres://") || secret.starts_with("postgresql://") {
            Self::Pg(
                secret
                    .parse::<PgConnectOptions>()
                    .map_err(|_| Error::Backend("invalid PostgreSQL connection settings".into()))?
                    .disable_statement_logging(),
            )
        } else if secret.starts_with("mysql://") {
            Self::My(
                secret
                    .parse::<MySqlConnectOptions>()
                    .map_err(|_| Error::Backend("invalid MySQL connection settings".into()))?
                    .disable_statement_logging(),
            )
        } else {
            return Err(Error::Backend(
                "expected PostgreSQL or MySQL database configuration".into(),
            ));
        };
        let namespace =
            variable("HIVE_METASTORE_DB_NAMESPACE")?.unwrap_or_else(|| "default".into());
        if namespace.is_empty()
            || namespace.len() > 64
            || !namespace
                .bytes()
                .all(|b| b.is_ascii_lowercase() || b.is_ascii_digit() || b == b'_' || b == b'-')
        {
            return Err(Error::Backend(
                "database namespace must be 1..64 lowercase ASCII letters/digits/_/-".into(),
            ));
        }
        Ok(Some((settings, namespace)))
    }
    async fn connect(&self) -> std::result::Result<Session, sqlx::Error> {
        match self {
            Self::Pg(settings) => PgConnection::connect_with(settings).await.map(Session::Pg),
            Self::My(settings) => MySqlConnection::connect_with(settings)
                .await
                .map(Session::My),
        }
    }
}
impl Session {
    async fn exec(
        &mut self,
        pg: &str,
        my: &str,
        binds: &[Bind<'_>],
    ) -> std::result::Result<u64, sqlx::Error> {
        match self {
            Self::Pg(connection) => {
                let mut query = sqlx::query(pg);
                for bind in binds {
                    query = match bind {
                        Bind::Text(value) => query.bind(*value),
                        Bind::Int(value) => query.bind(*value),
                    }
                }
                query
                    .execute(connection)
                    .await
                    .map(|result| result.rows_affected())
            }
            Self::My(connection) => {
                // MySQL does not support every transaction/DDL command in the
                // prepared-statement protocol (notably START TRANSACTION).
                if binds.is_empty() {
                    return sqlx::raw_sql(my)
                        .execute(connection)
                        .await
                        .map(|result| result.rows_affected());
                }
                let mut query = sqlx::query(my);
                for bind in binds {
                    query = match bind {
                        Bind::Text(value) => query.bind(*value),
                        Bind::Int(value) => query.bind(*value),
                    }
                }
                query
                    .execute(connection)
                    .await
                    .map(|result| result.rows_affected())
            }
        }
    }
    async fn present(
        &mut self,
        pg: &str,
        my: &str,
        id: &str,
    ) -> std::result::Result<bool, sqlx::Error> {
        match self {
            Self::Pg(connection) => sqlx::query(pg)
                .bind(id)
                .fetch_optional(connection)
                .await
                .map(|row| row.is_some()),
            Self::My(connection) => sqlx::query(my)
                .bind(id)
                .fetch_optional(connection)
                .await
                .map(|row| row.is_some()),
        }
    }
    async fn snapshot(
        &mut self,
        id: &str,
    ) -> std::result::Result<Option<(i64, String, String, String)>, sqlx::Error> {
        match self {
            Self::Pg(connection) => sqlx::query(
                "SELECT revision,payload,warehouse,state_path FROM hive_catalog_state WHERE catalog_id=$1",
            )
            .bind(id)
            .fetch_optional(connection)
            .await?
            .map(|row| Ok((row.try_get(0)?, row.try_get(1)?, row.try_get(2)?, row.try_get(3)?)))
            .transpose(),
            Self::My(connection) => sqlx::query(
                "SELECT revision,payload,warehouse,state_path FROM hive_catalog_state WHERE catalog_id=?",
            )
            .bind(id)
            .fetch_optional(connection)
            .await?
            .map(|row| Ok((row.try_get(0)?, row.try_get(1)?, row.try_get(2)?, row.try_get(3)?)))
            .transpose(),
        }
    }
    async fn initialize(&mut self, id: &str) -> Result<()> {
        let mut needs_schema = false;
        let guard_exists = match self
            .present(
                "SELECT catalog_id FROM hive_catalog_locks WHERE catalog_id=$1",
                "SELECT catalog_id FROM hive_catalog_locks WHERE catalog_id=?",
                id,
            )
            .await
        {
            Ok(exists) => exists,
            Err(error) if code(&error, &["42P01", "42S02", "1146"]) => {
                needs_schema = true;
                false
            }
            Err(error) => return Err(failure("schema inspection failed", &error)),
        };
        match self
            .present(
                "SELECT catalog_id FROM hive_catalog_state WHERE catalog_id=$1",
                "SELECT catalog_id FROM hive_catalog_state WHERE catalog_id=?",
                id,
            )
            .await
        {
            Ok(_) => {}
            Err(error) if code(&error, &["42P01", "42S02", "1146"]) => needs_schema = true,
            Err(error) => return Err(failure("state schema inspection failed", &error)),
        }
        if needs_schema {
            // Only first-use DDL takes a schema mutex. Existing-table DDL would
            // otherwise serialize MySQL readers behind metadata locks.
            match self {
                Self::Pg(_) => {
                    self.exec("SELECT pg_advisory_lock(742138591)", "", &[])
                        .await
                        .map_err(|e| failure("schema initialization lock failed", &e))?;
                }
                Self::My(connection) => {
                    let held: Option<i64> =
                        sqlx::query_scalar("SELECT GET_LOCK('hive-rust-schema-v1',5)")
                            .fetch_one(connection)
                            .await
                            .map_err(|e| failure("schema initialization lock failed", &e))?;
                    if held != Some(1) {
                        return Err(Error::Backend(
                            "schema initialization lock timed out".into(),
                        ));
                    }
                }
            }
            let result=async {
                self.exec("CREATE TABLE IF NOT EXISTS hive_catalog_locks (catalog_id VARCHAR(64) PRIMARY KEY)",
                    "CREATE TABLE IF NOT EXISTS hive_catalog_locks (catalog_id VARCHAR(64) CHARACTER SET ascii COLLATE ascii_bin PRIMARY KEY) ENGINE=InnoDB",&[]).await?;
                self.exec("CREATE TABLE IF NOT EXISTS hive_catalog_state (catalog_id VARCHAR(64) PRIMARY KEY,revision BIGINT NOT NULL,payload TEXT NOT NULL,warehouse TEXT NOT NULL,state_path TEXT NOT NULL)",
                    "CREATE TABLE IF NOT EXISTS hive_catalog_state (catalog_id VARCHAR(64) CHARACTER SET ascii COLLATE ascii_bin PRIMARY KEY,revision BIGINT NOT NULL,payload LONGTEXT NOT NULL,warehouse TEXT NOT NULL,state_path TEXT NOT NULL) ENGINE=InnoDB",&[]).await?;
                Ok::<_,sqlx::Error>(())
            }.await;
            let unlock = self
                .exec(
                    "SELECT pg_advisory_unlock(742138591)",
                    "SELECT RELEASE_LOCK('hive-rust-schema-v1')",
                    &[],
                )
                .await;
            result.map_err(|e| failure("schema initialization failed", &e))?;
            unlock.map_err(|e| failure("schema initialization unlock failed", &e))?;
        }
        if !guard_exists {
            self.exec(
                "INSERT INTO hive_catalog_locks(catalog_id) VALUES($1) ON CONFLICT DO NOTHING",
                "INSERT IGNORE INTO hive_catalog_locks(catalog_id) VALUES(?)",
                &[Bind::Text(id)],
            )
            .await
            .map_err(|e| failure("namespace initialization failed", &e))?;
        }
        Ok(())
    }
}

struct Worker {
    settings: Settings,
    namespace: String,
    warehouse: String,
    state_path: String,
    guard: Session,
    data: Session,
    revision: Option<i64>,
    locked: bool,
    read: bool,
    poisoned: bool,
}
impl Worker {
    async fn start(
        settings: Settings,
        namespace: String,
        warehouse: String,
        state_path: String,
    ) -> Result<Self> {
        let mut guard = settings
            .connect()
            .await
            .map_err(|e| failure("database connection failed", &e))?;
        guard.initialize(&namespace).await?;
        let data = settings
            .connect()
            .await
            .map_err(|e| failure("database data connection failed", &e))?;
        Ok(Self {
            settings,
            namespace,
            warehouse,
            state_path,
            guard,
            data,
            revision: None,
            locked: false,
            read: false,
            poisoned: false,
        })
    }
    async fn apply(&mut self, command: Command) -> Result<Response> {
        match command {
            Command::Lock(read) => {
                if self.locked {
                    return Err(Error::Backend("database guard already acquired".into()));
                }
                self.guard
                    .exec("BEGIN", "START TRANSACTION", &[])
                    .await
                    .map_err(|e| failure("database guard transaction failed", &e))?;
                let (pg, my) = if read {
                    (
                        "SELECT catalog_id FROM hive_catalog_locks WHERE catalog_id=$1 FOR SHARE NOWAIT",
                        "SELECT catalog_id FROM hive_catalog_locks WHERE catalog_id=? FOR SHARE NOWAIT",
                    )
                } else {
                    (
                        "SELECT catalog_id FROM hive_catalog_locks WHERE catalog_id=$1 FOR UPDATE NOWAIT",
                        "SELECT catalog_id FROM hive_catalog_locks WHERE catalog_id=? FOR UPDATE NOWAIT",
                    )
                };
                match self.guard.present(pg, my, &self.namespace).await {
                    Ok(true) => {
                        self.locked = true;
                        self.read = read;
                        Ok(Response::Locked(true))
                    }
                    result => {
                        self.guard
                            .exec("ROLLBACK", "ROLLBACK", &[])
                            .await
                            .map_err(|e| failure("database guard rollback failed", &e))?;
                        match result {
                            Err(error) if lock_busy(&error) => Ok(Response::Locked(false)),
                            Err(error) => Err(failure("database guard acquisition failed", &error)),
                            _ => Err(Error::Backend("database namespace guard is missing".into())),
                        }
                    }
                }
            }
            Command::Read => {
                self.guard
                    .exec("SELECT 1", "SELECT 1", &[])
                    .await
                    .map_err(|e| {
                        failure("database guard connection was lost; reopen catalog", &e)
                    })?;
                let row = self
                    .data
                    .snapshot(&self.namespace)
                    .await
                    .map_err(|e| failure("catalog read failed", &e))?;
                self.revision = row.as_ref().map(|row| row.0);
                self.poisoned = false;
                if let Some((revision, payload, warehouse, state_path)) = row {
                    if revision < 1 || warehouse != self.warehouse || state_path != self.state_path
                    {
                        return Err(Error::Backend(
                            "catalog revision or warehouse identity mismatch".into(),
                        ));
                    }
                    Ok(Response::Snapshot(Some(payload)))
                } else {
                    Ok(Response::Snapshot(None))
                }
            }
            Command::Save(payload) => {
                if !self.locked || self.read {
                    return Err(Error::ReadOnly);
                }
                if self.poisoned {
                    return Err(Error::Backend(
                        "catalog must be reopened after a failed save".into(),
                    ));
                }
                self.guard
                    .exec("SELECT 1", "SELECT 1", &[])
                    .await
                    .map_err(|e| {
                        failure("database guard connection was lost; reopen catalog", &e)
                    })?;
                self.data
                    .exec("BEGIN", "START TRANSACTION", &[])
                    .await
                    .map_err(|e| failure("catalog transaction failed", &e))?;
                let result = if let Some(revision) = self.revision {
                    let next = revision
                        .checked_add(1)
                        .ok_or_else(|| Error::Backend("catalog revision exhausted".into()))?;
                    self.data.exec("UPDATE hive_catalog_state SET revision=$1,payload=$2 WHERE catalog_id=$3 AND revision=$4",
                        "UPDATE hive_catalog_state SET revision=?,payload=? WHERE catalog_id=? AND revision=?",
                        &[Bind::Int(next),Bind::Text(&payload),Bind::Text(&self.namespace),Bind::Int(revision)]).await
                } else {
                    self.data.exec("INSERT INTO hive_catalog_state(catalog_id,revision,payload,warehouse,state_path) VALUES($1,1,$2,$3,$4)",
                        "INSERT INTO hive_catalog_state(catalog_id,revision,payload,warehouse,state_path) VALUES(?,1,?,?,?)",
                        &[Bind::Text(&self.namespace),Bind::Text(&payload),Bind::Text(&self.warehouse),Bind::Text(&self.state_path)]).await
                };
                let outcome = match result {
                    Ok(1) => match self.data.exec("COMMIT", "COMMIT", &[]).await {
                        Ok(_) => {
                            self.revision = Some(self.revision.unwrap_or(0) + 1);
                            Ok(Response::Saved)
                        }
                        Err(_) => Err(Error::CommitUncertain),
                    },
                    Ok(_) => Err(Error::Conflict),
                    Err(error) if code(&error, &["23505", "1062", "23000"]) => Err(Error::Conflict),
                    Err(error) => Err(failure("catalog conditional update failed", &error)),
                };
                if outcome.is_err() {
                    self.poisoned = true;
                    let _ = self.data.exec("ROLLBACK", "ROLLBACK", &[]).await;
                    // Reconnect only the data channel. Reconnecting the guard
                    // would silently lose the lease, so a lost guard is fatal.
                    if let Ok(connection) = self.settings.connect().await {
                        self.data = connection;
                    }
                }
                outcome
            }
        }
    }
}

fn receive<T>(
    receiver: mpsc::Receiver<T>,
    checkpoint: &mut impl FnMut() -> Result<()>,
) -> Result<T> {
    loop {
        checkpoint()?;
        match receiver.recv_timeout(Duration::from_millis(10)) {
            Ok(value) => return Ok(value),
            Err(mpsc::RecvTimeoutError::Timeout) => {}
            Err(_) => return Err(Error::Backend("database worker stopped".into())),
        }
    }
}
impl Backend {
    pub(super) fn environment(
        state_path: &std::path::Path,
        warehouse: &std::path::Path,
        checkpoint: &mut impl FnMut() -> Result<()>,
    ) -> Result<Option<Self>> {
        let Some((settings, namespace)) = Settings::environment()? else {
            return Ok(None);
        };
        let kind = match &settings {
            Settings::Pg(_) => "postgresql",
            Settings::My(_) => "mysql",
        };
        let warehouse = std::path::absolute(warehouse)
            .map_err(|_| Error::Backend("invalid warehouse path".into()))?
            .to_str()
            .ok_or_else(|| Error::Backend("warehouse path is not UTF-8".into()))?
            .to_owned();
        let state_path = std::path::absolute(state_path)
            .map_err(|_| Error::Backend("invalid metastore path".into()))?
            .to_str()
            .ok_or_else(|| Error::Backend("metastore path is not UTF-8".into()))?
            .to_owned();
        let (sender, receiver) = mpsc::channel::<Message>();
        let (ready_tx, ready_rx) = mpsc::channel();
        std::thread::Builder::new()
            .name("hive-catalog-db".into())
            .spawn(move || {
                let runtime = match tokio::runtime::Builder::new_current_thread()
                    .enable_all()
                    .build()
                {
                    Ok(rt) => rt,
                    Err(_) => {
                        let _ = ready_tx.send(Err(Error::Backend(
                            "database runtime initialization failed".into(),
                        )));
                        return;
                    }
                };
                let mut worker = match runtime.block_on(async {
                    tokio::time::timeout(
                        Duration::from_secs(10),
                        Worker::start(settings, namespace, warehouse, state_path),
                    )
                    .await
                }) {
                    Ok(Ok(worker)) => worker,
                    Ok(Err(error)) => {
                        let _ = ready_tx.send(Err(error));
                        return;
                    }
                    Err(_) => {
                        let _ = ready_tx.send(Err(Error::Backend(
                            "database connection/schema initialization timed out".into(),
                        )));
                        return;
                    }
                };
                if ready_tx.send(Ok(())).is_err() {
                    return;
                }
                while let Ok((command, reply)) = receiver.recv() {
                    let result = runtime.block_on(async {
                        tokio::time::timeout(Duration::from_secs(10), worker.apply(command)).await
                    });
                    match result {
                        Ok(result) => {
                            if reply.send(result).is_err() {
                                break;
                            }
                        }
                        Err(_) => {
                            let _ = reply.send(Err(Error::CommitUncertain));
                            break;
                        }
                    }
                }
            })
            .map_err(|_| Error::Backend("cannot start database worker".into()))?;
        receive(ready_rx, checkpoint)??;
        Ok(Some(Self { sender, kind }))
    }
    fn request(
        &self,
        command: Command,
        checkpoint: &mut impl FnMut() -> Result<()>,
    ) -> Result<Response> {
        let (sender, receiver) = mpsc::channel();
        self.sender
            .send((command, sender))
            .map_err(|_| Error::Backend("database worker stopped".into()))?;
        receive(receiver, checkpoint)?
    }
    pub(super) fn lock(
        &self,
        read: bool,
        checkpoint: &mut impl FnMut() -> Result<()>,
    ) -> Result<()> {
        loop {
            if let Response::Locked(true) = self.request(Command::Lock(read), checkpoint)? {
                return Ok(());
            }
            checkpoint()?;
            std::thread::sleep(Duration::from_millis(10));
        }
    }
    pub(super) fn load(&self) -> Result<Option<String>> {
        self.load_cancellable(&mut || Ok(()))
    }
    pub(super) fn load_cancellable(
        &self,
        checkpoint: &mut impl FnMut() -> Result<()>,
    ) -> Result<Option<String>> {
        match self.request(Command::Read, checkpoint)? {
            Response::Snapshot(value) => Ok(value),
            _ => Err(Error::Backend("invalid database worker response".into())),
        }
    }
    pub(super) fn save(&self, payload: String) -> Result<()> {
        match self.request(Command::Save(payload), &mut || Ok(()))? {
            Response::Saved => Ok(()),
            _ => Err(Error::Backend("invalid database worker response".into())),
        }
    }
}
