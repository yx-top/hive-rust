//! Durable metadata for the native Hive execution path.
//!
//! The catalog is intentionally small and explicit. Metadata is stored as JSON,
//! while table rows remain in the table directory chosen by the catalog.

use fs2::FileExt;
use serde::{Deserialize, Serialize};
use std::{
    collections::BTreeMap,
    fs::{self, File},
    io::Write,
    path::{Path, PathBuf},
    time::{SystemTime, UNIX_EPOCH},
};
use thiserror::Error;
mod backend;
mod journal;
pub use journal::PreparedFile;

#[derive(Debug, Error)]
pub enum Error {
    #[error("database metastore operation failed: {0}")]
    Backend(String),
    #[error("catalog write conflict; reopen the catalog before retrying")]
    Conflict,
    #[error(
        "catalog commit outcome is uncertain; reopen the authoritative catalog before retrying"
    )]
    CommitUncertain,
    #[error("catalog was opened for reading")]
    ReadOnly,
    #[error("metadata I/O failed for {path}: {source}")]
    Io {
        path: String,
        #[source]
        source: std::io::Error,
    },
    #[error("invalid metadata JSON: {0}")]
    Json(#[from] serde_json::Error),
    #[error("metadata object already exists: {0}")]
    AlreadyExists(String),
    #[error("metadata object does not exist: {0}")]
    NotFound(String),
    #[error("invalid metadata: {0}")]
    Invalid(String),
}

pub type Result<T> = std::result::Result<T, Error>;

#[derive(Clone, Debug, Serialize, Deserialize, PartialEq, Eq)]
#[serde(rename_all = "UPPERCASE")]
pub enum DataType {
    Null,
    Boolean,
    TinyInt,
    SmallInt,
    Int,
    BigInt,
    Float,
    Double,
    String,
    Decimal { precision: u8, scale: u8 },
    Date,
    Timestamp,
    Array(Box<DataType>),
    Map(Box<DataType>, Box<DataType>),
    Struct(Vec<(String, DataType)>),
}

impl DataType {
    pub fn as_sql(&self) -> String {
        match self {
            Self::Null => "VOID",
            Self::Boolean => "BOOLEAN",
            Self::TinyInt => "TINYINT",
            Self::SmallInt => "SMALLINT",
            Self::Int => "INT",
            Self::BigInt => "BIGINT",
            Self::Float => "FLOAT",
            Self::Double => "DOUBLE",
            Self::String => "STRING",
            Self::Date => "DATE",
            Self::Timestamp => "TIMESTAMP",
            Self::Decimal { precision, scale } => return format!("DECIMAL({precision},{scale})"),
            Self::Array(element) => return format!("ARRAY<{}>", element.as_sql()),
            Self::Map(key, value) => return format!("MAP<{},{}>", key.as_sql(), value.as_sql()),
            Self::Struct(fields) => {
                return format!(
                    "STRUCT<{}>",
                    fields
                        .iter()
                        .map(|(name, ty)| format!("{name}:{}", ty.as_sql()))
                        .collect::<Vec<_>>()
                        .join(",")
                );
            }
        }
        .to_owned()
    }

    pub fn is_numeric(&self) -> bool {
        matches!(
            self,
            Self::TinyInt
                | Self::SmallInt
                | Self::Int
                | Self::BigInt
                | Self::Float
                | Self::Double
                | Self::Decimal { .. }
        )
    }
    pub fn validate(&self) -> std::result::Result<(), String> {
        Self::parse(&self.as_sql()).map(|_| ())
    }

    pub fn parse(input: &str) -> std::result::Result<Self, String> {
        struct Types<'a> {
            bytes: &'a [u8],
            at: usize,
        }
        impl Types<'_> {
            fn ws(&mut self) {
                while self.bytes.get(self.at).is_some_and(u8::is_ascii_whitespace) {
                    self.at += 1;
                }
            }
            fn take(&mut self, value: u8) -> bool {
                self.ws();
                if self.bytes.get(self.at) == Some(&value) {
                    self.at += 1;
                    true
                } else {
                    false
                }
            }
            fn require(&mut self, value: u8) -> std::result::Result<(), String> {
                if self.take(value) {
                    Ok(())
                } else {
                    Err(format!("expected {} in data type", char::from(value)))
                }
            }
            fn word(&mut self) -> std::result::Result<String, String> {
                self.ws();
                let start = self.at;
                while self
                    .bytes
                    .get(self.at)
                    .is_some_and(|b| b.is_ascii_alphanumeric() || *b == b'_')
                {
                    self.at += 1;
                }
                if self.at == start {
                    return Err("expected type or field name".into());
                }
                Ok(String::from_utf8_lossy(&self.bytes[start..self.at]).into_owned())
            }
            fn ty(&mut self, depth: usize) -> std::result::Result<DataType, String> {
                if depth > 16 {
                    return Err("type nesting exceeds 16 levels".into());
                }
                Ok(match self.word()?.to_ascii_uppercase().as_str() {
                    "BOOLEAN" => DataType::Boolean,
                    "TINYINT" => DataType::TinyInt,
                    "SMALLINT" => DataType::SmallInt,
                    "INT" | "INTEGER" => DataType::Int,
                    "BIGINT" => DataType::BigInt,
                    "FLOAT" => DataType::Float,
                    "DOUBLE" => DataType::Double,
                    "STRING" => DataType::String,
                    "DATE" => DataType::Date,
                    "TIMESTAMP" => DataType::Timestamp,
                    "DECIMAL" => {
                        let (precision, scale) = if self.take(b'(') {
                            let precision = self
                                .word()?
                                .parse::<u8>()
                                .map_err(|_| "invalid DECIMAL precision")?;
                            let scale = if self.take(b',') {
                                self.word()?
                                    .parse::<u8>()
                                    .map_err(|_| "invalid DECIMAL scale")?
                            } else {
                                0
                            };
                            self.require(b')')?;
                            (precision, scale)
                        } else {
                            (10, 0)
                        };
                        if precision == 0 || precision > 38 || scale > precision {
                            return Err(
                                "DECIMAL requires 1<=precision<=38 and scale<=precision".into()
                            );
                        }
                        DataType::Decimal { precision, scale }
                    }
                    "ARRAY" => {
                        self.require(b'<')?;
                        let element = self.ty(depth + 1)?;
                        self.require(b'>')?;
                        DataType::Array(Box::new(element))
                    }
                    "MAP" => {
                        self.require(b'<')?;
                        let key = self.ty(depth + 1)?;
                        self.require(b',')?;
                        let value = self.ty(depth + 1)?;
                        self.require(b'>')?;
                        if matches!(
                            key,
                            DataType::Array(_) | DataType::Map(_, _) | DataType::Struct(_)
                        ) {
                            return Err("MAP key must be primitive".into());
                        }
                        DataType::Map(Box::new(key), Box::new(value))
                    }
                    "STRUCT" => {
                        self.require(b'<')?;
                        let mut fields = Vec::new();
                        loop {
                            let name = self.word()?.to_ascii_lowercase();
                            if fields.len() >= 256 || fields.iter().any(|(n, _)| n == &name) {
                                return Err("duplicate STRUCT field or more than 256 fields".into());
                            }
                            self.require(b':')?;
                            let ty = self.ty(depth + 1)?;
                            fields.push((name, ty));
                            if !self.take(b',') {
                                break;
                            }
                        }
                        self.require(b'>')?;
                        DataType::Struct(fields)
                    }
                    other => return Err(format!("unsupported data type {other}")),
                })
            }
        }
        if input.len() > 8192 {
            return Err("type declaration exceeds 8 KiB".into());
        }
        let mut parser = Types {
            bytes: input.as_bytes(),
            at: 0,
        };
        let ty = parser.ty(0)?;
        parser.ws();
        if parser.at != parser.bytes.len() {
            return Err("trailing characters in data type".into());
        }
        Ok(ty)
    }
}

#[derive(Clone, Debug, Serialize, Deserialize, PartialEq, Eq)]
#[serde(deny_unknown_fields)]
pub struct Column {
    pub name: String,
    pub data_type: DataType,
}

#[derive(Copy, Debug, Clone, PartialEq, Eq, Serialize, Deserialize, Default)]
pub enum StorageFormat {
    #[default]
    TextFile,
    Orc,
    Parquet,
}

impl StorageFormat {
    pub fn filename(self) -> &'static str {
        match self {
            Self::TextFile => "data.tsv",
            Self::Orc => "data.orc",
            Self::Parquet => "data.parquet",
        }
    }
}

#[derive(Clone, Debug, Default, Serialize, Deserialize, PartialEq, Eq)]
#[serde(default, deny_unknown_fields)]
pub struct DatabaseMetadata {
    pub description: String,
    #[serde(default, deserialize_with = "unique_map")]
    pub parameters: BTreeMap<String, String>,
    pub owner_name: String,
    pub owner_type: i32,
    pub create_time: i32,
}
#[derive(Clone, Debug, Default, Serialize, Deserialize, PartialEq, Eq)]
#[serde(default, deny_unknown_fields)]
pub struct TableMetadata {
    pub owner: String,
    pub create_time: i32,
    pub last_access_time: i32,
    pub retention: i32,
    #[serde(default, deserialize_with = "unique_map")]
    pub column_comments: BTreeMap<String, String>,
}
#[derive(Clone, Debug, Default, Serialize, Deserialize, PartialEq, Eq)]
#[serde(default, deny_unknown_fields)]
pub struct PartitionMetadata {
    #[serde(default, deserialize_with = "unique_map")]
    pub parameters: BTreeMap<String, String>,
    pub create_time: i32,
    pub last_access_time: i32,
}

#[derive(Clone, Debug, Serialize, Deserialize, PartialEq, Eq)]
#[serde(deny_unknown_fields)]
pub struct Table {
    #[serde(default)]
    pub metadata: TableMetadata,
    pub name: String,
    pub columns: Vec<Column>,
    #[serde(default)]
    pub format: StorageFormat,
    /// Directory containing the table data file, relative to the process when supplied
    /// by the caller, or an absolute directory.
    pub location: PathBuf,
    #[serde(default, deserialize_with = "unique_map")]
    pub properties: BTreeMap<String, String>,
    #[serde(default)]
    pub external: bool,
    #[serde(default)]
    pub partition_keys: Vec<Column>,
    #[serde(default)]
    pub partitions: Vec<Partition>,
}

#[derive(Clone, Debug, Serialize, Deserialize, PartialEq, Eq)]
#[serde(deny_unknown_fields)]
pub struct Partition {
    #[serde(default)]
    pub metadata: PartitionMetadata,
    pub values: Vec<String>,
    pub location: PathBuf,
}

impl Table {
    pub fn data_path(&self) -> PathBuf {
        self.location.join(self.format.filename())
    }
}

#[derive(Clone, Debug, Serialize, Deserialize, PartialEq, Eq)]
#[serde(deny_unknown_fields)]
pub struct Database {
    #[serde(default)]
    pub metadata: DatabaseMetadata,
    pub name: String,
    pub location: PathBuf,
    #[serde(default, deserialize_with = "unique_map")]
    pub tables: BTreeMap<String, Table>,
}

#[derive(Debug, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct Catalog {
    pub version: u32,
    #[serde(default, deserialize_with = "unique_map")]
    pub databases: BTreeMap<String, Database>,
    #[serde(skip)]
    path: PathBuf,
    #[serde(skip)]
    warehouse: PathBuf,
    #[serde(skip)]
    _lock: Option<File>,
    #[serde(skip)]
    deferred_save: bool,
    /// The last file transaction whose data and metadata were committed together.
    #[serde(default)]
    file_commit: Option<String>,
    #[serde(skip)]
    backend: Option<backend::Backend>,
    #[serde(skip)]
    read_only: bool,
}

impl Catalog {
    pub fn open(path: impl AsRef<Path>, warehouse: impl AsRef<Path>) -> Result<Self> {
        Self::open_cancellable(path, warehouse, || Ok(()))
    }

    /// Open for writes, holding both the local and configured database guard exclusively.
    pub fn open_cancellable(
        path: impl AsRef<Path>,
        warehouse: impl AsRef<Path>,
        checkpoint: impl FnMut() -> Result<()>,
    ) -> Result<Self> {
        Self::open_mode(path.as_ref(), warehouse.as_ref(), false, checkpoint)
    }
    /// Parallel readers hold shared guards. Recovery/bootstrap releases the shared
    /// guard, acquires an exclusive guard, reloads, recovers, then reacquires and
    /// reloads a shared snapshot. There is no unsafe in-place lock upgrade.
    pub fn open_read_cancellable(
        path: impl AsRef<Path>,
        warehouse: impl AsRef<Path>,
        checkpoint: impl FnMut() -> Result<()>,
    ) -> Result<Self> {
        Self::open_mode(path.as_ref(), warehouse.as_ref(), true, checkpoint)
    }
    pub fn open_read(path: impl AsRef<Path>, warehouse: impl AsRef<Path>) -> Result<Self> {
        Self::open_read_cancellable(path, warehouse, || Ok(()))
    }
    fn open_mode(
        path: &Path,
        warehouse: &Path,
        read: bool,
        mut checkpoint: impl FnMut() -> Result<()>,
    ) -> Result<Self> {
        checkpoint()?;
        let path = path.to_path_buf();
        let warehouse = warehouse.to_path_buf();
        if let Some(parent) = path.parent().filter(|p| !p.as_os_str().is_empty()) {
            fs::create_dir_all(parent).map_err(|source| io_error(parent, source))?;
        }
        let mut lock_name = path.as_os_str().to_os_string();
        lock_name.push(".lock");
        let lock_path = PathBuf::from(lock_name);
        let mut exclusive = !read;
        loop {
            let lock = fs::OpenOptions::new()
                .create(true)
                .read(true)
                .write(true)
                .truncate(false)
                .open(&lock_path)
                .map_err(|source| io_error(&lock_path, source))?;
            loop {
                checkpoint()?;
                let attempt = if exclusive {
                    FileExt::try_lock_exclusive(&lock)
                } else {
                    FileExt::try_lock_shared(&lock)
                };
                match attempt {
                    Ok(()) => break,
                    Err(error)
                        if error.kind() == std::io::ErrorKind::WouldBlock
                            || error.raw_os_error()
                                == fs2::lock_contended_error().raw_os_error() =>
                    {
                        std::thread::sleep(std::time::Duration::from_millis(10))
                    }
                    Err(error) => return Err(io_error(&lock_path, error)),
                }
            }
            checkpoint()?;
            let backend = backend::Backend::environment(&path, &warehouse, &mut checkpoint)?;
            if let Some(database) = &backend {
                database.lock(!exclusive, &mut checkpoint)?;
            }
            let payload = if let Some(database) = &backend {
                database.load_cancellable(&mut checkpoint)?
            } else if path.exists() {
                Some(fs::read_to_string(&path).map_err(|source| io_error(&path, source))?)
            } else {
                None
            };
            let pending = journal::pending(&path)?;
            if !exclusive && (payload.is_none() || pending) {
                drop(backend);
                drop(lock);
                exclusive = true;
                continue;
            }
            if payload.is_none() && pending {
                return Err(Error::Invalid(
                    "authoritative catalog is missing while a file journal requires recovery"
                        .into(),
                ));
            }
            let mut imported = false;
            let payload = if payload.is_none() && backend.is_some() && path.exists() {
                if std::env::var("HIVE_METASTORE_IMPORT_JSON").as_deref() != Ok("1") {
                    return Err(Error::Backend("database catalog is empty but JSON exists; explicitly set HIVE_METASTORE_IMPORT_JSON=1 to import it".into()));
                }
                imported = true;
                Some(fs::read_to_string(&path).map_err(|source| io_error(&path, source))?)
            } else {
                payload
            };
            let fresh = payload.is_none();
            let mut catalog = if let Some(payload) = payload {
                let loaded: Self = serde_json::from_str(&payload)?;
                loaded.validate()?;
                loaded
            } else {
                fs::create_dir_all(&warehouse).map_err(|source| io_error(&warehouse, source))?;
                Self {
                    version: 1,
                    databases: BTreeMap::new(),
                    path: PathBuf::new(),
                    warehouse: PathBuf::new(),
                    _lock: None,
                    deferred_save: false,
                    file_commit: None,
                    backend: None,
                    read_only: false,
                }
            };
            catalog.path = path.clone();
            catalog.warehouse = warehouse.clone();
            catalog._lock = Some(lock);
            catalog.backend = backend;
            catalog.read_only = !exclusive;
            if fresh {
                catalog.create_database("default", None, true)?;
            }
            if imported {
                catalog.save()?;
            }
            if exclusive {
                catalog.recover_managed_files()?;
            }
            checkpoint()?;
            if read && exclusive {
                drop(catalog);
                exclusive = false;
                continue;
            }
            return Ok(catalog);
        }
    }

    pub fn path(&self) -> &Path {
        &self.path
    }
    pub fn warehouse(&self) -> &Path {
        &self.warehouse
    }

    /// An isolated JSON snapshot for a private transaction workspace.
    pub fn detached(&self, path: PathBuf, warehouse: PathBuf) -> Catalog {
        Self {
            version: self.version,
            databases: self.databases.clone(),
            file_commit: self.file_commit.clone(),
            path,
            warehouse,
            _lock: None,
            deferred_save: false,
            backend: None,
            read_only: false,
        }
    }
    pub fn snapshot_eq(&self, other: &Catalog) -> bool {
        self.databases == other.databases && self.file_commit == other.file_commit
    }
    fn ensure_writable(&self) -> Result<()> {
        if self.read_only {
            Err(Error::ReadOnly)
        } else {
            Ok(())
        }
    }
    /// Read the durable snapshot while retaining this catalog's guard. Intended
    /// for resolving CommitUncertain; the returned value is a detached snapshot.
    pub fn authoritative_snapshot(&self) -> Result<Self> {
        let payload = if let Some(database) = &self.backend {
            database
                .load()?
                .ok_or_else(|| Error::Backend("authoritative catalog row is missing".into()))?
        } else {
            fs::read_to_string(&self.path).map_err(|source| io_error(&self.path, source))?
        };
        let mut snapshot: Self = serde_json::from_str(&payload)?;
        snapshot.validate()?;
        snapshot.path = self.path.clone();
        snapshot.warehouse = self.warehouse.clone();
        snapshot.read_only = true;
        Ok(snapshot)
    }

    pub fn save(&self) -> Result<()> {
        self.ensure_writable()?;
        if self.deferred_save {
            return Ok(());
        }
        self.validate()?;
        if let Some(database) = &self.backend {
            return database.save(serde_json::to_string(self)?);
        }
        if let Some(parent) = self
            .path
            .parent()
            .filter(|parent| !parent.as_os_str().is_empty())
        {
            fs::create_dir_all(parent).map_err(|source| io_error(parent, source))?;
        }
        let mut tmp_name = self.path.as_os_str().to_os_string();
        tmp_name.push(format!(
            ".tmp.{}.{}",
            std::process::id(),
            SystemTime::now()
                .duration_since(UNIX_EPOCH)
                .unwrap_or_default()
                .as_nanos()
        ));
        let tmp = PathBuf::from(tmp_name);
        let result = (|| {
            let mut file = fs::OpenOptions::new()
                .write(true)
                .create_new(true)
                .open(&tmp)
                .map_err(|source| io_error(&tmp, source))?;
            serde_json::to_writer_pretty(&mut file, self)?;
            file.write_all(b"\n")
                .map_err(|source| io_error(&tmp, source))?;
            file.sync_all().map_err(|source| io_error(&tmp, source))?;
            drop(file);
            journal::rename_file(&tmp, &self.path, true)?;
            journal::sync_directory(
                self.path
                    .parent()
                    .filter(|p| !p.as_os_str().is_empty())
                    .unwrap_or_else(|| Path::new(".")),
            )
            .map_err(|_| Error::CommitUncertain)?;
            Ok(())
        })();
        if result.is_err() {
            let _ = fs::remove_file(&tmp);
        }
        result
    }

    pub fn database(&self, name: &str) -> Option<&Database> {
        self.databases.get(&key(name))
    }

    /// Publish a group of metadata changes with a single catalog replacement.
    /// The caller must clean up any newly prepared data if this returns an error.
    pub fn transaction<T, E: From<Error>>(
        &mut self,
        action: impl FnOnce(&mut Self) -> std::result::Result<T, E>,
    ) -> std::result::Result<T, E> {
        self.ensure_writable()?;
        if self.deferred_save {
            return Err(
                Error::Invalid("nested catalog transactions are unsupported".into()).into(),
            );
        }
        let before = self.databases.clone();
        self.deferred_save = true;
        let result = action(self);
        self.deferred_save = false;
        match result {
            Ok(value) => match self.save() {
                Ok(()) => Ok(value),
                Err(error) => {
                    if matches!(error, Error::CommitUncertain) {
                        return Err(error.into());
                    }
                    self.databases = before;
                    Err(error.into())
                }
            },
            Err(error) => {
                self.databases = before;
                Err(error)
            }
        }
    }
    pub fn database_mut(&mut self, name: &str) -> Option<&mut Database> {
        self.databases.get_mut(&key(name))
    }
    pub fn database_names(&self) -> impl Iterator<Item = &str> {
        self.databases.values().map(|db| db.name.as_str())
    }

    pub fn create_database(
        &mut self,
        name: &str,
        location: Option<&Path>,
        if_not_exists: bool,
    ) -> Result<bool> {
        self.ensure_writable()?;
        let name = valid_name(name)?;
        let k = key(&name);
        if self.databases.contains_key(&k) {
            if if_not_exists {
                return Ok(false);
            }
            return Err(Error::AlreadyExists(format!("database {name}")));
        }
        let location = location
            .map(PathBuf::from)
            .unwrap_or_else(|| self.warehouse.join(format!("{k}.db")));
        fs::create_dir_all(&location).map_err(|source| io_error(&location, source))?;
        self.databases.insert(
            k.clone(),
            Database {
                metadata: Default::default(),
                name,
                location,
                tables: BTreeMap::new(),
            },
        );
        if let Err(error) = self.save() {
            if matches!(error, Error::CommitUncertain) {
                return Err(error);
            }
            self.databases.remove(&k);
            return Err(error);
        }
        Ok(true)
    }

    pub fn drop_database(&mut self, name: &str, if_exists: bool) -> Result<bool> {
        self.ensure_writable()?;
        let k = key(name);
        if k == "default" {
            return Err(Error::Invalid("cannot drop default database".into()));
        }
        if self
            .databases
            .get(&k)
            .is_some_and(|db| !db.tables.is_empty())
        {
            return Err(Error::Invalid(format!("database {name} is not empty")));
        }
        let Some(removed) = self.databases.remove(&k) else {
            if if_exists {
                return Ok(false);
            }
            return Err(Error::NotFound(format!("database {name}")));
        };
        if let Err(error) = self.save() {
            if matches!(error, Error::CommitUncertain) {
                return Err(error);
            }
            self.databases.insert(k, removed);
            return Err(error);
        }
        Ok(true)
    }

    pub fn drop_table(&mut self, database: &str, name: &str, if_exists: bool) -> Result<bool> {
        self.ensure_writable()?;
        let db = self
            .database_mut(database)
            .ok_or_else(|| Error::NotFound(format!("database {database}")))?;
        let Some(removed) = db.tables.remove(&key(name)) else {
            if if_exists {
                return Ok(false);
            }
            return Err(Error::NotFound(format!("table {database}.{name}")));
        };
        if let Err(error) = self.save() {
            if matches!(error, Error::CommitUncertain) {
                return Err(error);
            }
            self.database_mut(database)
                .expect("database still exists")
                .tables
                .insert(key(name), removed);
            return Err(error);
        }
        Ok(true)
    }

    pub fn register_table(
        &mut self,
        database: &str,
        table: Table,
        if_not_exists: bool,
    ) -> Result<bool> {
        self.ensure_writable()?;
        validate_table(&table)?;
        let name = &table.name;
        let db = self
            .database_mut(database)
            .ok_or_else(|| Error::NotFound(format!("database {database}")))?;
        let k = key(name);
        if db.tables.contains_key(&k) {
            if if_not_exists {
                return Ok(false);
            }
            return Err(Error::AlreadyExists(format!("table {database}.{name}")));
        }
        db.tables.insert(k.clone(), table);
        if let Err(error) = self.save() {
            if matches!(error, Error::CommitUncertain) {
                return Err(error);
            }
            self.database_mut(database)
                .expect("database still exists")
                .tables
                .remove(&k);
            return Err(error);
        }
        Ok(true)
    }

    pub fn table(&self, database: &str, name: &str) -> Option<&Table> {
        self.database(database)?.tables.get(&key(name))
    }
    pub fn table_mut(&mut self, database: &str, name: &str) -> Option<&mut Table> {
        self.database_mut(database)?.tables.get_mut(&key(name))
    }
    pub fn table_names(&self, database: &str) -> Result<Vec<String>> {
        let db = self
            .database(database)
            .ok_or_else(|| Error::NotFound(format!("database {database}")))?;
        Ok(db.tables.values().map(|t| t.name.clone()).collect())
    }

    fn validate(&self) -> Result<()> {
        if self.version != 1 {
            return Err(Error::Invalid(format!(
                "unsupported catalog version {}",
                self.version
            )));
        }
        if !self.databases.contains_key("default") {
            return Err(Error::Invalid("catalog is missing default database".into()));
        }
        for (database_key, database) in &self.databases {
            valid_name(&database.name)?;
            if *database_key != key(&database.name) {
                return Err(Error::Invalid(format!(
                    "database key {database_key:?} does not match name {:?}",
                    database.name
                )));
            }
            if database.location.as_os_str().is_empty() {
                return Err(Error::Invalid(format!(
                    "database {} location is empty",
                    database.name
                )));
            }
            for (table_key, table) in &database.tables {
                validate_table(table)?;
                if *table_key != key(&table.name) {
                    return Err(Error::Invalid(format!(
                        "table key {table_key:?} does not match name {:?}",
                        table.name
                    )));
                }
            }
        }
        Ok(())
    }
}

fn io_error(path: &Path, source: std::io::Error) -> Error {
    Error::Io {
        path: path.display().to_string(),
        source,
    }
}
fn key(name: &str) -> String {
    name.to_ascii_lowercase()
}
fn valid_name(name: &str) -> Result<String> {
    if name.is_empty()
        || !name.bytes().all(|b| b.is_ascii_alphanumeric() || b == b'_')
        || !name
            .bytes()
            .next()
            .is_some_and(|b| b.is_ascii_alphabetic() || b == b'_')
    {
        return Err(Error::Invalid(format!("invalid identifier {name:?}")));
    }
    Ok(name.to_owned())
}

fn validate_table(table: &Table) -> Result<()> {
    valid_name(&table.name)?;
    if table.partition_keys.iter().any(|column| {
        matches!(
            column.data_type,
            DataType::Array(_) | DataType::Map(..) | DataType::Struct(_)
        )
    }) {
        return Err(Error::Invalid(
            "partition columns require primitive types".into(),
        ));
    }
    if table.columns.is_empty() {
        return Err(Error::Invalid(
            "table must have at least one data column".into(),
        ));
    }
    if table.location.as_os_str().is_empty() {
        return Err(Error::Invalid("table location is empty".into()));
    }
    let mut all_columns = table.columns.clone();
    all_columns.extend(table.partition_keys.clone());
    validate_columns(&all_columns)?;
    let mut partition_values = std::collections::BTreeSet::new();
    for partition in &table.partitions {
        if partition.values.len() != table.partition_keys.len() || table.partition_keys.is_empty() {
            return Err(Error::Invalid(
                "partition values must match partition keys".into(),
            ));
        }
        if partition.location.as_os_str().is_empty() {
            return Err(Error::Invalid("partition location is empty".into()));
        }
        if !table.external
            && partition.location
                != table
                    .location
                    .join(partition_name(table, &partition.values))
        {
            return Err(Error::Invalid("invalid managed partition location".into()));
        }
        if !partition_values.insert(&partition.values) {
            return Err(Error::Invalid("duplicate partition values".into()));
        }
    }
    Ok(())
}

fn unique_map<'de, D, V>(deserializer: D) -> std::result::Result<BTreeMap<String, V>, D::Error>
where
    D: serde::Deserializer<'de>,
    V: Deserialize<'de>,
{
    struct UniqueMap<V>(std::marker::PhantomData<V>);
    impl<'de, V: Deserialize<'de>> serde::de::Visitor<'de> for UniqueMap<V> {
        type Value = BTreeMap<String, V>;
        fn expecting(&self, formatter: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
            formatter.write_str("a map without duplicate keys")
        }
        fn visit_map<A: serde::de::MapAccess<'de>>(
            self,
            mut map: A,
        ) -> std::result::Result<Self::Value, A::Error> {
            let mut entries = BTreeMap::new();
            while let Some((key, value)) = map.next_entry::<String, V>()? {
                if entries.insert(key.clone(), value).is_some() {
                    return Err(serde::de::Error::custom(format!(
                        "duplicate map key {key:?}"
                    )));
                }
            }
            Ok(entries)
        }
    }
    deserializer.deserialize_map(UniqueMap(std::marker::PhantomData))
}

/// Format partition names with the same escaping used for warehouse directories.
pub fn partition_name(table: &Table, values: &[String]) -> String {
    table
        .partition_keys
        .iter()
        .zip(values)
        .map(|(key, value)| {
            let escaped: String = value
                .chars()
                .map(|character| {
                    if character.is_ascii_control() || "\"#%'*/:=?\\{[]^<>| ".contains(character) {
                        format!("%{:02X}", character as u32)
                    } else {
                        character.to_string()
                    }
                })
                .collect();
            format!("{}={escaped}", key.name)
        })
        .collect::<Vec<_>>()
        .join("/")
}
fn validate_columns(columns: &[Column]) -> Result<()> {
    if columns.is_empty() {
        return Err(Error::Invalid("table must have at least one column".into()));
    }
    let mut seen = std::collections::BTreeSet::new();
    for column in columns {
        column.data_type.validate().map_err(Error::Invalid)?;
        let name = valid_name(&column.name)?;
        if !seen.insert(key(&name)) {
            return Err(Error::Invalid(format!("duplicate column {name}")));
        }
    }
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;
    #[test]
    fn shared_readers_coexist_writers_cancel_and_readers_cannot_save() {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("catalog.json");
        let warehouse = dir.path().join("warehouse");
        drop(Catalog::open(&path, &warehouse).unwrap());
        let reader = Catalog::open_read(&path, &warehouse).unwrap();
        let mut second = Catalog::open_read(&path, &warehouse).unwrap();
        assert!(matches!(second.save(), Err(Error::ReadOnly)));
        assert!(matches!(
            second.create_database("forbidden", None, false),
            Err(Error::ReadOnly)
        ));
        assert!(!warehouse.join("forbidden.db").exists());
        let started = std::time::Instant::now();
        assert!(
            Catalog::open_cancellable(&path, &warehouse, || {
                if started.elapsed() > std::time::Duration::from_millis(30) {
                    Err(Error::Invalid("cancelled".into()))
                } else {
                    Ok(())
                }
            })
            .is_err()
        );
        drop(reader);
        drop(second);
        assert!(Catalog::open(&path, &warehouse).is_ok());
    }
    #[test]
    fn cancellable_open_stops_lock_wait_and_releases_a_cancelled_acquisition() {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("catalog.json");
        let warehouse = dir.path().join("warehouse");
        let held = Catalog::open(&path, &warehouse).unwrap();
        let mut callbacks = 0;
        let started = std::time::Instant::now();
        let cancelled = Catalog::open_cancellable(&path, &warehouse, || {
            callbacks += 1;
            if callbacks >= 3 {
                Err(Error::Invalid("cancelled".into()))
            } else {
                Ok(())
            }
        });
        assert!(matches!(cancelled, Err(Error::Invalid(_))));
        assert!(started.elapsed() < std::time::Duration::from_secs(1));
        drop(held);
        let mut callbacks = 0;
        assert!(
            Catalog::open_cancellable(&path, &warehouse, || {
                callbacks += 1;
                if callbacks == 3 {
                    Err(Error::Invalid("cancelled after acquisition".into()))
                } else {
                    Ok(())
                }
            })
            .is_err()
        );
        assert!(Catalog::open(&path, &warehouse).is_ok());
    }
    #[test]
    fn transaction_publishes_together_and_rolls_back_on_action_or_validation_failure() {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("catalog.json");
        let warehouse = dir.path().join("warehouse");
        let mut catalog = Catalog::open(&path, &warehouse).unwrap();
        let original = fs::read(&path).unwrap();
        let result = catalog.transaction::<_, Error>(|catalog| {
            catalog.create_database("first", None, false)?;
            assert_eq!(fs::read(&path).unwrap(), original);
            catalog.create_database("first", None, false)?;
            Ok(())
        });
        assert!(matches!(result, Err(Error::AlreadyExists(_))));
        assert!(catalog.database("first").is_none());
        assert_eq!(fs::read(&path).unwrap(), original);
        assert!(
            catalog
                .transaction::<_, Error>(|catalog| {
                    catalog.database_mut("default").unwrap().location = PathBuf::new();
                    Ok(())
                })
                .is_err()
        );
        assert!(
            !catalog
                .database("default")
                .unwrap()
                .location
                .as_os_str()
                .is_empty()
        );
        catalog
            .transaction::<_, Error>(|catalog| {
                catalog.create_database("first", None, false)?;
                catalog.create_database("second", None, false)?;
                Ok(())
            })
            .unwrap();
        drop(catalog);
        let reopened = Catalog::open(&path, &warehouse).unwrap();
        assert!(reopened.database("first").is_some());
        assert!(reopened.database("second").is_some());
    }
    #[test]
    fn persists_catalog_and_normalizes_lookup() {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("meta.json");
        let warehouse = dir.path().join("warehouse");
        let mut c = Catalog::open(&path, &warehouse).unwrap();
        c.register_table(
            "DEFAULT",
            Table {
                metadata: Default::default(),
                name: "Events".into(),
                format: StorageFormat::TextFile,
                columns: vec![Column {
                    name: "id".into(),
                    data_type: DataType::Int,
                }],
                location: warehouse.join("default.db/events"),
                properties: BTreeMap::new(),
                external: false,
                partition_keys: vec![],
                partitions: vec![],
            },
            false,
        )
        .unwrap();
        drop(c);
        let mut legacy: serde_json::Value =
            serde_json::from_slice(&fs::read(&path).unwrap()).unwrap();
        legacy["databases"]["default"]["tables"]["events"]
            .as_object_mut()
            .unwrap()
            .remove("format");
        fs::write(&path, serde_json::to_vec(&legacy).unwrap()).unwrap();
        let loaded = Catalog::open(&path, &warehouse).unwrap();
        assert!(loaded.table("default", "events").is_some());
        assert_eq!(
            loaded.table("default", "events").unwrap().format,
            StorageFormat::TextFile
        );
        assert_eq!(
            loaded
                .table("default", "events")
                .unwrap()
                .data_path()
                .file_name()
                .unwrap(),
            "data.tsv"
        );
    }
    #[test]
    fn rejects_duplicate_columns() {
        let dir = tempfile::tempdir().unwrap();
        let mut c = Catalog::open(dir.path().join("meta"), dir.path().join("wh")).unwrap();
        let error = c
            .register_table(
                "default",
                Table {
                    metadata: Default::default(),
                    name: "x".into(),
                    format: StorageFormat::TextFile,
                    columns: vec![
                        Column {
                            name: "a".into(),
                            data_type: DataType::Int,
                        },
                        Column {
                            name: "A".into(),
                            data_type: DataType::String,
                        },
                    ],
                    location: dir.path().join("table"),
                    properties: BTreeMap::new(),
                    external: false,
                    partition_keys: vec![],
                    partitions: vec![],
                },
                false,
            )
            .unwrap_err();
        assert!(error.to_string().contains("duplicate"));
    }

    #[test]
    fn registration_does_not_create_external_storage() {
        let dir = tempfile::tempdir().unwrap();
        let location = dir.path().join("external");
        let mut catalog = Catalog::open(dir.path().join("meta"), dir.path().join("wh")).unwrap();
        catalog
            .register_table(
                "default",
                Table {
                    metadata: Default::default(),
                    name: "events".into(),
                    format: StorageFormat::TextFile,
                    columns: vec![Column {
                        name: "id".into(),
                        data_type: DataType::Int,
                    }],
                    location: location.clone(),
                    properties: BTreeMap::new(),
                    external: true,
                    partition_keys: vec![],
                    partitions: vec![],
                },
                false,
            )
            .unwrap();
        assert!(!location.exists());
        assert!(catalog.table("default", "events").unwrap().external);
        assert!(catalog.drop_database("default", false).is_err());
    }

    #[test]
    fn catalog_lock_covers_read_modify_write() {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("meta.json");
        let warehouse = dir.path().join("wh");
        let mut first = Catalog::open(&path, &warehouse).unwrap();
        let (started_tx, started_rx) = std::sync::mpsc::channel();
        let (done_tx, done_rx) = std::sync::mpsc::channel();
        let worker_path = path.clone();
        let worker_warehouse = warehouse.clone();
        let worker = std::thread::spawn(move || {
            started_tx.send(()).unwrap();
            let mut second = Catalog::open(worker_path, worker_warehouse).unwrap();
            assert!(second.database("first").is_some());
            second.create_database("second", None, false).unwrap();
            done_tx.send(()).unwrap();
        });
        started_rx.recv().unwrap();
        assert!(
            done_rx
                .recv_timeout(std::time::Duration::from_millis(50))
                .is_err()
        );
        first.create_database("first", None, false).unwrap();
        drop(first);
        done_rx
            .recv_timeout(std::time::Duration::from_secs(5))
            .unwrap();
        worker.join().unwrap();
        let loaded = Catalog::open(path, warehouse).unwrap();
        assert!(loaded.database("first").is_some());
        assert!(loaded.database("second").is_some());
    }

    #[test]
    fn rejects_malformed_catalog_without_rewriting_it() {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("meta.json");
        let warehouse = dir.path().join("warehouse");
        let mut catalog = Catalog::open(&path, &warehouse).unwrap();
        catalog
            .register_table(
                "default",
                Table {
                    metadata: Default::default(),
                    name: "events".into(),
                    format: StorageFormat::TextFile,
                    columns: vec![Column {
                        name: "id".into(),
                        data_type: DataType::Int,
                    }],
                    location: dir.path().join("events"),
                    properties: BTreeMap::new(),
                    external: true,
                    partition_keys: vec![Column {
                        name: "day".into(),
                        data_type: DataType::String,
                    }],
                    partitions: vec![Partition {
                        metadata: Default::default(),
                        values: vec!["today".into()],
                        location: dir.path().join("today"),
                    }],
                },
                false,
            )
            .unwrap();
        let original = serde_json::to_value(&catalog).unwrap();
        drop(catalog);

        let mut invalid = Vec::new();
        let mut data = original.clone();
        data["databases"].as_object_mut().unwrap().remove("default");
        invalid.push(data);
        let mut data = original.clone();
        let database = data["databases"]
            .as_object_mut()
            .unwrap()
            .remove("default")
            .unwrap();
        data["databases"]["Default"] = database;
        invalid.push(data);
        let mut data = original.clone();
        data["databases"]["default"]["name"] = serde_json::json!("default ");
        invalid.push(data);
        let mut data = original.clone();
        data["databases"]["default"]["location"] = serde_json::json!("");
        invalid.push(data);
        let mut data = original.clone();
        data["databases"]["default"]["tables"]["events"]["name"] = serde_json::json!("other");
        invalid.push(data);
        let mut data = original.clone();
        data["databases"]["default"]["tables"]["events"]["partition_keys"][0]["name"] =
            serde_json::json!("ID");
        invalid.push(data);
        let mut data = original.clone();
        data["databases"]["default"]["tables"]["events"]["partitions"][0]["values"] =
            serde_json::json!([]);
        invalid.push(data);
        let mut data = original.clone();
        let partition = data["databases"]["default"]["tables"]["events"]["partitions"][0].clone();
        data["databases"]["default"]["tables"]["events"]["partitions"]
            .as_array_mut()
            .unwrap()
            .push(partition);
        invalid.push(data);
        let mut data = original;
        data["unexpected"] = serde_json::json!("must not be silently removed");
        invalid.push(data);

        for data in invalid {
            let content = serde_json::to_vec(&data).unwrap();
            fs::write(&path, &content).unwrap();
            assert!(Catalog::open(&path, &warehouse).is_err(), "{data}");
            assert_eq!(fs::read(&path).unwrap(), content);
        }
        let duplicate_keys = br#"{"version":1,"databases":{"default":{"name":"default","location":"wh"},"default":{"name":"default","location":"wh"}}}"#;
        fs::write(&path, duplicate_keys).unwrap();
        assert!(
            Catalog::open(&path, &warehouse)
                .unwrap_err()
                .to_string()
                .contains("duplicate map key")
        );
        assert_eq!(fs::read(&path).unwrap(), duplicate_keys);
    }

    #[test]
    fn partition_names_encode_warehouse_separators_and_preserve_unicode() {
        let table = Table {
            metadata: Default::default(),
            name: "events".into(),
            format: StorageFormat::TextFile,
            columns: vec![],
            location: "unused".into(),
            properties: BTreeMap::new(),
            external: true,
            partition_keys: vec![Column {
                name: "day".into(),
                data_type: DataType::String,
            }],
            partitions: vec![],
        };
        assert_eq!(
            partition_name(&table, &["a b/c=d%\t中文".into()]),
            "day=a%20b%2Fc%3Dd%25%09中文"
        );
    }

    #[test]
    fn storage_formats_roundtrip_and_choose_their_data_filename() {
        for (format, filename) in [
            (StorageFormat::TextFile, "data.tsv"),
            (StorageFormat::Orc, "data.orc"),
            (StorageFormat::Parquet, "data.parquet"),
        ] {
            let table = Table {
                metadata: Default::default(),
                name: "events".into(),
                format,
                columns: vec![Column {
                    name: "id".into(),
                    data_type: DataType::Int,
                }],
                location: "warehouse/events".into(),
                properties: BTreeMap::new(),
                external: false,
                partition_keys: vec![],
                partitions: vec![],
            };
            let decoded: Table =
                serde_json::from_str(&serde_json::to_string(&table).unwrap()).unwrap();
            assert_eq!(decoded.format, format);
            assert_eq!(decoded.data_path(), table.location.join(filename));
        }
    }
}
