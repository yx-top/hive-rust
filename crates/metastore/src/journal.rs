//! Write-ahead recovery for multi-file managed-table statements.
//!
//! An intent is durable before the first target rename. Backups remain until a
//! catalog replacement containing the intent ID is durable. Recovery rolls back
//! uncommitted intents and only cleans committed ones. It never follows paths
//! supplied by a journal: targets are derived from validated catalog objects.
use super::*;
use sha2::{Digest, Sha256};
use std::{collections::BTreeSet, io::Read};

/// A fully written, synced statement-local file. Its caller retains ownership.
#[derive(Debug)]
pub struct PreparedFile {
    pub values: Vec<String>,
    pub staged: PathBuf,
}

#[derive(Debug, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
struct Intent {
    version: u32,
    id: String,
    database: String,
    table: String,
    database_location: PathBuf,
    before: Table,
    after: Table,
    entries: Vec<Entry>,
}
#[derive(Debug, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
struct Entry {
    values: Vec<String>,
    old: Option<String>,
    new: String,
}

fn invalid(message: impl Into<String>) -> Error {
    Error::Invalid(message.into())
}
fn path_io<T>(path: &Path, result: std::io::Result<T>) -> Result<T> {
    result.map_err(|error| io_error(path, error))
}
fn exists(path: &Path) -> Result<bool> {
    match fs::symlink_metadata(path) {
        Ok(_) => Ok(true),
        Err(error) if error.kind() == std::io::ErrorKind::NotFound => Ok(false),
        Err(error) => Err(io_error(path, error)),
    }
}
fn real_file(path: &Path) -> Result<()> {
    let metadata = path_io(path, fs::symlink_metadata(path))?;
    reject_reparse(path, &metadata)?;
    if !metadata.file_type().is_file() {
        return Err(invalid(format!(
            "journal path is not a regular file: {}",
            path.display()
        )));
    }
    Ok(())
}
fn real_dir(path: &Path) -> Result<()> {
    let metadata = path_io(path, fs::symlink_metadata(path))?;
    reject_reparse(path, &metadata)?;
    if !metadata.file_type().is_dir() {
        return Err(invalid(format!(
            "journal path is not a real directory: {}",
            path.display()
        )));
    }
    Ok(())
}
fn reject_reparse(_path: &Path, _metadata: &fs::Metadata) -> Result<()> {
    #[cfg(windows)]
    {
        use std::os::windows::fs::MetadataExt;
        if _metadata.file_attributes() & 0x400 != 0 {
            return Err(invalid(format!(
                "journal refuses a reparse point: {}",
                _path.display()
            )));
        }
    }
    Ok(())
}
fn digest(path: &Path) -> Result<String> {
    real_file(path)?;
    let mut file = path_io(path, File::open(path))?;
    let mut hash = Sha256::new();
    let mut bytes = [0u8; 65536];
    loop {
        let count = path_io(path, file.read(&mut bytes))?;
        if count == 0 {
            break;
        }
        hash.update(&bytes[..count]);
    }
    Ok(format!("{:x}", hash.finalize()))
}
fn ensure_digest(path: &Path, expected: &str) -> Result<()> {
    if digest(path)? != expected {
        return Err(invalid(format!(
            "journal checksum mismatch: {}",
            path.display()
        )));
    }
    Ok(())
}

/// Flush directory entries where the operating system supports this operation.
/// Windows exposes no supported FlushFileBuffers operation on directory handles;
/// files themselves are synced and rename completion is used on that platform.
pub(super) fn sync_directory(path: &Path) -> Result<()> {
    #[cfg(not(windows))]
    {
        path_io(
            path,
            File::open(path).and_then(|directory| directory.sync_all()),
        )
    }
    #[cfg(windows)]
    {
        use std::os::windows::fs::OpenOptionsExt;
        let directory = path_io(
            path,
            fs::OpenOptions::new()
                .read(true)
                .custom_flags(0x02000000)
                .open(path),
        )?;
        match directory.sync_all() {
            Ok(()) => Ok(()),
            Err(error) if matches!(error.raw_os_error(), Some(1 | 5 | 6 | 50)) => Ok(()),
            Err(error) => Err(io_error(path, error)),
        }
    }
}
fn copy_sync(source: &Path, target: &Path) -> Result<()> {
    real_file(source)?;
    let mut input = path_io(source, File::open(source))?;
    let mut output = path_io(
        target,
        fs::OpenOptions::new()
            .write(true)
            .create_new(true)
            .open(target),
    )?;
    path_io(target, std::io::copy(&mut input, &mut output))?;
    path_io(target, output.sync_all())
}
fn prepared_copy(source: &Path, destination: &Path) -> Result<()> {
    let mut name = destination.as_os_str().to_os_string();
    name.push(".tmp");
    let temporary = PathBuf::from(name);
    copy_sync(source, &temporary)?;
    rename_file(&temporary, destination, false)
}
pub(super) fn rename_file(source: &Path, target: &Path, replace: bool) -> Result<()> {
    #[cfg(windows)]
    {
        // The dependency encapsulates platform FFI; this workspace forbids unsafe
        // code. Its Win32 implementation requests MOVEFILE_WRITE_THROUGH.
        if replace {
            path_io(target, atomicwrites::replace_atomic(source, target))
        } else {
            path_io(target, atomicwrites::move_atomic(source, target))
        }
    }
    #[cfg(not(windows))]
    {
        if replace {
            path_io(target, fs::rename(source, target))
        } else {
            path_io(target, fs::hard_link(source, target))?;
            path_io(source, fs::remove_file(source))
        }
    }
}
fn sync_ancestors(directory: &Path, root: &Path) -> Result<()> {
    for parent in directory.ancestors() {
        sync_directory(parent)?;
        if parent == root {
            return Ok(());
        }
    }
    Err(invalid("journal ancestor escapes root"))
}
fn root(database: &Database, table: &Table) -> Result<PathBuf> {
    if table.external
        || table.location.parent() != Some(database.location.as_path())
        || !table
            .location
            .file_name()
            .is_some_and(|name| name.to_string_lossy().starts_with("hive-"))
    {
        return Err(invalid(
            "file transactions require an owned managed-table directory",
        ));
    }
    real_dir(&database.location)?;
    real_dir(&table.location)?;
    let db = path_io(&database.location, fs::canonicalize(&database.location))?;
    let table = path_io(&table.location, fs::canonicalize(&table.location))?;
    if table.parent() != Some(db.as_path()) {
        return Err(invalid("managed table escapes database directory"));
    }
    Ok(table)
}
fn target(root: &Path, table: &Table, values: &[String]) -> Result<PathBuf> {
    if values.len() != table.partition_keys.len() {
        return Err(invalid("journal partition key count mismatch"));
    }
    let directory = if values.is_empty() {
        root.to_owned()
    } else {
        root.join(partition_name(table, values))
    };
    let mut current = root.to_owned();
    for component in directory
        .strip_prefix(root)
        .map_err(|_| invalid("journal target escapes table"))?
    {
        current.push(component);
        real_dir(&current)?;
    }
    let canonical = path_io(&directory, fs::canonicalize(&directory))?;
    if canonical != directory {
        return Err(invalid("journal directory resolves outside managed table"));
    }
    Ok(directory.join(table.format.filename()))
}
fn metadata_has(table: &Table, values: &[String]) -> bool {
    values.is_empty() || table.partitions.iter().any(|part| part.values == values)
}
pub(super) fn pending(path: &Path) -> Result<bool> {
    let mut name = path.as_os_str().to_os_string();
    name.push(".managed-journal.json");
    exists(&PathBuf::from(name))
}
fn journal_path(catalog: &Catalog) -> PathBuf {
    let mut name = catalog.path.as_os_str().to_os_string();
    name.push(".managed-journal.json");
    PathBuf::from(name)
}
fn catalog_parent(catalog: &Catalog) -> &Path {
    catalog
        .path
        .parent()
        .filter(|p| !p.as_os_str().is_empty())
        .unwrap_or_else(|| Path::new("."))
}
#[cfg(test)]
std::thread_local! {static FAIL_PHASE:std::cell::RefCell<Option<String>>=const {std::cell::RefCell::new(None)};}
fn checkpoint(_phase: &str) -> Result<()> {
    #[cfg(test)]
    if std::env::var("HIVE_TEST_JOURNAL_EXIT").ok().as_deref() == Some(_phase) {
        std::process::exit(86)
    }
    #[cfg(test)]
    if FAIL_PHASE.with(|phase| phase.borrow().as_deref() == Some(_phase)) {
        FAIL_PHASE.with(|phase| {
            phase.borrow_mut().take();
        });
        return Err(io_error(
            Path::new(_phase),
            std::io::Error::other("injected journal I/O failure"),
        ));
    }
    Ok(())
}

impl Catalog {
    /// Publish all prepared files and new partitions as a recoverable statement.
    /// On restart `open` completes recovery before any reader can acquire the lock.
    pub fn publish_managed_files(
        &mut self,
        db: &str,
        name: &str,
        files: Vec<PreparedFile>,
        partitions: Vec<Partition>,
    ) -> Result<()> {
        self.ensure_writable()?;
        if self.deferred_save {
            return Err(invalid("file transactions cannot be nested"));
        }
        self.recover_managed_files()?;
        if files.is_empty() {
            if !partitions.is_empty() {
                return Err(invalid("new partitions require prepared files"));
            }
            return Ok(());
        }
        let database = self
            .database(db)
            .ok_or_else(|| Error::NotFound(db.into()))?;
        let before = self
            .table(db, name)
            .ok_or_else(|| Error::NotFound(name.into()))?
            .clone();
        let root = root(database, &before)?;
        let mut after = before.clone();
        after.partitions.extend(partitions);
        validate_table(&after)?;
        let mut seen = BTreeSet::new();
        let mut entries = Vec::new();
        for file in &files {
            if !seen.insert(file.values.clone()) || !metadata_has(&after, &file.values) {
                return Err(invalid("duplicate or unregistered journal partition"));
            }
            let target = target(&root, &before, &file.values)?;
            real_file(&file.staged)?;
            let source_parent = file
                .staged
                .parent()
                .ok_or_else(|| invalid("staged file has no directory"))?;
            if path_io(source_parent, fs::canonicalize(source_parent))? != target.parent().unwrap()
                || !file
                    .staged
                    .file_name()
                    .is_some_and(|s| s.to_string_lossy().starts_with(".hive-"))
            {
                return Err(invalid("staged file is outside its managed partition"));
            }
            let old = if metadata_has(&before, &file.values) {
                Some(digest(&target)?)
            } else {
                if exists(&target)? {
                    return Err(invalid("refusing to replace an unregistered data file"));
                }
                None
            };
            entries.push(Entry {
                values: file.values.clone(),
                old,
                new: digest(&file.staged)?,
            });
            sync_ancestors(target.parent().unwrap(), &root)?;
        }
        for part in &after.partitions {
            if !metadata_has(&before, &part.values) && !seen.contains(&part.values) {
                return Err(invalid("new partition has no staged data file"));
            }
            let expected = target(&root, &after, &part.values)?;
            let actual = path_io(&part.location, fs::canonicalize(&part.location))?;
            if actual != expected.parent().unwrap() {
                return Err(invalid("partition location differs from owned path"));
            }
        }
        let temporary = path_io(
            &root,
            tempfile::Builder::new()
                .prefix(".hive-journal-")
                .tempdir_in(&root),
        )?;
        let id = temporary
            .path()
            .file_name()
            .unwrap()
            .to_str()
            .ok_or_else(|| invalid("non-UTF8 journal ID"))?
            .to_owned();
        if self.file_commit.as_deref() == Some(&id) {
            return Err(invalid("journal identity collision; retry the statement"));
        }
        let intent = Intent {
            version: 1,
            id,
            database: key(db),
            table: key(name),
            database_location: database.location.clone(),
            before,
            after,
            entries,
        };
        // Intent precedes backup preparation; recovery permits missing backups only
        // when the original target already has its verified old contents.
        sync_directory(&root)?;
        self.write_intent(&intent)?;
        let work = temporary.keep();
        checkpoint("intent")?;
        let before_databases = self.databases.clone();
        let before_commit = self.file_commit.clone();
        let outcome = (|| {
            for (i, (entry, file)) in intent.entries.iter().zip(&files).enumerate() {
                let target = target(&root, &intent.before, &entry.values)?;
                if let Some(old) = &entry.old {
                    ensure_digest(&target, old)?;
                    let backup = work.join(format!("{i}.old"));
                    prepared_copy(&target, &backup)?;
                    ensure_digest(&backup, old)?;
                }
                let new = work.join(format!("{i}.new"));
                prepared_copy(&file.staged, &new)?;
                ensure_digest(&new, &entry.new)?;
                checkpoint(&format!("prepared-{i}"))?;
            }
            sync_directory(&work)?;
            sync_directory(&root)?;
            for (i, entry) in intent.entries.iter().enumerate() {
                let target = target(&root, &intent.before, &entry.values)?;
                if let Some(old) = &entry.old {
                    ensure_digest(&target, old)?;
                } else if exists(&target)? {
                    return Err(invalid("unregistered target appeared during publication"));
                }
                rename_file(&work.join(format!("{i}.new")), &target, entry.old.is_some())?;
                sync_directory(target.parent().unwrap())?;
                checkpoint(&format!("published-{i}"))?;
            }
            *self
                .table_mut(db, name)
                .ok_or_else(|| invalid("table disappeared"))? = intent.after.clone();
            self.file_commit = Some(intent.id.clone());
            self.save()?;
            sync_directory(catalog_parent(self))?;
            checkpoint("catalog")?;
            Ok(())
        })();
        if let Err(error) = outcome {
            // A directory-sync error can occur after catalog rename. The durable
            // catalog, rather than the return value of save(), decides recovery.
            let persisted = self.authoritative_snapshot()?;
            self.databases = before_databases;
            self.file_commit = before_commit;
            if persisted.file_commit.as_deref() == Some(&intent.id) {
                self.databases = persisted.databases;
                self.file_commit = persisted.file_commit;
                self.recover_managed_files()?;
                return Err(invalid(format!(
                    "managed-file transaction committed despite an error: {error}"
                )));
            }
            self.recover_managed_files()?;
            return Err(error);
        }
        self.recover_managed_files().map_err(|error| {
            invalid(format!(
                "managed-file transaction committed; recovery cleanup remains pending: {error}"
            ))
        })
    }

    fn write_intent(&self, intent: &Intent) -> Result<()> {
        let path = journal_path(self);
        if exists(&path)? {
            return Err(invalid("an unresolved managed-file journal already exists"));
        }
        let parent = catalog_parent(self);
        let mut file = path_io(
            parent,
            tempfile::Builder::new()
                .prefix(".hive-intent-")
                .tempfile_in(parent),
        )?;
        let bytes = serde_json::to_vec(intent)?;
        if bytes.len() > 64 * 1024 * 1024 {
            return Err(invalid("managed-file journal exceeds 64 MiB"));
        }
        let staged_path = file.path().to_owned();
        path_io(&staged_path, file.write_all(&bytes))?;
        path_io(file.path(), file.as_file().sync_all())?;
        rename_file(file.path(), &path, false)?;
        sync_directory(parent)
    }

    pub(super) fn recover_managed_files(&mut self) -> Result<()> {
        let path = journal_path(self);
        if !exists(&path)? {
            return Ok(());
        }
        real_file(&path)?;
        if path_io(&path, fs::metadata(&path))?.len() > 64 * 1024 * 1024 {
            return Err(invalid("managed-file journal exceeds 64 MiB"));
        }
        let intent: Intent = serde_json::from_reader(path_io(&path, File::open(&path))?)?;
        if intent.version != 1
            || !intent.id.strip_prefix(".hive-journal-").is_some_and(|s| {
                !s.is_empty() && s.len() <= 64 && s.bytes().all(|b| b.is_ascii_alphanumeric())
            })
        {
            return Err(invalid("invalid managed-file journal identity"));
        }
        validate_table(&intent.before)?;
        validate_table(&intent.after)?;
        let committed = self.file_commit.as_deref() == Some(&intent.id);
        let expected = if committed {
            &intent.after
        } else {
            &intent.before
        };
        let database = self
            .database(&intent.database)
            .ok_or_else(|| invalid("journal database is missing"))?;
        let current = self
            .table(&intent.database, &intent.table)
            .ok_or_else(|| invalid("journal table is missing"))?;
        if current != expected
            || database.location != intent.database_location
            || intent.before.location != intent.after.location
            || intent.before.external
            || intent.after.external
        {
            return Err(invalid("journal ownership or catalog snapshot mismatch"));
        }
        let root = root(database, current)?;
        let work = root.join(&intent.id);
        if exists(&work)? {
            real_dir(&work)?;
        }
        let mut seen = BTreeSet::new();
        // Check the entire manifest before changing any target. Checksum mismatches
        // fail closed and leave backups and the intent available for inspection.
        for (i, entry) in intent.entries.iter().enumerate() {
            if !seen.insert(entry.values.clone())
                || !metadata_has(&intent.after, &entry.values)
                || metadata_has(&intent.before, &entry.values) != entry.old.is_some()
                || entry.new.len() != 64
                || !entry.new.bytes().all(|b| b.is_ascii_hexdigit())
            {
                return Err(invalid("invalid managed-file journal entry"));
            }
            let target = target(&root, current, &entry.values)?;
            if committed {
                ensure_digest(&target, &entry.new)?;
            } else {
                let actual = if exists(&target)? {
                    Some(digest(&target)?)
                } else {
                    None
                };
                if actual.as_deref() != entry.old.as_deref()
                    && actual.as_deref() != Some(&entry.new)
                    && actual.is_some()
                {
                    return Err(invalid(
                        "recovery refuses to replace an unexpected data file",
                    ));
                }
                if let Some(old) = &entry.old {
                    if actual.as_deref() != Some(old) {
                        ensure_digest(&work.join(format!("{i}.old")), old)?;
                    }
                }
            }
            for (suffix, hash) in [("old", entry.old.as_ref()), ("new", Some(&entry.new))] {
                let file = work.join(format!("{i}.{suffix}"));
                if exists(&file)? {
                    let hash = hash.ok_or_else(|| invalid("unexpected journal backup"))?;
                    ensure_digest(&file, hash)?;
                }
            }
        }
        if !committed {
            for (i, entry) in intent.entries.iter().enumerate() {
                let target = target(&root, current, &entry.values)?;
                if let Some(old) = &entry.old {
                    if !exists(&target)? || digest(&target)? != *old {
                        let backup = work.join(format!("{i}.old"));
                        let restore = work.join(format!("{i}.restore.tmp"));
                        if exists(&restore)? {
                            real_file(&restore)?;
                            path_io(&restore, fs::remove_file(&restore))?;
                        }
                        copy_sync(&backup, &restore)?;
                        rename_file(&restore, &target, true)?;
                    }
                } else if exists(&target)? {
                    path_io(&target, fs::remove_file(&target))?;
                }
                sync_directory(target.parent().unwrap())?;
                checkpoint(&format!("restored-{i}"))?;
            }
        }
        // Remove only individually identified journal files. Unknown contents keep
        // the directory and cause an error; no recursive deletion is performed.
        if exists(&work)? {
            for i in 0..intent.entries.len() {
                for suffix in ["old", "new", "old.tmp", "new.tmp", "restore.tmp"] {
                    let file = work.join(format!("{i}.{suffix}"));
                    if exists(&file)? {
                        real_file(&file)?;
                        path_io(&file, fs::remove_file(&file))?;
                    }
                }
                checkpoint(&format!("cleanup-{i}"))?;
            }
            sync_directory(&work)?;
            path_io(&work, fs::remove_dir(&work))?;
            sync_directory(&root)?;
        }
        path_io(&path, fs::remove_file(&path))?;
        sync_directory(catalog_parent(self))
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::process::Command;

    fn setup(base: &Path) {
        let mut catalog = Catalog::open(base.join("catalog.json"), base.join("warehouse")).unwrap();
        let root = catalog
            .database("default")
            .unwrap()
            .location
            .join("hive-owned");
        fs::create_dir(&root).unwrap();
        let mut table = Table {
            metadata: Default::default(),
            name: "events".into(),
            columns: vec![Column {
                name: "id".into(),
                data_type: DataType::String,
            }],
            format: StorageFormat::TextFile,
            location: root.clone(),
            properties: BTreeMap::new(),
            external: false,
            partition_keys: vec![Column {
                name: "day".into(),
                data_type: DataType::String,
            }],
            partitions: vec![],
        };
        for value in ["a", "b", "c"] {
            let location = root.join(format!("day={value}"));
            fs::create_dir(&location).unwrap();
            fs::write(location.join(".hive-input"), format!("new-{value}")).unwrap();
            fs::OpenOptions::new()
                .write(true)
                .open(location.join(".hive-input"))
                .unwrap()
                .sync_all()
                .unwrap();
            if value != "c" {
                fs::write(location.join("data.tsv"), format!("old-{value}")).unwrap();
                table.partitions.push(Partition {
                    metadata: Default::default(),
                    values: vec![value.into()],
                    location,
                });
            }
        }
        catalog.register_table("default", table, false).unwrap();
        fs::write(base.join("external-sentinel"), b"never change").unwrap();
    }
    fn publish(base: &Path) -> Result<()> {
        let mut catalog = Catalog::open(base.join("catalog.json"), base.join("warehouse"))?;
        let root = catalog.table("default", "events").unwrap().location.clone();
        if catalog
            .table("default", "events")
            .unwrap()
            .partition_keys
            .is_empty()
        {
            return catalog.publish_managed_files(
                "default",
                "events",
                vec![PreparedFile {
                    values: vec![],
                    staged: root.join(".hive-input"),
                }],
                vec![],
            );
        }
        let files = ["a", "b", "c"]
            .into_iter()
            .map(|s| PreparedFile {
                values: vec![s.into()],
                staged: root.join(format!("day={s}/.hive-input")),
            })
            .collect();
        catalog.publish_managed_files(
            "default",
            "events",
            files,
            vec![Partition {
                metadata: Default::default(),
                values: vec!["c".into()],
                location: root.join("day=c"),
            }],
        )
    }
    #[test]
    fn crash_child() {
        let Ok(base) = std::env::var("HIVE_TEST_JOURNAL_BASE") else {
            return;
        };
        let base = Path::new(&base);
        if std::env::var("HIVE_TEST_JOURNAL_REOPEN").is_ok() {
            let _catalog =
                Catalog::open_read(base.join("catalog.json"), base.join("warehouse")).unwrap();
        } else {
            publish(base).unwrap();
        }
    }
    fn crash(base: &Path, phase: &str, reopen: bool) {
        let mut child = Command::new(std::env::current_exe().unwrap());
        child
            .args(["--exact", "journal::tests::crash_child", "--nocapture"])
            .env("HIVE_TEST_JOURNAL_BASE", base)
            .env("HIVE_TEST_JOURNAL_EXIT", phase);
        if reopen {
            child.env("HIVE_TEST_JOURNAL_REOPEN", "1");
        }
        let result = child.output().unwrap();
        assert_eq!(
            result.status.code(),
            Some(86),
            "phase {phase}: {} {}",
            String::from_utf8_lossy(&result.stdout),
            String::from_utf8_lossy(&result.stderr)
        );
    }
    fn verify(base: &Path, committed: bool) {
        for _ in 0..2 {
            let catalog = Catalog::open(base.join("catalog.json"), base.join("warehouse")).unwrap();
            let table = catalog.table("default", "events").unwrap();
            assert_eq!(table.partitions.len(), if committed { 3 } else { 2 });
            for s in ["a", "b", "c"] {
                let file = table.location.join(format!("day={s}/data.tsv"));
                if s == "c" && !committed {
                    assert!(!file.exists());
                } else {
                    assert_eq!(
                        fs::read_to_string(file).unwrap(),
                        format!("{}-{s}", if committed { "new" } else { "old" })
                    );
                }
            }
            assert!(!journal_path(&catalog).exists());
            assert!(!fs::read_dir(&table.location).unwrap().any(|entry| {
                entry
                    .unwrap()
                    .file_name()
                    .to_string_lossy()
                    .starts_with(".hive-journal-")
            }));
            assert_eq!(
                fs::read(base.join("external-sentinel")).unwrap(),
                b"never change"
            );
        }
    }
    #[test]
    fn abrupt_exit_recovers_every_publication_and_cleanup_boundary() {
        for phase in [
            "intent",
            "prepared-0",
            "prepared-1",
            "prepared-2",
            "published-0",
            "published-1",
            "published-2",
            "catalog",
            "cleanup-0",
            "cleanup-1",
            "cleanup-2",
        ] {
            let dir = tempfile::tempdir().unwrap();
            setup(dir.path());
            crash(dir.path(), phase, false);
            verify(
                dir.path(),
                phase == "catalog" || phase.starts_with("cleanup"),
            );
        }
    }
    #[test]
    fn recovery_can_itself_crash_and_resume_without_consuming_backups() {
        let dir = tempfile::tempdir().unwrap();
        setup(dir.path());
        crash(dir.path(), "published-2", false);
        crash(dir.path(), "restored-0", true);
        crash(dir.path(), "restored-1", true);
        verify(dir.path(), false);
    }
    #[test]
    fn interrupted_backup_copy_is_safe_to_discard() {
        let dir = tempfile::tempdir().unwrap();
        setup(dir.path());
        crash(dir.path(), "intent", false);
        let catalog_path = dir.path().join("catalog.json.managed-journal.json");
        let intent: Intent = serde_json::from_reader(File::open(catalog_path).unwrap()).unwrap();
        let work = intent.before.location.join(intent.id);
        fs::write(work.join("0.old.tmp"), b"incomplete backup").unwrap();
        fs::write(work.join("1.new.tmp"), b"incomplete new data").unwrap();
        verify(dir.path(), false);
    }
    #[test]
    fn unexpected_target_data_fails_closed_and_retains_backups() {
        let dir = tempfile::tempdir().unwrap();
        setup(dir.path());
        crash(dir.path(), "published-0", false);
        let path = dir.path().join("catalog.json.managed-journal.json");
        let intent: Intent = serde_json::from_reader(File::open(&path).unwrap()).unwrap();
        let target = intent.before.location.join("day=a/data.tsv");
        fs::write(&target, b"unowned replacement").unwrap();
        assert!(
            Catalog::open(
                dir.path().join("catalog.json"),
                dir.path().join("warehouse")
            )
            .is_err()
        );
        assert_eq!(fs::read(target).unwrap(), b"unowned replacement");
        assert!(
            intent
                .before
                .location
                .join(intent.id)
                .join("0.old")
                .exists()
        );
        assert!(path.exists());
    }
    #[test]
    fn unchanged_metadata_still_has_an_unambiguous_commit_decision() {
        for phase in ["published-0", "catalog"] {
            let dir = tempfile::tempdir().unwrap();
            setup(dir.path());
            {
                let mut catalog = Catalog::open(
                    dir.path().join("catalog.json"),
                    dir.path().join("warehouse"),
                )
                .unwrap();
                let table = catalog.table_mut("default", "events").unwrap();
                table.partition_keys.clear();
                table.partitions.clear();
                fs::write(table.location.join("data.tsv"), b"old-root").unwrap();
                fs::write(table.location.join(".hive-input"), b"new-root").unwrap();
                catalog.save().unwrap();
            }
            crash(dir.path(), phase, false);
            let catalog = Catalog::open(
                dir.path().join("catalog.json"),
                dir.path().join("warehouse"),
            )
            .unwrap();
            let table = catalog.table("default", "events").unwrap();
            assert_eq!(
                fs::read(table.data_path()).unwrap(),
                if phase == "catalog" {
                    b"new-root"
                } else {
                    b"old-root"
                }
            );
            assert_eq!(
                fs::read(table.location.join("day=a/data.tsv")).unwrap(),
                b"old-a"
            );
        }
    }
    #[test]
    fn external_and_out_of_scope_staging_are_rejected_before_intent() {
        let dir = tempfile::tempdir().unwrap();
        setup(dir.path());
        let mut catalog = Catalog::open(
            dir.path().join("catalog.json"),
            dir.path().join("warehouse"),
        )
        .unwrap();
        let external = dir.path().join("external-sentinel");
        assert!(
            catalog
                .publish_managed_files(
                    "default",
                    "events",
                    vec![PreparedFile {
                        values: vec!["a".into()],
                        staged: external.clone()
                    }],
                    vec![]
                )
                .is_err()
        );
        assert!(!journal_path(&catalog).exists());
        assert_eq!(fs::read(external).unwrap(), b"never change");
        let root = catalog.table("default", "events").unwrap().location.clone();
        catalog.table_mut("default", "events").unwrap().external = true;
        catalog.save().unwrap();
        assert!(
            catalog
                .publish_managed_files(
                    "default",
                    "events",
                    vec![PreparedFile {
                        values: vec!["a".into()],
                        staged: root.join("day=a/.hive-input")
                    }],
                    vec![]
                )
                .is_err()
        );
        assert_eq!(fs::read(root.join("day=a/data.tsv")).unwrap(), b"old-a");
    }
    #[test]
    fn injected_io_errors_restore_data_and_report_an_already_committed_statement() {
        for phase in [
            "prepared-0",
            "prepared-2",
            "published-0",
            "published-1",
            "published-2",
            "catalog",
            "cleanup-0",
        ] {
            let dir = tempfile::tempdir().unwrap();
            setup(dir.path());
            FAIL_PHASE.with(|p| *p.borrow_mut() = Some(phase.into()));
            let error = publish(dir.path()).unwrap_err();
            let committed = phase == "catalog" || phase.starts_with("cleanup");
            if committed {
                assert!(error.to_string().contains("committed"));
            }
            verify(dir.path(), committed);
        }
    }
    #[test]
    fn traversal_and_unknown_journal_contents_are_not_deleted() {
        let dir = tempfile::tempdir().unwrap();
        setup(dir.path());
        crash(dir.path(), "published-0", false);
        let path = dir.path().join("catalog.json.managed-journal.json");
        let mut intent: Intent = serde_json::from_reader(File::open(&path).unwrap()).unwrap();
        let work = intent.before.location.join(&intent.id);
        fs::write(work.join("unowned"), b"retain").unwrap();
        assert!(
            Catalog::open(
                dir.path().join("catalog.json"),
                dir.path().join("warehouse")
            )
            .is_err()
        );
        assert_eq!(fs::read(work.join("unowned")).unwrap(), b"retain");
        intent.id = "../../external-sentinel".into();
        fs::write(&path, serde_json::to_vec(&intent).unwrap()).unwrap();
        assert!(
            Catalog::open(
                dir.path().join("catalog.json"),
                dir.path().join("warehouse")
            )
            .is_err()
        );
        assert_eq!(
            fs::read(dir.path().join("external-sentinel")).unwrap(),
            b"never change"
        );
    }
}
