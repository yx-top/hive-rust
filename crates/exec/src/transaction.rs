//! Optimistic transactions for native managed tables. A snapshot pins immutable
//! files using hard links. Every write in the engine replaces an inode, so readers
//! can keep using their old generation after the catalog lock has been released.
use crate::{Output, Session, control, storage};
use anyhow::{Context, Result, bail, ensure};
use hive_metastore::{Catalog, Table, partition_name};
use hive_sql::Statement;
use std::{
    collections::{BTreeMap, BTreeSet},
    fs,
    path::{Path, PathBuf},
};
use tempfile::{Builder, TempDir};

type Key = (String, String);

pub(super) struct Transaction {
    base: Catalog,
    staged: Catalog,
    dirs: BTreeMap<Key, TempDir>,
    dirty: BTreeSet<Key>,
    _workspace: TempDir,
    read_only: bool,
    aborted: bool,
}

fn locations(table: &Table) -> Vec<&Path> {
    if table.partition_keys.is_empty() {
        vec![&table.location]
    } else {
        table
            .partitions
            .iter()
            .map(|p| p.location.as_path())
            .collect()
    }
}

fn snapshot(table: &mut Table, db: &Path) -> Result<TempDir> {
    ensure!(
        table.location.parent() == Some(db)
            && db.symlink_metadata()?.is_dir()
            && table
                .location
                .file_name()
                .is_some_and(|v| v.to_string_lossy().starts_with("hive-")),
        "invalid managed table location"
    );
    let dir = Builder::new().prefix("hive-txn-").tempdir_in(db)?;
    for source in locations(table) {
        control::checkpoint()?;
        storage::check_managed(table, source)?;
        let relative = source.strip_prefix(&table.location)?;
        ensure!(
            relative
                .components()
                .all(|part| matches!(part, std::path::Component::Normal(_))),
            "invalid partition location"
        );
        let dst = dir.path().join(relative);
        fs::create_dir_all(&dst)?;
        let name = table.format.filename();
        fs::hard_link(source.join(name), dst.join(name))
            .context("transaction snapshots require hard links")?;
    }
    let partitions = table
        .partitions
        .iter()
        .map(|p| dir.path().join(partition_name(table, &p.values)))
        .collect::<Vec<_>>();
    for (partition, location) in table.partitions.iter_mut().zip(partitions) {
        ensure!(
            partition.location.strip_prefix(&table.location)?
                == location.strip_prefix(dir.path())?,
            "noncanonical partition location"
        );
        partition.location = location;
    }
    table.location = dir.path().to_path_buf();
    Ok(dir)
}

// Old files may still have snapshot links. Only unlink the exact catalog paths
// after successful publication. Foreign contents are never recursively removed.
fn retire(table: &Table) {
    for directory in locations(table) {
        if storage::check_managed(table, directory).is_err() {
            continue;
        }
        let _ = fs::remove_file(directory.join(table.format.filename()));
        for parent in directory.ancestors().take_while(|v| *v != table.location) {
            if fs::remove_dir(parent).is_err() {
                break;
            }
        }
    }
    let _ = fs::remove_dir(&table.location);
}

impl Transaction {
    pub(super) fn begin(catalog: &Catalog, read_only: bool) -> Result<Self> {
        let workspace = Builder::new()
            .prefix(".hive-snapshot-")
            .tempdir_in(catalog.warehouse())?;
        let path = workspace.path().join("snapshot.json");
        let base = catalog.detached(path.clone(), PathBuf::from(catalog.warehouse()));
        let mut staged = catalog.detached(path, PathBuf::from(catalog.warehouse()));
        let mut dirs = BTreeMap::new();
        for (db, database) in &mut staged.databases {
            // External locations do not participate in native snapshot isolation.
            database.tables.retain(|_, table| !table.external);
            for (name, table) in &mut database.tables {
                control::checkpoint()?;
                dirs.insert(
                    (db.clone(), name.clone()),
                    snapshot(table, &database.location)?,
                );
            }
        }
        staged.save()?;
        Ok(Self {
            base,
            staged,
            dirs,
            dirty: BTreeSet::new(),
            _workspace: workspace,
            read_only,
            aborted: false,
        })
    }
    pub(super) fn run(
        &mut self,
        session: &Session,
        statement: Statement,
        output: &mut Output<'_>,
        mutating: bool,
    ) -> Result<()> {
        ensure!(!self.aborted, "transaction is aborted, issue ROLLBACK");
        self.aborted = true;
        if mutating {
            ensure!(!self.read_only, "read-only transaction");
            let name = match &statement {
                Statement::Insert { name, .. }
                | Statement::InsertSelect { name, .. }
                | Statement::DynamicInsert { name, .. }
                | Statement::Truncate { name, .. } => name,
                _ => bail!("only managed DML, TRUNCATE and SELECT are supported in a transaction"),
            };
            let db = name.database.as_deref().unwrap_or(session.database());
            let key = (db.to_ascii_lowercase(), name.name.to_ascii_lowercase());
            ensure!(
                self.dirs.contains_key(&key),
                "transaction target is not a managed table"
            );
            self.dirty.insert(key);
        }
        session.execute_in(statement, output, &mut self.staged)?;
        self.aborted = false;
        Ok(())
    }
    pub(super) fn commit(mut self, session: &Session) -> Result<()> {
        ensure!(!self.aborted, "aborted transaction rolled back");
        if self.dirty.is_empty() {
            return Ok(());
        }
        let mut catalog = session.catalog(false)?;
        ensure!(
            self.base.snapshot_eq(&catalog),
            "serialization failure: concurrent modification, transaction rolled back"
        );
        control::checkpoint()?;
        let mut retired = Vec::new();
        for (db, name) in &self.dirty {
            let table = self
                .staged
                .table(db, name)
                .context("staged table disappeared")?;
            for location in locations(table) {
                storage::check_managed(table, location)?;
                #[cfg(unix)]
                for parent in location
                    .ancestors()
                    .take_while(|p| p.starts_with(&table.location))
                {
                    fs::File::open(parent)?.sync_all()?;
                }
            }
            #[cfg(unix)]
            fs::File::open(table.location.parent().context("missing database")?)?.sync_all()?;
            retired.push(catalog.table(db, name).context("missing table")?.clone());
        }
        control::checkpoint()?;
        // Disarm deletion before the durable catalog switch. A lost COMMIT
        // acknowledgement may leave an orphan but cannot lose committed rows.
        for key in &self.dirty {
            let _ = self
                .dirs
                .remove(key)
                .context("missing transaction files")?
                .keep();
        }
        let result = catalog.transaction(|cat| -> Result<()> {
            for (db, name) in &self.dirty {
                *cat.table_mut(db, name).context("missing target")? = self
                    .staged
                    .table(db, name)
                    .context("missing source")?
                    .clone();
            }
            Ok(())
        });
        if let Err(error) = result {
            if !matches!(
                error.downcast_ref::<hive_metastore::Error>(),
                Some(hive_metastore::Error::CommitUncertain)
            ) {
                return Err(error);
            }
            let durable = catalog
                .authoritative_snapshot()
                .context("transaction commit uncertain, check before retrying")?;
            ensure!(
                catalog.snapshot_eq(&durable),
                "transaction commit not confirmed, check before retrying"
            );
        }
        for old in &retired {
            retire(old)
        }
        Ok(())
    }
}
