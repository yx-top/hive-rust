use crate::{columnar, filter::Filter, lookup, text};
use anyhow::{Context, Result, bail, ensure};
use hive_metastore::{Catalog, Partition, StorageFormat, Table, partition_name};
use hive_sql::Value;
use std::{
    fs::{self, File},
    io::{self, BufRead, BufReader, BufWriter, Seek, Write},
    path::{Path, PathBuf},
};
use tempfile::{Builder, NamedTempFile};

type RowWriter<'a> = dyn FnMut(&[Value]) -> Result<()> + 'a;

fn write_file(
    file: &mut File,
    table: &Table,
    previous: Option<&Path>,
    generate: impl FnOnce(&mut RowWriter<'_>) -> Result<()>,
) -> Result<()> {
    if table.format == StorageFormat::TextFile {
        let mut writer = BufWriter::new(file);
        if let Some(path) = previous {
            io::copy(&mut File::open(path)?, &mut writer)?;
        }
        generate(&mut |row| text::write(&mut writer, table, row))?;
        writer.flush()?;
        return Ok(());
    }
    columnar::write(file, table, |write| {
        if let Some(path) = previous {
            columnar::read(File::open(path)?, table, &mut |row| {
                crate::control::checkpoint()?;
                write(&row)?;
                Ok(true)
            })?;
        }
        generate(write)
    })
}

fn empty_file(table: &Table, directory: &Path) -> Result<()> {
    let mut staged = NamedTempFile::new_in(directory)?;
    write_file(staged.as_file_mut(), table, None, |_| Ok(()))?;
    staged.as_file().sync_all()?;
    staged.persist_noclobber(directory.join(table.format.filename()))?;
    Ok(())
}

fn external_location(value: &str) -> Result<PathBuf> {
    ensure!(!value.trim().is_empty(), "empty external LOCATION");
    if value.starts_with("webhdfs://") {
        return Ok(value.into());
    }
    let local = value.strip_prefix("file://").unwrap_or(value);
    ensure!(!local.trim().is_empty(), "empty local LOCATION");
    ensure!(
        !local.contains("://"),
        "expected a local path or webhdfs:// gateway URL"
    );
    Ok(std::path::absolute(local)?)
}

pub fn create(
    catalog: &mut Catalog,
    db: &str,
    mut table: Table,
    location: Option<String>,
) -> Result<()> {
    if table.format == StorageFormat::TextFile {
        text::validate_format(&table)?;
    }
    for (key, value) in &table.properties {
        if key.eq_ignore_ascii_case("transactional") {
            ensure!(
                value.eq_ignore_ascii_case("false")
                    || (!table.external && value.eq_ignore_ascii_case("true")),
                "transactional tables must be managed"
            );
        }
    }
    let database = catalog
        .database(db)
        .with_context(|| format!("unknown database {db}"))?;
    if table.external {
        table.location = external_location(&location.context("EXTERNAL TABLE requires LOCATION")?)?;
        catalog.register_table(db, table, false)?;
    } else {
        ensure!(
            location.is_none(),
            "custom LOCATION requires an EXTERNAL TABLE"
        );
        // A dropped name can be immediately reused without adopting orphaned data.
        let directory = Builder::new()
            .prefix("hive-")
            .tempdir_in(&database.location)?;
        table.location = directory.path().to_owned();
        if table.partition_keys.is_empty() {
            empty_file(&table, &table.location)?;
        }
        catalog.register_table(db, table, false)?;
        let _ = directory.keep();
    }
    Ok(())
}

fn check_directory(path: &Path) -> Result<()> {
    ensure!(
        path.symlink_metadata()?.is_dir(),
        "expected a real directory at {}",
        path.display()
    );
    Ok(())
}

pub(crate) fn check_managed(table: &Table, directory: &Path) -> Result<()> {
    check_directory(&table.location)?;
    let mut current = table.location.clone();
    for part in directory.strip_prefix(&table.location)? {
        current.push(part);
        check_directory(&current)?;
    }
    let file = directory.join(table.format.filename());
    ensure!(
        file.symlink_metadata()?.is_file(),
        "invalid managed data file {}",
        file.display()
    );
    Ok(())
}

pub fn drop_table(catalog: &mut Catalog, db: &str, name: &str, if_exists: bool) -> Result<()> {
    let Some(table) = catalog.table(db, name) else {
        catalog.drop_table(db, name, if_exists)?;
        return Ok(());
    };
    if table.external {
        catalog.drop_table(db, name, false)?;
        return Ok(());
    }
    let root = table.location.clone();
    let database = catalog.database(db).context("unknown database")?;
    ensure!(
        root.parent() == Some(database.location.as_path())
            && root
                .file_name()
                .is_some_and(|s| s.to_string_lossy().starts_with("hive-")),
        "unexpected managed table location"
    );
    check_directory(&database.location)?;
    check_directory(&root)?;
    let directories = if table.partition_keys.is_empty() {
        vec![root.clone()]
    } else {
        table
            .partitions
            .iter()
            .map(|p| p.location.clone())
            .collect()
    };
    for directory in &directories {
        check_managed(table, directory)?;
    }
    // Unlink the catalog reference first. Never recursively remove a user-supplied path.
    let filename = table.format.filename();
    catalog.drop_table(db, name, false)?;
    for dir in directories {
        fs::remove_file(dir.join(filename))
            .context("table dropped, failed to clean up data file")?;
        for ancestor in dir.ancestors().take_while(|p| *p != root) {
            if fs::remove_dir(ancestor).is_err() {
                break;
            }
        }
    }
    match fs::remove_dir(&root) {
        Err(e) if e.kind() == io::ErrorKind::DirectoryNotEmpty => Ok(()),
        other => Ok(other?),
    }
}

pub(crate) fn partition_spec(
    table: &Table,
    spec: Vec<(String, Value)>,
    location: Option<String>,
) -> Result<Partition> {
    ensure!(!table.partition_keys.is_empty(), "table is not partitioned");
    ensure!(
        spec.len() == table.partition_keys.len(),
        "expected all static partition keys"
    );
    let mut values = Vec::new();
    for key in &table.partition_keys {
        let (_, value) = spec
            .iter()
            .find(|(name, _)| name.eq_ignore_ascii_case(&key.name))
            .with_context(|| format!("missing partition key {}", key.name))?;
        ensure!(
            *value != Value::Null,
            "NULL static partitions are unsupported"
        );
        let value = text::coerce(value, &key.data_type)?.to_string();
        ensure!(
            !value.is_empty() && !value.ends_with('.'),
            "invalid partition value"
        );
        values.push(value);
    }
    let suffix = partition_name(table, &values);
    let location = if let Some(location) = location {
        ensure!(
            table.external,
            "partition LOCATION requires an external table"
        );
        external_location(&location)?
    } else if let Some(url) = table
        .location
        .to_str()
        .filter(|s| s.starts_with("webhdfs://"))
    {
        format!(
            "{}/{}",
            url.trim_end_matches('/'),
            suffix.replace('%', "%25")
        )
        .into()
    } else {
        table.location.join(suffix)
    };
    Ok(Partition {
        values,
        location,
        metadata: Default::default(),
    })
}

fn register_partition(
    catalog: &mut Catalog,
    db: &str,
    name: &str,
    partition: Partition,
) -> Result<()> {
    catalog
        .table_mut(db, name)
        .context("unknown table")?
        .partitions
        .push(partition);
    if let Err(error) = catalog.save() {
        catalog
            .table_mut(db, name)
            .context("unknown table")?
            .partitions
            .pop();
        return Err(error.into());
    }
    Ok(())
}

pub fn add_partition(
    catalog: &mut Catalog,
    db: &str,
    name: &str,
    spec: Vec<(String, Value)>,
    location: Option<String>,
    if_not_exists: bool,
) -> Result<()> {
    let table = lookup(catalog, db, name)?;
    let partition = partition_spec(table, spec, location)?;
    // Hive 4.2.1 PartitionUtils.validatePartitions with the HiveConf defaults.
    // Only ADD PARTITION rejects these, so existing partitions remain readable.
    for value in &partition.values {
        ensure!(
            !matches!(
                value.as_str(),
                "__HIVE_DEFAULT_PARTITION__" | "__HIVE_DEFAULT_ZOOKEEPER_PARTITION__"
            ) && ![
                "_INTERMEDIATE_ORIGINAL",
                "_INTERMEDIATE_ARCHIVED",
                "_INTERMEDIATE_EXTRACTED",
            ]
            .iter()
            .any(|suffix| value.ends_with(suffix)),
            "[Error 10111]: Partition value contains a reserved substring"
        );
    }
    if table
        .partitions
        .iter()
        .any(|p| p.values == partition.values)
    {
        ensure!(if_not_exists, "partition already exists");
        return Ok(());
    }
    if table.external {
        return register_partition(catalog, db, name, partition);
    }
    prepare_partition(table, &partition.location)?;
    let target = partition.location.join(table.format.filename());
    empty_file(table, &partition.location)?;
    register_published_partition(catalog, db, name, partition, &target)
}

fn register_published_partition(
    catalog: &mut Catalog,
    db: &str,
    name: &str,
    partition: Partition,
    target: &Path,
) -> Result<()> {
    if let Err(error) = register_partition(catalog, db, name, partition) {
        fs::remove_file(target).context("unable to remove unregistered partition file")?;
        return Err(error);
    }
    Ok(())
}

fn prepare_partition(table: &Table, directory: &Path) -> Result<()> {
    check_directory(&table.location)?;
    let mut current = table.location.clone();
    for component in directory.strip_prefix(&table.location)? {
        current.push(component);
        if let Err(error) = fs::create_dir(&current) {
            if error.kind() != io::ErrorKind::AlreadyExists {
                return Err(error.into());
            }
        }
        check_directory(&current)?;
    }
    Ok(())
}

/// Verify ownership before removing metadata, so rejected deletion preserves the partition.
pub fn validate_drop_partition(
    database: &hive_metastore::Database,
    table: &Table,
    partition: &Partition,
) -> Result<()> {
    if table.external {
        return Ok(());
    }
    ensure!(
        table.location.parent() == Some(&database.location)
            && table
                .location
                .file_name()
                .is_some_and(|s| s.to_string_lossy().starts_with("hive-"))
            && partition.location
                == table
                    .location
                    .join(partition_name(table, &partition.values)),
        "unexpected managed partition location"
    );
    check_directory(&database.location)?;
    check_managed(table, &partition.location)
}

/// Clean up a previously committed metadata removal using the same ownership checks.
pub fn cleanup_dropped_partition(
    database: &hive_metastore::Database,
    table: &Table,
    partition: &Partition,
) -> Result<()> {
    if table.external {
        return Ok(());
    }
    validate_drop_partition(database, table, partition)?;
    fs::remove_file(partition.location.join(table.format.filename()))
        .context("partition dropped, failed to clean up data file")?;
    for ancestor in partition
        .location
        .ancestors()
        .take_while(|p| *p != table.location)
    {
        if fs::remove_dir(ancestor).is_err() {
            break;
        }
    }
    Ok(())
}

pub fn drop_partition(
    catalog: &mut Catalog,
    db: &str,
    name: &str,
    values: &[String],
    delete_data: bool,
) -> Result<()> {
    let table = lookup(catalog, db, name)?;
    let index = table
        .partitions
        .iter()
        .position(|p| p.values == values)
        .context("unknown partition")?;
    let snapshot = if delete_data && !table.external {
        let database = catalog.database(db).context("unknown database")?;
        validate_drop_partition(database, table, &table.partitions[index])?;
        Some((
            database.clone(),
            table.clone(),
            table.partitions[index].clone(),
        ))
    } else {
        None
    };
    let removed = catalog
        .table_mut(db, name)
        .context("unknown table")?
        .partitions
        .remove(index);
    if let Err(error) = catalog.save() {
        catalog
            .table_mut(db, name)
            .context("unknown table")?
            .partitions
            .insert(index, removed);
        return Err(error.into());
    }
    if let Some((database, table, partition)) = snapshot {
        cleanup_dropped_partition(&database, &table, &partition)?;
    }
    Ok(())
}

/// The old data remains readable throughout INSERT SELECT, including self-overwrite.
/// A new partition becomes visible only once its complete file has been published.
pub fn insert(
    catalog: &mut Catalog,
    user: &str,
    db: &str,
    name: &str,
    spec: Vec<(String, Value)>,
    overwrite: bool,
    generate: impl FnOnce(&Catalog, &Table, &mut RowWriter<'_>) -> Result<()>,
) -> Result<()> {
    let table = lookup(catalog, db, name)?;
    ensure!(
        !table.external || !overwrite,
        "external INSERT OVERWRITE is unsupported"
    );
    let mut pending = None;
    let directory = if table.partition_keys.is_empty() {
        ensure!(spec.is_empty(), "table is not partitioned");
        table.location.clone()
    } else {
        let part = partition_spec(table, spec, None)?;
        if let Some(existing) = table.partitions.iter().find(|p| p.values == part.values) {
            ensure!(
                table.external || part.location == existing.location,
                "invalid partition path"
            );
            existing.location.clone()
        } else {
            ensure!(
                !table.external,
                "register the external partition with ALTER TABLE ADD PARTITION before writing"
            );
            prepare_partition(table, &part.location)?;
            let location = part.location.clone();
            pending = Some(part);
            location
        }
    };
    if table.external {
        let url = directory
            .to_str()
            .filter(|s| s.starts_with("webhdfs://"))
            .context("local external tables are read-only")?;
        let mut file = tempfile::tempfile()?;
        write_file(&mut file, table, None, |write| {
            generate(catalog, table, write)
        })?;
        file.rewind()?;
        crate::control::checkpoint()?;
        return hive_webhdfs::append_file(url, user, file);
    }
    if pending.is_none() {
        check_managed(table, &directory)?;
    }
    let target = directory.join(table.format.filename());
    let mut staged = Builder::new().prefix(".hive-").tempfile_in(&directory)?;
    let previous = (!overwrite && pending.is_none()).then_some(target.as_path());
    write_file(staged.as_file_mut(), table, previous, |write| {
        generate(catalog, table, write)
    })?;
    staged.as_file().sync_all()?;
    crate::control::checkpoint()?;
    let values = if let Some(partition) = &pending {
        partition.values.clone()
    } else if table.partition_keys.is_empty() {
        vec![]
    } else {
        table
            .partitions
            .iter()
            .find(|partition| partition.location == directory)
            .context("unknown managed partition directory")?
            .values
            .clone()
    };
    catalog.publish_managed_files(
        db,
        name,
        vec![hive_metastore::PreparedFile {
            values,
            staged: staged.path().to_owned(),
        }],
        pending.into_iter().collect(),
    )?;
    Ok(())
}

/// Native data has one base file per partition. There are no separate delta
/// files for minor compaction. Major compaction decodes and rewrites each base.
pub(crate) fn compact(catalog: &mut Catalog, db: &str, name: &str, major: bool) -> Result<()> {
    let table = lookup(catalog, db, name)?;
    ensure!(!table.external, "cannot compact external data");
    if !major {
        return Ok(());
    }
    let targets: Vec<_> = if table.partition_keys.is_empty() {
        vec![(&table.location, Vec::new())]
    } else {
        table
            .partitions
            .iter()
            .map(|p| (&p.location, p.values.clone()))
            .collect()
    };
    let mut staged = Vec::new();
    let mut prepared = Vec::new();
    for (dir, values) in targets {
        crate::control::checkpoint()?;
        check_managed(table, dir)?;
        let input = File::open(dir.join(table.format.filename()))?;
        let mut file = Builder::new().prefix(".hive-compact-").tempfile_in(dir)?;
        write_file(file.as_file_mut(), table, None, |write| {
            let mut copy = |row: Vec<Value>| {
                crate::control::checkpoint()?;
                write(&row)?;
                Ok(true)
            };
            if table.format == StorageFormat::TextFile {
                text::read(&mut BufReader::new(input), table, &mut copy)?;
            } else {
                columnar::read(input, table, &mut copy)?;
            }
            Ok(())
        })?;
        file.as_file().sync_all()?;
        prepared.push(hive_metastore::PreparedFile {
            values,
            staged: file.path().to_owned(),
        });
        staged.push(file);
    }
    crate::control::checkpoint()?;
    catalog.publish_managed_files(db, name, prepared, Vec::new())?;
    Ok(())
}

pub fn scan(
    table: &Table,
    user: &str,
    filter: &Filter,
    mut visit: impl FnMut(Vec<Value>) -> Result<bool>,
) -> Result<()> {
    let mut scan_location = |location: &Path, values: &[Value]| {
        let mut accept = |mut row: Vec<Value>| {
            crate::control::checkpoint()?;
            row.extend_from_slice(values);
            if filter.matches(&row) {
                visit(row)
            } else {
                Ok(true)
            }
        };
        if let Some(url) = location
            .to_str()
            .filter(|s| table.external && s.starts_with("webhdfs://"))
        {
            let mut keep_scanning = true;
            hive_webhdfs::scan(url, user, |reader: &mut dyn BufRead| {
                keep_scanning = if table.format == StorageFormat::TextFile {
                    text::read(reader, table, &mut accept)?
                } else {
                    // Columnar readers need random access to the footer and row groups.
                    let mut file = tempfile::tempfile()?;
                    io::copy(reader, &mut file)?;
                    file.rewind()?;
                    columnar::read_filtered(file, table, Some(filter), &mut accept)?
                };
                Ok(keep_scanning)
            })?;
            return Ok(keep_scanning);
        }
        let files = if table.external {
            local_files(location)?
        } else {
            check_managed(table, location)?;
            vec![location.join(table.format.filename())]
        };
        for path in files {
            crate::control::checkpoint()?;
            let file = File::open(&path)?;
            let result = if table.format == StorageFormat::TextFile {
                text::read(&mut BufReader::new(file), table, &mut accept)
            } else {
                columnar::read_filtered(file, table, Some(filter), &mut accept)
            };
            if !result.with_context(|| format!("scan {}", path.display()))? {
                return Ok(false);
            }
        }
        Ok::<_, anyhow::Error>(true)
    };
    if table.partition_keys.is_empty() {
        scan_location(&table.location, &[])?;
    } else {
        for partition in &table.partitions {
            crate::control::checkpoint()?;
            ensure!(
                partition.values.len() == table.partition_keys.len(),
                "invalid partition metadata"
            );
            let values = partition
                .values
                .iter()
                .zip(&table.partition_keys)
                .map(|(raw, key)| text::parse_field(raw, &key.data_type))
                .collect::<Result<Vec<_>>>()?;
            if filter.may_match_partition(&values) && !scan_location(&partition.location, &values)?
            {
                break;
            }
        }
    }
    Ok(())
}

mod dynamic;
pub(crate) use dynamic::{DynamicPartitions, publish_partitions, truncate};

fn local_files(path: &Path) -> Result<Vec<PathBuf>> {
    let metadata = path
        .symlink_metadata()
        .with_context(|| format!("read external location {}", path.display()))?;
    if metadata.is_file() {
        return Ok(vec![path.to_owned()]);
    }
    if !metadata.is_dir() {
        bail!("external LOCATION must be a regular file or directory");
    }
    let mut files = Vec::new();
    for entry in fs::read_dir(path)? {
        let entry = entry?;
        if entry.file_name().to_string_lossy().starts_with(['.', '_']) {
            continue;
        }
        ensure!(
            entry.file_type()?.is_file(),
            "external location contains a visible non-file entry"
        );
        ensure!(
            files.len() < 10_000,
            "external directory exceeds 10,000 files"
        );
        files.push(entry.path());
    }
    files.sort();
    Ok(files)
}
