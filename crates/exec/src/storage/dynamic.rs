//! Statement-local routing and publication for managed partition writes.
use super::*;
use std::collections::BTreeMap;

type Rows = Vec<Vec<Value>>;
pub(crate) type Writes = BTreeMap<Vec<String>, Rows>;

pub(crate) struct DynamicPartitions<'a> {
    table: &'a Table,
    fixed: Vec<(String, Value)>,
    keys: Vec<String>,
    groups: Writes,
    remaining: usize,
}

impl<'a> DynamicPartitions<'a> {
    pub(crate) fn new(
        table: &'a Table,
        fixed: Vec<(String, Value)>,
        keys: Vec<String>,
    ) -> Result<Self> {
        ensure!(!table.external, "dynamic inserts require a managed table");
        let names = fixed.iter().map(|(k, _)| k).chain(&keys);
        ensure!(
            table.partition_keys.len() == fixed.len() + keys.len()
                && table
                    .partition_keys
                    .iter()
                    .zip(names)
                    .all(|(c, k)| c.name.eq_ignore_ascii_case(k)),
            "expected all partition keys in declared order"
        );
        for ((_, v), c) in fixed.iter().zip(&table.partition_keys) {
            ensure!(*v != Value::Null, "NULL static partitions are unsupported");
            text::coerce(v, &c.data_type)?;
        }
        Ok(Self {
            table,
            fixed,
            keys,
            groups: Writes::new(),
            remaining: 128 * 1024 * 1024,
        })
    }

    pub(crate) fn width(&self) -> usize {
        self.table.columns.len() + self.keys.len()
    }

    pub(crate) fn push(&mut self, row: &[Value]) -> Result<()> {
        ensure!(
            row.len() == self.width(),
            "dynamic insert column count mismatch"
        );
        let bytes = 64
            + std::mem::size_of_val(row)
            + row
                .iter()
                .map(|v| if let Value::String(s) = v { s.len() } else { 0 })
                .sum::<usize>();
        self.remaining = self
            .remaining
            .checked_sub(bytes)
            .context("dynamic partition buffers exceed 128 MiB")?;
        let (values, partition) = row.split_at(self.table.columns.len());
        let mut spec = self.fixed.clone();
        spec.extend(self.keys.iter().cloned().zip(partition.iter().cloned()));
        let part = partition_spec(self.table, spec, None)?;
        ensure!(
            self.groups.len() < 1000 || self.groups.contains_key(&part.values),
            "dynamic insert exceeds 1000 partitions"
        );
        self.groups
            .entry(part.values)
            .or_default()
            .push(values.to_vec());
        Ok(())
    }

    pub(crate) fn finish(self) -> Writes {
        self.groups
    }
}

pub(crate) fn truncate(
    catalog: &mut Catalog,
    db: &str,
    name: &str,
    spec: Vec<(String, Value)>,
) -> Result<()> {
    let table = lookup(catalog, db, name)?;
    ensure!(!table.external, "cannot truncate an external table");
    let targets = if !spec.is_empty() {
        let part = partition_spec(table, spec, None)?;
        ensure!(
            table.partitions.iter().any(|p| p.values == part.values),
            "unknown partition"
        );
        Writes::from([(part.values, vec![])])
    } else if table.partition_keys.is_empty() {
        Writes::from([(vec![], vec![])])
    } else {
        table
            .partitions
            .iter()
            .map(|p| (p.values.clone(), vec![]))
            .collect()
    };
    publish_partitions(catalog, db, name, targets, true)
}

/// Stage every file before changing any published row. The statement lock keeps
/// concurrent clients out until both files and the catalog are visible.
pub(crate) fn publish_partitions(
    catalog: &mut Catalog,
    db: &str,
    name: &str,
    groups: Writes,
    overwrite: bool,
) -> Result<()> {
    if groups.is_empty() {
        return Ok(());
    }
    let table = lookup(catalog, db, name)?;
    ensure!(!table.external, "managed table required");
    check_directory(&table.location)?;
    let mut staged = Vec::new();
    let mut pending = Vec::new();
    for (values, rows) in groups {
        let values_for_file = values.clone();
        let location = if values.is_empty() {
            table.location.clone()
        } else {
            table.location.join(partition_name(table, &values))
        };
        let existing = values.is_empty() || table.partitions.iter().any(|p| p.values == values);
        let target = location.join(table.format.filename());
        let mut previous = None;
        if existing {
            check_managed(table, &location)?;
            previous = Some(target.clone());
        } else {
            prepare_partition(table, &location)?;
            pending.push(Partition {
                values,
                location: location.clone(),
                metadata: Default::default(),
            });
        }
        let mut tmp = Builder::new().prefix(".hive-").tempfile_in(location)?;
        let old = if overwrite { None } else { previous.as_deref() };
        write_file(tmp.as_file_mut(), table, old, |write| {
            for row in rows {
                crate::control::checkpoint()?;
                write(&row)?;
            }
            Ok(())
        })?;
        tmp.as_file().sync_all()?;
        staged.push((tmp, values_for_file));
    }
    let prepared = staged
        .iter()
        .map(|(file, values)| hive_metastore::PreparedFile {
            values: values.clone(),
            staged: file.path().to_owned(),
        })
        .collect();
    crate::control::checkpoint()?;
    catalog.publish_managed_files(db, name, prepared, pending)?;
    Ok(())
}
