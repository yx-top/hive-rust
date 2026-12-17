//! Stable sort with a bounded buffer and binary external merge. Temporary
//! files are unlinked on drop, including cancellation and disk-full errors.
use super::{Budget, SortSpec, Value, sort_order};
use anyhow::{Context, Result, ensure};
use std::{
    cmp::Ordering,
    fs::File,
    io::{BufReader, BufWriter, Read, Seek, Write},
    sync::Arc,
};

type Record = (Vec<Value>, Vec<Value>);
const MAX_RECORD: usize = 64 * 1024 * 1024;
const MAX_DISK: u64 = 8 * 1024 * 1024 * 1024;

struct Run {
    file: BufReader<File>,
    rows: usize,
    size: u64,
}
struct Writer {
    file: BufWriter<File>,
    rows: usize,
    size: u64,
}
impl Writer {
    fn new() -> Result<Self> {
        Ok(Self {
            file: BufWriter::new(tempfile::tempfile()?),
            rows: 0,
            size: 0,
        })
    }
    fn append(&mut self, row: &Record) -> Result<()> {
        let encoded = serde_json::to_vec(row)?;
        ensure!(encoded.len() <= MAX_RECORD, "sort spill row too large");
        self.size += 4 + encoded.len() as u64;
        ensure!(self.size <= MAX_DISK, "sort spill exceeds disk limit");
        self.file.write_all(&(encoded.len() as u32).to_le_bytes())?;
        self.file.write_all(&encoded)?;
        self.rows += 1;
        Ok(())
    }
    fn finish(mut self) -> Result<Run> {
        self.file.flush()?;
        let mut file = self.file.into_inner().map_err(|e| e.into_error())?;
        file.rewind()?;
        Ok(Run {
            file: BufReader::new(file),
            rows: self.rows,
            size: self.size,
        })
    }
}
impl Run {
    fn next(&mut self) -> Result<Option<Record>> {
        if self.rows == 0 {
            return Ok(None);
        }
        crate::control::checkpoint()?;
        let mut len = [0u8; 4];
        self.file.read_exact(&mut len)?;
        let len = u32::from_le_bytes(len) as usize;
        ensure!(len <= MAX_RECORD, "corrupt sort spill record");
        let mut bytes = vec![0; len];
        self.file.read_exact(&mut bytes)?;
        self.rows -= 1;
        Ok(Some(serde_json::from_slice(&bytes)?))
    }
    fn merge(mut self, mut right: Self, order: &[SortSpec]) -> Result<Self> {
        let mut result = Writer::new()?;
        let (mut a, mut b) = (self.next()?, right.next()?);
        while a.is_some() || b.is_some() {
            let left = match (&a, &b) {
                (Some(x), Some(y)) => sort_order(&x.1, &y.1, order) != Ordering::Greater,
                (Some(_), _) => true,
                _ => false,
            };
            if left {
                result.append(a.as_ref().context("missing left row")?)?;
                a = self.next()?;
            } else {
                result.append(b.as_ref().context("missing right row")?)?;
                b = right.next()?;
            }
        }
        result.finish()
    }
}
pub(super) struct Sorter {
    buffer: Vec<Record>,
    bytes: usize,
    runs: Vec<Option<Run>>,
    order: Arc<[SortSpec]>,
    threshold: usize,
    disk: u64,
}
impl Sorter {
    pub fn new(order: Arc<[SortSpec]>) -> Self {
        let threshold = std::env::var("HIVE_SORT_BUFFER_BYTES")
            .ok()
            .and_then(|s| s.parse::<usize>().ok())
            .unwrap_or(32 * 1024 * 1024)
            .clamp(4096, 64 * 1024 * 1024);
        Self {
            buffer: Vec::new(),
            bytes: 0,
            runs: vec![],
            order,
            threshold,
            disk: 0,
        }
    }
    pub fn push(&mut self, row: Vec<Value>, keys: Vec<Value>, budget: &mut Budget) -> Result<()> {
        let bytes = Budget::row_bytes(&row, 0) + Budget::row_bytes(&keys, 0);
        if !self.buffer.is_empty() && (self.bytes + bytes > self.threshold || bytes > budget.0) {
            self.spill(budget)?;
        }
        budget.0 = budget
            .0
            .checked_sub(bytes)
            .context("sort row exceeds memory budget")?;
        self.bytes += bytes;
        self.buffer.push((row, keys));
        Ok(())
    }
    fn spill(&mut self, budget: &mut Budget) -> Result<()> {
        self.buffer
            .sort_by(|a, b| sort_order(&a.1, &b.1, &self.order));
        let mut writer = Writer::new()?;
        for row in self.buffer.drain(..) {
            crate::control::checkpoint()?;
            writer.append(&row)?;
            ensure!(
                writer.size + self.disk <= MAX_DISK,
                "sort spill exceeds disk limit"
            );
        }
        budget.release(self.bytes)?;
        self.bytes = 0;
        let mut next = writer.finish()?;
        self.disk += next.size;
        for slot in &mut self.runs {
            if let Some(earlier) = slot.take() {
                next = earlier.merge(next, &self.order)?;
            } else {
                *slot = Some(next);
                return Ok(());
            }
        }
        self.runs.push(Some(next));
        Ok(())
    }
    pub fn finish(mut self, mut emit: impl FnMut(&[Value]) -> Result<()>) -> Result<()> {
        if self.runs.is_empty() {
            self.buffer
                .sort_by(|a, b| sort_order(&a.1, &b.1, &self.order));
            for (row, _) in self.buffer {
                crate::control::checkpoint()?;
                emit(&row)?;
            }
            return Ok(());
        }
        if !self.buffer.is_empty() {
            self.spill(&mut Budget(0))?;
        }
        let mut runs = self.runs.into_iter().flatten();
        let mut result = runs.next().context("missing sorted run")?;
        for earlier in runs {
            result = earlier.merge(result, &self.order)?;
        }
        while let Some((row, _)) = result.next()? {
            emit(&row)?
        }
        Ok(())
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    #[test]
    fn equal_keys_stay_in_input_order_over_multiple_disk_passes() -> Result<()> {
        let mut sort = Sorter::new(Arc::from([SortSpec {
            descending: false,
            nulls_first: false,
        }]));
        sort.threshold = 320;
        let mut budget = Budget(1024);
        for i in 0..277 {
            sort.push(
                vec![Value::Integer(i), Value::String("中文".into())],
                vec![Value::Integer(i % 3)],
                &mut budget,
            )?;
        }
        assert!(sort.runs.len() > 3);
        let mut got = vec![];
        sort.finish(|row| {
            got.push(row[0].clone());
            Ok(())
        })?;
        let mut expected = (0..277).collect::<Vec<_>>();
        expected.sort_by_key(|i| i % 3);
        assert_eq!(
            got,
            expected.into_iter().map(Value::Integer).collect::<Vec<_>>()
        );
        Ok(())
    }
}
