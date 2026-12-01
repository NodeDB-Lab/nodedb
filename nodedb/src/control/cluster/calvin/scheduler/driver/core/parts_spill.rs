// SPDX-License-Identifier: BUSL-1.1

//! Spill-backed storage and streaming reader for multi-part Calvin txns.
//!
//! Each vShard holds received parts in RAM up to `spill_threshold_bytes`. Once
//! a txn's received payload crosses that threshold (or when the threshold is
//! `0`), every received part for that txn spills to
//! `{data_dir}/calvin-parts/vshard-{vshard_id}/txn-{epoch}-{position}.parts`,
//! freeing the `Arc<Vec<u8>>` allocations. [`PartReader`] streams parts in
//! index order, decoding at most one part batch (or one joined chunked task)
//! at a time.

use std::borrow::Cow;
use std::collections::BTreeMap;
use std::fs::{File, OpenOptions};
use std::io::{Read, Seek, SeekFrom, Write};
use std::ops::Bound;
use std::path::{Path, PathBuf};
use std::sync::Arc;

use nodedb_cluster::calvin::types::{PartTasks, TaskChunk};
use nodedb_physical::physical_plan::PhysicalPlan;
use nodedb_physical::physical_plan::wire as plan_wire;
use roaring::RoaringBitmap;

use super::parts_error::PartsError;
use super::routing::{PlanRouting, plan_vshard_in_database};
use crate::control::cluster::calvin::scheduler::lock_manager::TxnId;
use crate::types::DatabaseId;

/// Default spill threshold before multi-part payloads spill to disk (256 KiB).
pub(super) const DEFAULT_SPILL_THRESHOLD_BYTES: usize = 256 * 1024;

/// Where a single received part's raw bytes reside.
#[derive(Debug, Clone)]
pub(super) enum StoredPart {
    InMemory(Arc<Vec<u8>>),
    OnDisk { offset: u64, len: u32 },
}

/// One part stored inside `Assembly.received`.
#[derive(Debug, Clone)]
pub(super) struct ReceivedPart {
    pub(super) first_task: u32,
    pub(super) stored: StoredPart,
    pub(super) chunk: Option<TaskChunk>,
}

/// One decoded local batch yielded by [`PartReader::next_batch`].
#[derive(Debug)]
pub(super) struct PartBatch {
    pub(super) part_index: u32,
    pub(super) tasks: Vec<(u32, PhysicalPlan)>,
}

/// Input descriptor for storing one received part in [`PartSpillStore`].
pub(super) struct PartEntry {
    pub(super) index: u32,
    pub(super) first_task: u32,
    pub(super) plans: Arc<Vec<u8>>,
    pub(super) chunk: Option<TaskChunk>,
}

/// Manages optional on-disk spill files for multi-part Calvin txns on one
/// vShard scheduler.
#[derive(Debug)]
pub(in crate::control::cluster::calvin::scheduler::driver::core) struct PartSpillStore {
    dir: PathBuf,
    spill_threshold_bytes: usize,
    spilled_files: BTreeMap<TxnId, PathBuf>,
}

impl Default for PartSpillStore {
    fn default() -> Self {
        Self::new(None, 0, DEFAULT_SPILL_THRESHOLD_BYTES)
    }
}

impl Drop for PartSpillStore {
    fn drop(&mut self) {
        self.remove_all();
    }
}

impl PartSpillStore {
    /// Open `{base}/calvin-parts/vshard-{vshard_id}/` (falling back to
    /// `std::env::temp_dir()` when `data_dir` is `None`) and sweep any stale
    /// spill files from an earlier process.
    pub(in crate::control::cluster::calvin::scheduler::driver::core) fn new(
        data_dir: Option<&Path>,
        vshard_id: u32,
        spill_threshold_bytes: usize,
    ) -> Self {
        let base = data_dir.map_or_else(std::env::temp_dir, Path::to_path_buf);
        let dir = base
            .join("calvin-parts")
            .join(format!("vshard-{vshard_id}"));
        if let Ok(entries) = std::fs::read_dir(&dir) {
            for entry in entries.flatten() {
                let path = entry.path();
                if path.is_file() {
                    let _ = std::fs::remove_file(&path);
                }
            }
        }
        Self {
            dir,
            spill_threshold_bytes,
            spilled_files: BTreeMap::new(),
        }
    }

    pub(super) fn spill_path(&self, txn_id: TxnId) -> Option<&Path> {
        self.spilled_files.get(&txn_id).map(PathBuf::as_path)
    }

    #[cfg(test)]
    pub(super) fn spill_dir(&self) -> &Path {
        &self.dir
    }

    /// Store one part into `received`, lazily spilling all existing and new
    /// parts of `txn_id` to disk once `received_bytes > spill_threshold_bytes`
    /// (or immediately when `spill_threshold_bytes == 0`).
    pub(super) fn store_part(
        &mut self,
        txn_id: TxnId,
        received_bytes: &mut usize,
        received: &mut BTreeMap<u32, ReceivedPart>,
        entry: PartEntry,
    ) -> Result<(), PartsError> {
        let PartEntry {
            index,
            first_task,
            plans,
            chunk,
        } = entry;
        let new_total = received_bytes.saturating_add(plans.len());
        *received_bytes = new_total;
        let should_spill = self.spilled_files.contains_key(&txn_id)
            || self.spill_threshold_bytes == 0
            || new_total > self.spill_threshold_bytes;
        if !should_spill {
            received.insert(
                index,
                ReceivedPart {
                    first_task,
                    stored: StoredPart::InMemory(plans),
                    chunk,
                },
            );
            return Ok(());
        }

        std::fs::create_dir_all(&self.dir).map_err(|source| PartsError::SpillIo {
            action: "create_dir_all",
            source,
        })?;
        let path = self
            .spilled_files
            .entry(txn_id)
            .or_insert_with(|| {
                self.dir
                    .join(format!("txn-{}-{}.parts", txn_id.epoch, txn_id.position))
            })
            .clone();
        let mut file = OpenOptions::new()
            .create(true)
            .truncate(false)
            .read(true)
            .write(true)
            .open(&path)
            .map_err(|source| PartsError::SpillIo {
                action: "open",
                source,
            })?;
        let mut offset = file
            .seek(SeekFrom::End(0))
            .map_err(|source| PartsError::SpillIo {
                action: "seek",
                source,
            })?;

        for existing in received.values_mut() {
            if let StoredPart::InMemory(bytes) = &existing.stored {
                let len = append_bytes(&mut file, &mut offset, bytes)?;
                existing.stored = StoredPart::OnDisk {
                    offset: offset - u64::from(len),
                    len,
                };
            }
        }
        let part_offset = offset;
        let len = append_bytes(&mut file, &mut offset, &plans)?;
        received.insert(
            index,
            ReceivedPart {
                first_task,
                stored: StoredPart::OnDisk {
                    offset: part_offset,
                    len,
                },
                chunk,
            },
        );
        Ok(())
    }

    /// Delete any spill file tracked for `txn_id`.
    pub(super) fn remove(&mut self, txn_id: TxnId) {
        if let Some(path) = self.spilled_files.remove(&txn_id) {
            let _ = std::fs::remove_file(path);
        }
    }

    fn remove_all(&mut self) {
        let paths = std::mem::take(&mut self.spilled_files);
        for path in paths.into_values() {
            let _ = std::fs::remove_file(path);
        }
        let _ = std::fs::remove_dir(&self.dir);
    }
}

fn append_bytes(file: &mut File, offset: &mut u64, bytes: &[u8]) -> Result<u32, PartsError> {
    let len = u32::try_from(bytes.len()).map_err(|_| PartsError::SpillIo {
        action: "len_overflow",
        source: std::io::Error::new(
            std::io::ErrorKind::InvalidInput,
            "part payload exceeds u32::MAX",
        ),
    })?;
    file.write_all(bytes)
        .map_err(|source| PartsError::SpillIo {
            action: "write",
            source,
        })?;
    *offset = offset.saturating_add(u64::from(len));
    Ok(len)
}

/// Streams decoded local tasks in index order from an `Assembly` without
/// keeping the entire txn's `Vec<PhysicalPlan>` or full bytes in RAM.
pub(super) struct PartReader<'a> {
    received: &'a BTreeMap<u32, ReceivedPart>,
    spill_path: Option<&'a Path>,
    file: Option<File>,
    database_id: DatabaseId,
    vshard_id: u32,
    next_after: Option<u32>,
    seen_tasks: RoaringBitmap,
}

impl<'a> PartReader<'a> {
    pub(super) fn new(
        received: &'a BTreeMap<u32, ReceivedPart>,
        spill_path: Option<&'a Path>,
        database_id: DatabaseId,
        vshard_id: u32,
        next_after: Option<u32>,
    ) -> Self {
        Self {
            received,
            spill_path,
            file: None,
            database_id,
            vshard_id,
            next_after,
            seen_tasks: RoaringBitmap::new(),
        }
    }

    pub(super) fn next_after(&self) -> Option<u32> {
        self.next_after
    }

    /// Read the next non-empty local batch starting strictly after `next_after`.
    pub(super) fn next_non_empty_batch(&mut self) -> Result<Option<PartBatch>, PartsError> {
        while let Some(batch) = self.next_batch()? {
            if !batch.tasks.is_empty() {
                return Ok(Some(batch));
            }
        }
        Ok(None)
    }

    /// Read and validate the next single whole-task part or joined chunked task.
    pub(super) fn next_batch(&mut self) -> Result<Option<PartBatch>, PartsError> {
        let bound = match self.next_after {
            Some(prev) => Bound::Excluded(prev),
            None => Bound::Unbounded,
        };
        let Some((&index, part)) = self.received.range((bound, Bound::Unbounded)).next() else {
            return Ok(None);
        };
        match part.chunk {
            None => {
                self.next_after = Some(index);
                let raw = load_part_bytes(self.spill_path, &mut self.file, &part.stored)?;
                let decoded =
                    PartTasks::decode(&raw).map_err(|source| PartsError::PartTasksInvalid {
                        part: index,
                        source,
                    })?;
                let mut tasks = Vec::new();
                for (offset, bytes) in decoded.tasks_for(self.vshard_id) {
                    let task = u32::try_from(offset)
                        .ok()
                        .and_then(|off| part.first_task.checked_add(off))
                        .ok_or(PartsError::TaskIndexOverflow { part: index })?;
                    if !self.seen_tasks.insert(task) {
                        return Err(PartsError::TaskRepeated { task });
                    }
                    let plan = plan_wire::decode(bytes)
                        .map_err(|source| PartsError::TaskUndecodable { task, source })?;
                    let routed = routed_homes(self.database_id, index, task, &plan)?;
                    if routed != decoded.homes(offset) {
                        return Err(PartsError::HomesMismatch { part: index, task });
                    }
                    tasks.push((task, plan));
                }
                Ok(Some(PartBatch {
                    part_index: index,
                    tasks,
                }))
            }
            Some(first_chunk) => self.read_chunked_task(index, part, first_chunk),
        }
    }

    fn read_chunked_task(
        &mut self,
        start_index: u32,
        start_part: &ReceivedPart,
        first_chunk: TaskChunk,
    ) -> Result<Option<PartBatch>, PartsError> {
        let task = start_part.first_task;
        if first_chunk.offset != 0 {
            return Err(PartsError::BrokenChunks {
                part: start_index,
                task,
            });
        }
        let mut buf =
            load_part_bytes(self.spill_path, &mut self.file, &start_part.stored)?.into_owned();
        let total_len = first_chunk.total_len;
        let mut last_index = start_index;
        self.next_after = Some(last_index);

        while (buf.len() as u64) < total_len {
            let Some((&next_idx, next_part)) = self
                .received
                .range((Bound::Excluded(last_index), Bound::Unbounded))
                .next()
            else {
                return Err(PartsError::Unfinished {
                    task,
                    received: buf.len(),
                    total_len,
                });
            };
            let Some(next_chunk) = next_part.chunk else {
                return Err(PartsError::InterruptsChunks {
                    part: next_idx,
                    task,
                });
            };
            if next_part.first_task != task
                || next_chunk.offset != buf.len() as u64
                || next_chunk.total_len != total_len
            {
                return Err(PartsError::BrokenChunks {
                    part: next_idx,
                    task,
                });
            }
            let chunk_bytes = load_part_bytes(self.spill_path, &mut self.file, &next_part.stored)?;
            buf.extend_from_slice(&chunk_bytes);
            last_index = next_idx;
            self.next_after = Some(last_index);
        }

        if (buf.len() as u64) > total_len {
            return Err(PartsError::ChunksOverrun { task, total_len });
        }
        let plan = plan_wire::decode(&buf)
            .map_err(|source| PartsError::TaskUndecodable { task, source })?;
        let routed = routed_homes(self.database_id, last_index, task, &plan)?;
        let mut tasks = Vec::new();
        if routed.binary_search(&self.vshard_id).is_ok() {
            if !self.seen_tasks.insert(task) {
                return Err(PartsError::TaskRepeated { task });
            }
            tasks.push((task, plan));
        }
        Ok(Some(PartBatch {
            part_index: last_index,
            tasks,
        }))
    }
}

fn load_part_bytes<'a>(
    spill_path: Option<&Path>,
    file: &mut Option<File>,
    stored: &'a StoredPart,
) -> Result<Cow<'a, [u8]>, PartsError> {
    match stored {
        StoredPart::InMemory(bytes) => Ok(Cow::Borrowed(bytes.as_slice())),
        StoredPart::OnDisk { offset, len } => {
            if file.is_none() {
                let path = spill_path.ok_or_else(|| PartsError::SpillIo {
                    action: "missing_spill_path",
                    source: std::io::Error::new(
                        std::io::ErrorKind::NotFound,
                        "part stored on disk with no active spill path",
                    ),
                })?;
                let opened = File::open(path).map_err(|source| PartsError::SpillIo {
                    action: "open_read",
                    source,
                })?;
                *file = Some(opened);
            }
            let handle = file.as_mut().ok_or_else(|| PartsError::SpillIo {
                action: "file_handle",
                source: std::io::Error::other("spill reader missing file handle"),
            })?;
            handle
                .seek(SeekFrom::Start(*offset))
                .map_err(|source| PartsError::SpillIo {
                    action: "seek_read",
                    source,
                })?;
            let mut buf = vec![0u8; *len as usize];
            handle
                .read_exact(&mut buf)
                .map_err(|source| PartsError::SpillIo {
                    action: "read_exact",
                    source,
                })?;
            Ok(Cow::Owned(buf))
        }
    }
}

pub(super) fn routed_homes(
    database_id: DatabaseId,
    index: u32,
    task: u32,
    plan: &PhysicalPlan,
) -> Result<Vec<u32>, PartsError> {
    match plan_vshard_in_database(plan, database_id) {
        PlanRouting::Vshards(vshards) => {
            let mut routed: Vec<u32> = vshards.iter().map(|v| v.as_u32()).collect();
            routed.sort_unstable();
            routed.dedup();
            Ok(routed)
        }
        PlanRouting::ControlPlaneOnly => Err(PartsError::ControlPlaneOnly { part: index, task }),
        PlanRouting::NotAWrite => Err(PartsError::NotAWrite { part: index, task }),
        PlanRouting::Unroutable(reason) => Err(PartsError::Unroutable {
            part: index,
            task,
            reason,
        }),
    }
}
