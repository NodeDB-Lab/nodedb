// SPDX-License-Identifier: BUSL-1.1

//! Streaming reader and vShard routing validation for spilled Calvin parts.

use std::borrow::Cow;
use std::collections::BTreeMap;
use std::fs::File;
use std::io::{Read, Seek, SeekFrom};
use std::ops::Bound;
use std::path::Path;

use nodedb_cluster::calvin::types::{PartTasks, TaskChunk};
use nodedb_physical::physical_plan::PhysicalPlan;
use nodedb_physical::physical_plan::wire as plan_wire;
use roaring::RoaringBitmap;

use super::parts_error::PartsError;
use super::parts_spill::{PartBatch, ReceivedPart, StoredPart};
use super::routing::{PlanRouting, plan_vshard_in_database};
use crate::types::DatabaseId;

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
