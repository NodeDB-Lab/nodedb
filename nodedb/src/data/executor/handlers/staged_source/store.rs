// SPDX-License-Identifier: BUSL-1.1

//! Partitioned Data-Plane buffer and spill store for `MetaOp::StageSourcePage`.

use std::collections::hash_map::Entry;
use std::path::{Path, PathBuf};

use crate::bridge::envelope::{ErrorCode, Response};
use crate::data::executor::core_loop::CoreLoop;
use crate::data::executor::handlers::join::{FrameStreamReader, SpillPartitionWriter};
use crate::data::executor::handlers::spill::SpillLease;
use crate::data::executor::handlers::spill::cleanup::{SpillKind, remove_spill_dir};
use crate::data::executor::handlers::transaction::overlay_gauge::txn_spill_dir;
use crate::data::executor::task::ExecutionTask;
use crate::types::TxnId;

pub(super) const PARTITIONS: usize = 64;
pub(super) const SUB_PARTITIONS: usize = 16;
pub(super) const MAX_DEPTH: usize = 4;
pub(super) const MIN_PART_BUDGET_BYTES: usize = 64 * 1024;
const INDEX_HEADER_LEN: usize = 8;

/// Directory holding all staged-source spill files for `(txn_id, stage_id)`.
pub(super) fn source_spill_dir(
    data_dir: &Path,
    core_id: usize,
    txn_id: TxnId,
    stage_id: u64,
) -> PathBuf {
    txn_spill_dir(data_dir, core_id, txn_id).join(format!("src-{stage_id}"))
}

/// Frame one source row with its 8-byte little-endian global `source_index`.
pub(super) fn encode_source_frame(source_index: u64, row_bytes: &[u8]) -> Vec<u8> {
    let mut frame = Vec::with_capacity(INDEX_HEADER_LEN + row_bytes.len());
    frame.extend_from_slice(&source_index.to_le_bytes());
    frame.extend_from_slice(row_bytes);
    frame
}

/// Decode one `[8B LE source_index][row_bytes]` frame.
pub(super) fn decode_source_frame(frame: &[u8]) -> crate::Result<(u64, &[u8])> {
    if frame.len() < INDEX_HEADER_LEN {
        return Err(crate::Error::Storage {
            engine: "staged_source".into(),
            detail: format!("truncated staged source frame ({} bytes)", frame.len()),
        });
    }
    let mut header = [0u8; INDEX_HEADER_LEN];
    header.copy_from_slice(&frame[..INDEX_HEADER_LEN]);
    Ok((u64::from_le_bytes(header), &frame[INDEX_HEADER_LEN..]))
}

/// Read the join key from a source row and test whether it can match any target row.
/// Returns `Ok(None)` when missing, NULL, or non-routable (e.g. NaN / object).
fn source_join_bucket(
    row_bytes: &[u8],
    join_col: &str,
) -> crate::Result<Option<nodedb_types::value::coerce::EqCoercedBucket>> {
    let map_view_err = |e: nodedb_types::MsgpackError| crate::Error::Serialization {
        format: "msgpack".into(),
        detail: format!("source row decode: {e}"),
    };
    let view = nodedb_types::ObjectView::new(row_bytes).map_err(map_view_err)?;
    let val = if let Some(v) = view.get(join_col).map_err(map_view_err)? {
        Some(v)
    } else if let Some((_, bare)) = join_col.rsplit_once('.') {
        view.get(bare).map_err(map_view_err)?
    } else {
        None
    };
    Ok(val.and_then(|v| v.eq_coerced_bucket()))
}

/// Finished partition payload handed from staging to `grace_classify`.
pub(super) enum PartitionStream {
    Empty,
    InMemory(Vec<Vec<u8>>),
    Spilled(PathBuf),
}

impl PartitionStream {
    pub(super) fn is_empty(&self) -> bool {
        matches!(self, Self::Empty)
    }

    /// Byte upper bound on raw framed bytes (excludes 4B spill-frame headers).
    pub(super) fn size_bytes(&self) -> crate::Result<u64> {
        match self {
            Self::Empty => Ok(0),
            Self::InMemory(frames) => Ok(frames.iter().map(|f| f.len() as u64).sum()),
            Self::Spilled(path) => {
                std::fs::metadata(path)
                    .map(|m| m.len())
                    .map_err(|e| crate::Error::Storage {
                        engine: "staged_source".into(),
                        detail: format!("stat staged source partition {}: {e}", path.display()),
                    })
            }
        }
    }

    /// Iterate over all `(global_source_index, owned_row_bytes)` entries in this
    /// partition without loading a spilled partition whole into RAM.
    pub(super) fn into_iter(self) -> crate::Result<SourceFrameIter> {
        match self {
            Self::Empty => Ok(SourceFrameIter::Empty),
            Self::InMemory(frames) => Ok(SourceFrameIter::InMemory(frames.into_iter())),
            Self::Spilled(path) => Ok(SourceFrameIter::Spilled(FrameStreamReader::open(&path)?)),
        }
    }

    /// Materialize this partition as `(global_source_index, row_bytes)` items
    /// after verifying its size fits within `materialize_cap`.
    pub(super) fn into_indexed_rows(self) -> crate::Result<(usize, SourceFrameIter)> {
        let hint = match &self {
            Self::Empty => 0,
            Self::InMemory(frames) => frames.len(),
            Self::Spilled(_) => 0,
        };
        Ok((hint, self.into_iter()?))
    }
}

pub(super) enum SourceFrameIter {
    Empty,
    InMemory(std::vec::IntoIter<Vec<u8>>),
    Spilled(FrameStreamReader),
}

impl Iterator for SourceFrameIter {
    type Item = crate::Result<(u64, Vec<u8>)>;

    fn next(&mut self) -> Option<Self::Item> {
        match self {
            Self::Empty => None,
            Self::InMemory(iter) => iter.next().map(|frame| {
                let (idx, body) = decode_source_frame(&frame)?;
                Ok((idx, body.to_vec()))
            }),
            Self::Spilled(reader) => match reader.next_row() {
                Ok(Some(frame)) => match decode_source_frame(&frame) {
                    Ok((idx, body)) => Some(Ok((idx, body.to_vec()))),
                    Err(e) => Some(Err(e)),
                },
                Ok(None) => None,
                Err(e) => Some(Err(e)),
            },
        }
    }
}

enum PartitionSlot {
    InMemory {
        frames: Vec<Vec<u8>>,
        bytes: usize,
    },
    Spilled {
        writer: SpillPartitionWriter,
        path: PathBuf,
    },
}

impl Default for PartitionSlot {
    fn default() -> Self {
        Self::InMemory {
            frames: Vec::new(),
            bytes: 0,
        }
    }
}

impl PartitionSlot {
    #[cfg(test)]
    fn is_empty(&self) -> bool {
        matches!(self, Self::InMemory { frames, .. } if frames.is_empty())
    }

    fn push_frame(
        &mut self,
        frame: Vec<u8>,
        budget: usize,
        spill_dir: &Path,
        file_name: &str,
        lease: &mut SpillLease,
    ) -> crate::Result<bool> {
        match self {
            Self::InMemory { frames, bytes } => {
                let next_bytes = bytes.saturating_add(frame.len());
                if budget != 0 && next_bytes > budget {
                    let drain_bytes: u64 = frames.iter().map(|f| 4u64 + f.len() as u64).sum();
                    lease.try_charge(drain_bytes.saturating_add(4u64 + frame.len() as u64))?;
                    std::fs::create_dir_all(spill_dir).map_err(|e| crate::Error::Storage {
                        engine: "staged_source".into(),
                        detail: format!("create source spill dir {}: {e}", spill_dir.display()),
                    })?;
                    let path = spill_dir.join(file_name);
                    let mut writer = SpillPartitionWriter::create(&path)?;
                    for existing in frames.drain(..) {
                        writer.append_row(&existing)?;
                    }
                    *bytes = 0;
                    writer.append_row(&frame)?;
                    *self = Self::Spilled { writer, path };
                    return Ok(true);
                }
                *bytes = next_bytes;
                frames.push(frame);
                Ok(false)
            }
            Self::Spilled { writer, .. } => {
                writer.append_row_charged(&frame, Some(lease))?;
                Ok(false)
            }
        }
    }

    fn finish(self) -> crate::Result<PartitionStream> {
        match self {
            Self::InMemory { frames, .. } if frames.is_empty() => Ok(PartitionStream::Empty),
            Self::InMemory { frames, .. } => Ok(PartitionStream::InMemory(frames)),
            Self::Spilled { writer, path } => {
                let finished_path = writer.finish()?;
                debug_assert_eq!(finished_path, path);
                Ok(PartitionStream::Spilled(finished_path))
            }
        }
    }
}

/// Partitioned staging buffer for a source relation awaiting
/// `MetaOp::ClassifyStagedWrite`.
pub(in crate::data::executor) struct StagedSource {
    pub(super) source_label: String,
    pub(super) join_col: String,
    pub(super) spill_dir: PathBuf,
    per_partition_budget: usize,
    next_index: u64,
    next_page_index: u32,
    pub(super) total_bytes: u64,
    pub(super) any_spilled: bool,
    partitions: Vec<PartitionSlot>,
    null_partition: PartitionSlot,
    last_touch: i64,
    lease: SpillLease,
}

pub(super) struct FinishedSource {
    pub(super) source_label: String,
    pub(super) join_col: String,
    pub(super) total_rows: u64,
    pub(super) total_bytes: u64,
    pub(super) any_spilled: bool,
    pub(super) partitions: Vec<PartitionStream>,
    pub(super) null_partition: PartitionStream,
    pub(super) lease: Option<SpillLease>,
}

impl FinishedSource {
    pub(super) fn take_lease(&mut self) -> Option<SpillLease> {
        self.lease.take()
    }
}

impl StagedSource {
    fn new(
        source_label: String,
        join_col: String,
        spill_dir: PathBuf,
        per_partition_budget: usize,
        now: i64,
        lease: SpillLease,
    ) -> Self {
        let mut partitions = Vec::with_capacity(PARTITIONS);
        partitions.resize_with(PARTITIONS, PartitionSlot::default);
        Self {
            source_label,
            join_col,
            spill_dir,
            per_partition_budget,
            next_index: 0,
            next_page_index: 0,
            total_bytes: 0,
            any_spilled: false,
            partitions,
            null_partition: PartitionSlot::default(),
            last_touch: now,
            lease,
        }
    }

    pub(in crate::data::executor) fn last_touch(&self) -> i64 {
        self.last_touch
    }

    fn append_page(
        &mut self,
        source_label: &str,
        join_col: &str,
        page_index: u32,
        rows: &[Vec<u8>],
        now: i64,
    ) -> crate::Result<()> {
        if self.source_label != source_label || self.join_col != join_col {
            return Err(crate::Error::Internal {
                detail: format!(
                    "staged source metadata mismatch: expected ({}, {}), got ({source_label}, {join_col})",
                    self.source_label, self.join_col
                ),
            });
        }
        if page_index != self.next_page_index {
            return Err(crate::Error::Internal {
                detail: format!(
                    "staged source page out of order: expected page {}, got {page_index}",
                    self.next_page_index
                ),
            });
        }
        self.next_page_index = self.next_page_index.saturating_add(1);
        self.last_touch = now;

        for row in rows {
            let source_index = self.next_index;
            self.next_index = self.next_index.saturating_add(1);
            let frame = encode_source_frame(source_index, row);
            self.total_bytes = self.total_bytes.saturating_add(frame.len() as u64);

            match source_join_bucket(row, join_col)? {
                None => {
                    let spilled = self.null_partition.push_frame(
                        frame,
                        self.per_partition_budget,
                        &self.spill_dir,
                        "src-null.spill",
                        &mut self.lease,
                    )?;
                    self.any_spilled |= spilled;
                }
                Some(_) => {
                    let hash = nodedb_query::partition_hash(row, &[join_col])
                        .map_err(crate::Error::from)?;
                    let part_idx = (hash % PARTITIONS as u64) as usize;
                    let slot =
                        self.partitions
                            .get_mut(part_idx)
                            .ok_or_else(|| crate::Error::Storage {
                                engine: "staged_source".into(),
                                detail: format!("partition index {part_idx} out of bounds"),
                            })?;
                    let name = format!("src-p{part_idx}.spill");
                    let spilled = slot.push_frame(
                        frame,
                        self.per_partition_budget,
                        &self.spill_dir,
                        &name,
                        &mut self.lease,
                    )?;
                    self.any_spilled |= spilled;
                }
            }
        }
        Ok(())
    }

    pub(super) fn finish(self) -> crate::Result<FinishedSource> {
        let mut partitions = Vec::with_capacity(self.partitions.len());
        for slot in self.partitions {
            partitions.push(slot.finish()?);
        }
        let null_partition = self.null_partition.finish()?;
        Ok(FinishedSource {
            source_label: self.source_label,
            join_col: self.join_col,
            total_rows: self.next_index,
            total_bytes: self.total_bytes,
            any_spilled: self.any_spilled,
            partitions,
            null_partition,
            lease: Some(self.lease),
        })
    }
}

pub(in crate::data::executor) struct SourcePageInput<'a> {
    pub txn_id: TxnId,
    pub stage_id: u64,
    pub source_label: &'a str,
    pub join_col: &'a str,
    pub page_index: u32,
    pub rows: &'a [Vec<u8>],
}

impl CoreLoop {
    /// Handle `MetaOp::StageSourcePage`: partition and buffer/spill source rows
    /// for a subsequent `ClassifyStagedWrite`.
    pub(in crate::data::executor) fn execute_stage_source_page(
        &mut self,
        task: &ExecutionTask,
        input: SourcePageInput<'_>,
    ) -> Response {
        let materialize_cap = self.query_tuning.max_scan_result_bytes;
        let per_partition_budget = if materialize_cap == 0 {
            0
        } else {
            (materialize_cap / PARTITIONS).max(MIN_PART_BUDGET_BYTES)
        };
        let spill_dir =
            source_spill_dir(&self.data_dir, self.core_id, input.txn_id, input.stage_id);
        let now = self.hlc.next_ordinal();
        self.touch_overlay(input.txn_id);

        let key = (input.txn_id, input.stage_id);
        let mut was_vacant = false;
        let staged = match self.staged_sources.entry(key) {
            Entry::Occupied(entry) => entry.into_mut(),
            Entry::Vacant(entry) => {
                if input.page_index != 0 {
                    return self.response_error(
                        task,
                        ErrorCode::Internal {
                            detail: format!(
                                "StageSourcePage missing initial page 0 for stage {}",
                                input.stage_id
                            ),
                        },
                    );
                }
                was_vacant = true;
                let lease = self.spill_quota.lease(task.request.tenant_id, true);
                entry.insert(StagedSource::new(
                    input.source_label.to_owned(),
                    input.join_col.to_owned(),
                    spill_dir.clone(),
                    per_partition_budget,
                    now,
                    lease,
                ))
            }
        };

        if let Err(err) = staged.append_page(
            input.source_label,
            input.join_col,
            input.page_index,
            input.rows,
            now,
        ) {
            if was_vacant || matches!(err, crate::Error::ExecutionLimitExceeded { .. }) {
                self.staged_sources.remove(&key);
                let _ = remove_spill_dir(SpillKind::Txn, &spill_dir);
            }
            return self.response_error(task, ErrorCode::from(err));
        }
        self.response_ok(task)
    }
}

#[cfg(test)]
#[path = "store_tests.rs"]
mod tests;
