// SPDX-License-Identifier: BUSL-1.1

//! Target-side hash partitioning and recursive source/target sub-partitioning
//! for Data-Plane grace-hash classify.

use std::path::{Path, PathBuf};

use nodedb_types::StorageKey;
use nodedb_types::columnar::StrictSchema;

use crate::bridge::scan_filter::ScanFilter;
use crate::data::executor::core_loop::CoreLoop;
use crate::data::executor::handlers::join::{FrameStreamReader, SpillPartitionWriter};
use crate::data::executor::handlers::spill::SpillLease;
use crate::types::TxnId;

use super::store::{MAX_DEPTH, PARTITIONS, PartitionStream, SUB_PARTITIONS, encode_source_frame};
use super::target_stream::{
    decode_target_frame, encode_target_frame, hash_target_route_key, target_join_route_key,
};

/// One target partition awaiting join probe against its co-partitioned source.
pub(super) enum TargetPartition {
    Empty,
    InMemory(Vec<Vec<u8>>),
    Spilled(PathBuf),
}

impl TargetPartition {
    pub(super) fn is_empty(&self) -> bool {
        matches!(self, Self::Empty)
    }
}

pub(super) enum TargetSlot {
    InMemory {
        frames: Vec<Vec<u8>>,
        bytes: usize,
    },
    Spilled {
        writer: SpillPartitionWriter,
        path: PathBuf,
    },
}

impl Default for TargetSlot {
    fn default() -> Self {
        Self::InMemory {
            frames: Vec::new(),
            bytes: 0,
        }
    }
}

impl TargetSlot {
    pub(super) fn push_frame(
        &mut self,
        frame: Vec<u8>,
        budget: usize,
        spill_dir: &Path,
        file_name: &str,
        lease: &mut SpillLease,
    ) -> crate::Result<()> {
        match self {
            Self::InMemory { frames, bytes } => {
                let next = bytes.saturating_add(frame.len());
                if budget != 0 && next > budget {
                    let drain_bytes: u64 = frames.iter().map(|f| 4u64 + f.len() as u64).sum();
                    lease.try_charge(drain_bytes.saturating_add(4u64 + frame.len() as u64))?;
                    std::fs::create_dir_all(spill_dir).map_err(|e| crate::Error::Storage {
                        engine: "staged_source".into(),
                        detail: format!("create target spill dir {}: {e}", spill_dir.display()),
                    })?;
                    let path = spill_dir.join(file_name);
                    let mut writer = SpillPartitionWriter::create(&path)?;
                    for existing in frames.drain(..) {
                        writer.append_row(&existing)?;
                    }
                    *bytes = 0;
                    writer.append_row(&frame)?;
                    *self = Self::Spilled { writer, path };
                    return Ok(());
                }
                *bytes = next;
                frames.push(frame);
                Ok(())
            }
            Self::Spilled { writer, .. } => writer.append_row_charged(&frame, Some(lease)),
        }
    }

    pub(super) fn finish(self) -> crate::Result<TargetPartition> {
        match self {
            Self::InMemory { frames, .. } if frames.is_empty() => Ok(TargetPartition::Empty),
            Self::InMemory { frames, .. } => Ok(TargetPartition::InMemory(frames)),
            Self::Spilled { writer, path } => {
                let finished = writer.finish()?;
                debug_assert_eq!(finished, path);
                Ok(TargetPartition::Spilled(finished))
            }
        }
    }
}

/// Visit each `(StorageKey, target_seq, body)` inside a [`TargetPartition`].
pub(super) fn for_each_in_target_partition(
    part: TargetPartition,
    mut visit: impl FnMut(StorageKey, u64, Vec<u8>) -> crate::Result<()>,
) -> crate::Result<()> {
    match part {
        TargetPartition::Empty => Ok(()),
        TargetPartition::InMemory(frames) => {
            for frame in frames {
                let (key, seq, body) = decode_target_frame(&frame)?;
                visit(key, seq, body.to_vec())?;
            }
            Ok(())
        }
        TargetPartition::Spilled(path) => {
            let mut reader = FrameStreamReader::open(&path)?;
            while let Some(frame) = reader.next_row()? {
                let (key, seq, body) = decode_target_frame(&frame)?;
                visit(key, seq, body.to_vec())?;
            }
            Ok(())
        }
    }
}

/// Repartition one `(source, target)` bucket pair into `SUB_PARTITIONS` using
/// `seed + 1` when `src` exceeds `materialize_cap`.
#[allow(clippy::too_many_arguments)]
pub(super) fn repartition_pair(
    depth: usize,
    seed: u64,
    repart_seq: &mut u64,
    source_label: &str,
    src: PartitionStream,
    tgt: TargetPartition,
    source_join_col: &str,
    target_join_col: &str,
    collection: &str,
    strict_schema: Option<&StrictSchema>,
    identity_column: &str,
    inject_identity: bool,
    tgt_spill_dir: &Path,
    lease: &mut SpillLease,
) -> crate::Result<(u64, Vec<(PartitionStream, TargetPartition)>)> {
    if depth >= MAX_DEPTH {
        return Err(crate::Error::MemoryExhausted {
            engine: format!(
                "source '{source_label}' join key skew exceeds grace repartition depth {MAX_DEPTH}"
            ),
        });
    }
    *repart_seq = repart_seq.saturating_add(1);
    let sub_dir = tgt_spill_dir.join(format!("repart-{depth}-{}", *repart_seq));
    let next_seed = seed.wrapping_add(1);
    let sub_src = repartition_source(src, source_join_col, next_seed, &sub_dir, lease)?;
    let sub_tgt = repartition_target(
        tgt,
        strict_schema,
        identity_column,
        target_join_col,
        collection,
        inject_identity,
        next_seed,
        &sub_dir,
        lease,
    )?;
    Ok((next_seed, sub_src.into_iter().zip(sub_tgt).collect()))
}

fn repartition_source(
    src: PartitionStream,
    join_col: &str,
    seed: u64,
    sub_dir: &Path,
    lease: &mut SpillLease,
) -> crate::Result<Vec<PartitionStream>> {
    std::fs::create_dir_all(sub_dir).map_err(|e| crate::Error::Storage {
        engine: "staged_source".into(),
        detail: format!("create source repart dir {}: {e}", sub_dir.display()),
    })?;
    let mut writers: Vec<Option<SpillPartitionWriter>> =
        (0..SUB_PARTITIONS).map(|_| None).collect();

    for item in src.into_iter()? {
        let (idx, row) = item?;
        let hash = nodedb_query::partition_hash_seeded(&row, &[join_col], seed)
            .map_err(crate::Error::from)?;
        let sp = (hash % SUB_PARTITIONS as u64) as usize;
        if writers[sp].is_none() {
            let path = sub_dir.join(format!("sp{sp}.src.spill"));
            writers[sp] = Some(SpillPartitionWriter::create(&path)?);
        }
        if let Some(w) = &mut writers[sp] {
            w.append_row_charged(&encode_source_frame(idx, &row), Some(lease))?;
        }
    }

    let mut out = Vec::with_capacity(SUB_PARTITIONS);
    for w_opt in writers {
        match w_opt {
            Some(w) => out.push(PartitionStream::Spilled(w.finish()?)),
            None => out.push(PartitionStream::Empty),
        }
    }
    Ok(out)
}

#[allow(clippy::too_many_arguments)]
fn repartition_target(
    tgt: TargetPartition,
    strict_schema: Option<&StrictSchema>,
    identity_column: &str,
    target_join_col: &str,
    collection: &str,
    inject_identity: bool,
    seed: u64,
    sub_dir: &Path,
    lease: &mut SpillLease,
) -> crate::Result<Vec<TargetPartition>> {
    if tgt.is_empty() {
        return Ok((0..SUB_PARTITIONS)
            .map(|_| TargetPartition::Empty)
            .collect());
    }
    std::fs::create_dir_all(sub_dir).map_err(|e| crate::Error::Storage {
        engine: "staged_source".into(),
        detail: format!("create target repart dir {}: {e}", sub_dir.display()),
    })?;
    let mut writers: Vec<Option<SpillPartitionWriter>> =
        (0..SUB_PARTITIONS).map(|_| None).collect();

    for_each_in_target_partition(tgt, |key, seq, body| {
        let bucket = target_join_route_key(
            key,
            &body,
            strict_schema,
            identity_column,
            target_join_col,
            collection,
            inject_identity,
        )?;
        let Some(bucket) = bucket else {
            return Ok(());
        };
        let sp = (hash_target_route_key(&bucket, seed) % SUB_PARTITIONS as u64) as usize;
        if writers[sp].is_none() {
            let path = sub_dir.join(format!("sp{sp}.tgt.spill"));
            writers[sp] = Some(SpillPartitionWriter::create(&path)?);
        }
        if let Some(w) = &mut writers[sp] {
            w.append_row_charged(
                &encode_target_frame(key.surrogate().as_u32(), seq, &body),
                Some(lease),
            )?;
        }
        Ok(())
    })?;

    let mut out = Vec::with_capacity(SUB_PARTITIONS);
    for w_opt in writers {
        match w_opt {
            Some(w) => out.push(TargetPartition::Spilled(w.finish()?)),
            None => out.push(TargetPartition::Empty),
        }
    }
    Ok(out)
}

pub(super) struct GraceTargetParams<'a> {
    pub txn_id: TxnId,
    pub database_id: u64,
    pub tid: u64,
    pub target_collection: &'a str,
    pub target_join_col: &'a str,
    pub target_cut: Option<i64>,
    pub filters: Option<&'a [ScanFilter]>,
    pub strict_schema: Option<&'a StrictSchema>,
    pub identity_column: &'a str,
    pub inject_identity: bool,
    pub is_merge_with_not_matched_by_source: bool,
    pub per_partition_budget: usize,
    pub tgt_spill_dir: &'a Path,
    pub src_non_empty: &'a [bool],
}

pub(super) struct PartitionedTargets {
    pub partitions: Vec<TargetPartition>,
    /// NULL-key or non-matching-bucket target rows for MERGE NOT MATCHED BY SOURCE.
    pub not_matched_by_source: TargetPartition,
}

/// Stream target rows into `PARTITIONS` target spill slots matching source hashes.
pub(super) fn partition_target_rows(
    core: &CoreLoop,
    p: GraceTargetParams<'_>,
    lease: &mut SpillLease,
) -> crate::Result<PartitionedTargets> {
    let mut slots: Vec<TargetSlot> = Vec::with_capacity(PARTITIONS);
    slots.resize_with(PARTITIONS, TargetSlot::default);
    let mut nmbs_slot = TargetSlot::default();
    let mut target_seq: u64 = 0;

    core.for_each_target_row(
        p.txn_id,
        p.database_id,
        p.tid,
        p.target_collection,
        p.target_cut,
        p.filters,
        |key, body| {
            let seq = target_seq;
            target_seq = target_seq.saturating_add(1);
            let bucket = target_join_route_key(
                key,
                body,
                p.strict_schema,
                p.identity_column,
                p.target_join_col,
                p.target_collection,
                p.inject_identity,
            )?;
            let frame = encode_target_frame(key.surrogate().as_u32(), seq, body);
            match bucket {
                None => {
                    if p.is_merge_with_not_matched_by_source {
                        nmbs_slot.push_frame(
                            frame,
                            p.per_partition_budget,
                            p.tgt_spill_dir,
                            "tgt-nmbs.spill",
                            lease,
                        )?;
                    }
                }
                Some(b) => {
                    let hash = hash_target_route_key(&b, 0);
                    let part_idx = (hash % PARTITIONS as u64) as usize;
                    if p.src_non_empty[part_idx] {
                        let name = format!("tgt-p{part_idx}.spill");
                        slots[part_idx].push_frame(
                            frame,
                            p.per_partition_budget,
                            p.tgt_spill_dir,
                            &name,
                            lease,
                        )?;
                    } else if p.is_merge_with_not_matched_by_source {
                        nmbs_slot.push_frame(
                            frame,
                            p.per_partition_budget,
                            p.tgt_spill_dir,
                            "tgt-nmbs.spill",
                            lease,
                        )?;
                    }
                }
            }
            Ok(())
        },
    )?;

    let mut partitions = Vec::with_capacity(PARTITIONS);
    for slot in slots {
        partitions.push(slot.finish()?);
    }
    let not_matched_by_source = nmbs_slot.finish()?;
    Ok(PartitionedTargets {
        partitions,
        not_matched_by_source,
    })
}
