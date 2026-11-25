// SPDX-License-Identifier: BUSL-1.1

//! Per-side partition state of the grace-hash spiller: the in-memory
//! partition buffers, their spill writers, and the row sources a finished
//! side hands to the probe.

use super::grace_repartition::{FrameStreamReader, PartitionSource};
use super::spill::SpillPartitionWriter;

/// One join side's streaming partition state: P in-memory buffers, their running
/// byte totals, and a lazily-created spill writer per partition.
///
/// A partition is "in-memory" while its `spiller` is `None` and "spilled" once
/// the writer is `Some` — after which `buffers[p]` is empty and all further rows
/// for that partition append straight to disk.
pub(super) struct SideState {
    /// Per-partition in-memory rows: `(empty id, value bytes)`.
    pub(super) buffers: Vec<Vec<(String, Vec<u8>)>>,
    /// Per-partition running in-memory byte total (value bytes only).
    pub(super) bytes: Vec<usize>,
    /// Per-partition spill writer — `None` until the partition starts spilling.
    pub(super) spillers: Vec<Option<SpillPartitionWriter>>,
}

impl SideState {
    pub(super) fn new(partitions: usize) -> Self {
        Self {
            buffers: vec![vec![]; partitions],
            bytes: vec![0; partitions],
            // `SpillPartitionWriter` is not `Clone`, so `vec![None; n]` won't
            // compile here — build the Vec with an iterator instead.
            spillers: (0..partitions).map(|_| None).collect(),
        }
    }
}

/// Call `f` on every row of `source` without consuming it: an in-memory
/// source by reference, a spilled one streamed frame by frame.
pub(super) fn for_each_source_row(
    source: &PartitionSource,
    mut f: impl FnMut(&[u8]) -> crate::Result<()>,
) -> crate::Result<()> {
    match source {
        PartitionSource::InMemory(rows) => {
            for (_, row) in rows {
                f(row)?;
            }
        }
        PartitionSource::Spilled(path) => {
            let mut reader = FrameStreamReader::open(path)?;
            while let Some(row) = reader.next_row()? {
                f(&row)?;
            }
        }
    }
    Ok(())
}

/// Convert a top-level partition's `(spiller, in_mem)` pair into a
/// [`PartitionSource`].
///
/// A spilled partition is `finish()`ed to its on-disk path (a spilled source);
/// a non-spilled partition's already-resident rows become an in-memory source
/// (≤budget by construction, since it never crossed the spill threshold).
pub(super) fn side_source(
    spiller: Option<SpillPartitionWriter>,
    in_mem: Vec<(String, Vec<u8>)>,
) -> crate::Result<PartitionSource> {
    match spiller {
        Some(writer) => Ok(PartitionSource::Spilled(writer.finish()?)),
        None => Ok(PartitionSource::InMemory(in_mem)),
    }
}

/// Push one row into `side` partition `p`, spilling the partition if it grows
/// past `budget` (and a writer can be created).
pub(super) fn push_row(
    side: &mut SideState,
    p: usize,
    value: &[u8],
    budget: usize,
    spill_dir: &std::path::Path,
    side_tag: &str,
) -> crate::Result<()> {
    // Already spilling → append straight to disk, no RAM growth.
    if let Some(w) = side.spillers[p].as_mut() {
        w.append_row(value)?;
        return Ok(());
    }

    // In-memory path.
    side.buffers[p].push((String::new(), value.to_vec()));
    side.bytes[p] += value.len();

    // Budget == 0 means "never spill" (pure in-memory).
    if budget == 0 || side.bytes[p] <= budget {
        return Ok(());
    }

    // Over budget: spill this partition. Drain everything buffered into the
    // writer, then free the RAM.
    let path = spill_dir.join(format!("p{p}.{side_tag}.spill"));
    let mut w = SpillPartitionWriter::create(&path)?;
    for (_, row) in side.buffers[p].drain(..) {
        w.append_row(&row)?;
    }
    side.bytes[p] = 0;
    side.spillers[p] = Some(w);
    Ok(())
}
