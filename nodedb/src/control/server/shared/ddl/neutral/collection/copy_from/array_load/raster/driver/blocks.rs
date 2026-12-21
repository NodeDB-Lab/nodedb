// SPDX-License-Identifier: BUSL-1.1

//! Read one block index from every source: fetch the ranges on the Control
//! Plane, decode on Tokio's blocking pool.
//!
//! The block ranges of every source merge where they lie close together,
//! so a block costs one request per source when its data and mask chunks
//! sit near each other. The producer reads block indexes in order into a
//! queue of [`BLOCK_QUEUE`], so a load holds at most that many decoded
//! block sets, one in decode and one in the load. Each set holds a governor
//! reservation until the load has fed its rows.

use std::sync::Arc;

use nodedb_raster::{ByteRange, COALESCE_GAP, RasterBlock, RasterReader, TiffReader, coalesce};
use tokio::sync::mpsc;

use super::super::fetch::{FetchError, RangeFetch};
use super::error::DriveError;
use super::memory::{SetGate, SetReservation, set_bytes};

/// Decoded block sets queued between the producer and the load.
pub const BLOCK_QUEUE: usize = 2;

/// One block index, read from every source in source order.
pub type BlockSet = Vec<RasterBlock>;

/// A block set and the memory reservation that accounts for it.
pub struct ReservedSet {
    pub blocks: BlockSet,
    _reservation: SetReservation,
}

/// Fetch `ranges`, merging close ones, and answer each range in order. An
/// empty range answers with no bytes and no fetch.
pub async fn fetch_ranges<F: RangeFetch>(
    fetch: &F,
    ranges: &[ByteRange],
) -> Result<Vec<Option<Vec<u8>>>, FetchError> {
    let merged = coalesce(ranges.to_vec(), COALESCE_GAP);
    let answers = if merged.is_empty() {
        Vec::new()
    } else {
        fetch.fetch(&merged).await?
    };
    Ok(ranges
        .iter()
        .map(|range| {
            if range.is_empty() {
                return Some(Vec::new());
            }
            let (outer, answer) = merged.iter().zip(&answers).find(|(outer, _)| {
                outer.object == range.object && outer.start <= range.start && range.end <= outer.end
            })?;
            let bytes = answer.as_ref()?;
            let from = usize::try_from(range.start - outer.start).unwrap_or(usize::MAX);
            let to = usize::try_from(range.end - outer.start).unwrap_or(usize::MAX);
            let (from, to) = (from.min(bytes.len()), to.min(bytes.len()));
            Some(bytes.get(from..to.max(from)).unwrap_or_default().to_vec())
        })
        .collect())
}

/// Read block `index` from every reader: fetch, then decode on the blocking
/// pool.
pub async fn read_index<F: RangeFetch>(
    readers: &Arc<Vec<TiffReader>>,
    fetch: &F,
    index: u32,
) -> Result<BlockSet, DriveError> {
    let mut counts = Vec::with_capacity(readers.len());
    let mut ranges = Vec::new();
    for (source, reader) in readers.iter().enumerate() {
        let block = reader
            .block_ranges(index)
            .map_err(|error| DriveError::Raster {
                index: source,
                error,
            })?;
        counts.push(block.len());
        ranges.extend(block);
    }
    let bytes = fetch_ranges(fetch, &ranges).await?;
    let readers = Arc::clone(readers);
    tokio::task::spawn_blocking(move || decode_set(&readers, index, &counts, &bytes))
        .await
        .map_err(|e| DriveError::Task(e.to_string()))?
}

/// Decode block `index` of each reader from its share of `bytes`.
fn decode_set(
    readers: &[TiffReader],
    index: u32,
    counts: &[usize],
    bytes: &[Option<Vec<u8>>],
) -> Result<BlockSet, DriveError> {
    let mut set = Vec::with_capacity(readers.len());
    let mut rest = bytes;
    for (source, (reader, count)) in readers.iter().zip(counts).enumerate() {
        let (mine, after) = rest.split_at((*count).min(rest.len()));
        rest = after;
        let borrowed: Vec<Option<&[u8]>> = mine.iter().map(Option::as_deref).collect();
        let block = reader
            .decode_block(index, &borrowed)
            .map_err(|error| DriveError::Raster {
                index: source,
                error,
            })?;
        set.push(block);
    }
    Ok(set)
}

/// Reserve block `index` of every reader, then read it.
async fn read_reserved<F: RangeFetch>(
    readers: &Arc<Vec<TiffReader>>,
    fetch: &F,
    index: u32,
    gate: &SetGate,
) -> Result<ReservedSet, DriveError> {
    let reservation = gate.admit(set_bytes(readers, index)?).await?;
    let blocks = read_index(readers, fetch, index).await?;
    Ok(ReservedSet {
        blocks,
        _reservation: reservation,
    })
}

/// Read `indexes` in order into `tx`. Ends at the first error, after
/// sending it, or when the load drops its side.
pub async fn produce_blocks<F: RangeFetch + 'static>(
    readers: Arc<Vec<TiffReader>>,
    fetch: Arc<F>,
    indexes: Vec<u32>,
    tx: mpsc::Sender<Result<ReservedSet, DriveError>>,
    gate: SetGate,
) {
    for index in indexes {
        let read = read_reserved(&readers, &*fetch, index, &gate).await;
        let failed = read.is_err();
        if tx.send(read).await.is_err() || failed {
            return;
        }
    }
}

#[cfg(test)]
#[path = "blocks_tests.rs"]
mod tests;
