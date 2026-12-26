// SPDX-License-Identifier: BUSL-1.1

//! Rebuild the record a stream marker installs, for a reader of the WAL.
//!
//! A chunked redo's `TransactionRedo` record is a marker: its only
//! sub-record is a [`RedoStreamRef`], and the `RedoChunk` records it names
//! hold the content. A WAL read hands the marker out as it is stored, so
//! every record's header and checksum describe that record. A reader that
//! applies or replays the redo's rows (restart replay on a core, the Event
//! Plane catch-up) asks [`StreamContents`] for the record the marker
//! installs. Readers of the header alone (the Calvin recovery scan, the
//! cross-shard dedup, the write-group settle) read the marker itself: it
//! carries the Calvin stamp and the cross-shard key.
//!
//! A marker whose chunks lie below the oldest retained segment installs
//! nothing a reader replays. Truncation removes a chunk only once a
//! checkpoint passed its marker (see `WalFloorHolds::hold_until_checkpoint`),
//! so every engine already holds what the marker installed.

use std::collections::BTreeMap;

use nodedb_wal::WalRecord;
use nodedb_wal::record::RecordType;

use super::chunk::RedoChunkRecord;
use super::frame::FramedRedo;
use super::record::RedoRecord;
use super::stream_ref::RedoStreamRef;

/// Where a reader finds a marker's chunks that its read did not return: the
/// WAL on disk. `Ok(None)` when they lie below the oldest retained segment.
pub type ChunkFetch<'a> = dyn FnMut(&RedoStreamRef) -> crate::Result<Option<Vec<u8>>> + 'a;

fn is_chunk(record: &WalRecord) -> bool {
    RecordType::from_raw(record.logical_record_type()) == Some(RecordType::RedoChunk)
}

/// The chunk records of one WAL read, and where to find the rest.
pub struct StreamContents<'r, 'f, 'c> {
    /// Chunk record LSN to the record.
    chunks: BTreeMap<u64, &'r WalRecord>,
    fetch: &'f mut ChunkFetch<'c>,
}

impl<'r, 'f, 'c> StreamContents<'r, 'f, 'c> {
    /// The contents of the markers in `records`. `fetch` reads a marker's
    /// chunks that `records` does not hold.
    pub fn new(records: &'r [WalRecord], fetch: &'f mut ChunkFetch<'c>) -> Self {
        let chunks = records
            .iter()
            .filter(|record| is_chunk(record))
            .map(|record| (record.header.lsn, record))
            .collect();
        Self { chunks, fetch }
    }

    /// The record the stream marker `marker`, which holds `reference`,
    /// installs: its content's sub-records and lists, with the marker's
    /// stamps. `Ok(None)` when its chunks lie below the oldest retained
    /// segment.
    pub fn installed(
        &mut self,
        marker: &RedoRecord,
        reference: &RedoStreamRef,
    ) -> crate::Result<Option<RedoRecord>> {
        let content = match joined_in(&self.chunks, reference)? {
            Some(content) => content,
            None => match (self.fetch)(reference)? {
                Some(content) => content,
                None => return Ok(None),
            },
        };
        FramedRedo::decode(&content)?
            .into_installed(marker, reference)
            .map(Some)
    }
}

/// Every stream marker `records` holds: its WAL LSN and its reference.
pub fn markers_in(records: &[WalRecord]) -> crate::Result<Vec<(u64, RedoStreamRef)>> {
    let mut markers = Vec::new();
    for record in records {
        if RecordType::from_raw(record.logical_record_type()) != Some(RecordType::TransactionRedo) {
            continue;
        }
        if let Some(reference) =
            RedoStreamRef::of_marker(&RedoRecord::from_bytes(&record.payload)?)?
        {
            markers.push((record.header.lsn, reference));
        }
    }
    Ok(markers)
}

/// The content of `reference` joined from the chunk records `chunks` holds,
/// `None` when a chunk has no piece among them or straddles the bounds of
/// `chunks` (missing leading or trailing pieces).
fn joined_in(
    chunks: &BTreeMap<u64, &WalRecord>,
    reference: &RedoStreamRef,
) -> crate::Result<Option<Vec<u8>>> {
    let mut content = Vec::with_capacity(usize::try_from(reference.len).unwrap_or(0));
    let bounds = chunks
        .keys()
        .next()
        .and_then(|&first| chunks.keys().next_back().map(|&last| (first, last)));
    for chunk in &reference.chunks {
        let Some((first_avail, last_avail)) = bounds else {
            return Ok(None);
        };
        if chunk.first_lsn < first_avail || chunk.last_lsn > last_avail {
            return Ok(None);
        }
        let start = content.len();
        let mut next_piece = 0u32;
        let mut pieces = None;
        for record in chunks
            .range(chunk.first_lsn..=chunk.last_lsn)
            .map(|(_, record)| record)
        {
            let RedoChunkRecord::Piece(piece) = RedoChunkRecord::from_bytes(&record.payload)?
            else {
                continue;
            };
            if piece.header.stream != reference.stream || piece.header.index != chunk.index {
                continue;
            }
            if piece.piece != next_piece {
                return Err(crate::Error::SegmentCorrupted {
                    detail: format!(
                        "chunk {} of redo stream {:?}: piece {} sits where piece {next_piece} \
                         belongs",
                        chunk.index, reference.stream, piece.piece
                    ),
                });
            }
            pieces = Some(piece.pieces);
            next_piece += 1;
            content.extend_from_slice(&piece.bytes);
        }
        if pieces.is_none() {
            return Ok(None);
        }
        if pieces != Some(next_piece) {
            return Err(crate::Error::SegmentCorrupted {
                detail: format!(
                    "chunk {} of redo stream {:?}: {next_piece} of {pieces:?} pieces in the WAL",
                    chunk.index, reference.stream
                ),
            });
        }
        chunk.check(reference.stream, content.get(start..).unwrap_or_default())?;
    }
    Ok(Some(content))
}

#[cfg(test)]
#[path = "stream_expand_tests.rs"]
mod tests;
