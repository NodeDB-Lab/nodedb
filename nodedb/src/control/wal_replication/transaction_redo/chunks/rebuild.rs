// SPDX-License-Identifier: BUSL-1.1

//! Rebuild the open streams from the WAL at boot.
//!
//! A chunk entry's records are durable before its entry concludes, and its
//! key rides its last piece, so a re-delivered chunk entry is skipped as a
//! repeat. The store must hold that chunk again from its records. Boot reads
//! every `RedoChunk` record in WAL order and keeps a stream open unless:
//!
//! - a `Closed` record names it (an abandon);
//! - a later snapshot install of its group replaced the group's streams;
//! - a session stream's final entry key is on a record (the final applied);
//! - a stamped transaction redo names a Calvin stream's position.
//!
//! A chunk after its session stream's `Closed` record opens the stream again.
//! The rebuild queues another abandon for it.
//!
//! A stream keeps its chunks from index `0` up to the first chunk with a
//! missing piece. That chunk's entry never concluded, so it applies again.
//! The store holds each kept chunk's position, length and checksum, never
//! its bytes.
//!
//! Every installed stream marker whose chunks the WAL still holds keeps them
//! until a checkpoint passes the marker: its readers rebuild the marker's
//! rows from them at every boot. The rebuild takes that hold.
//! The change stream keeps the marker's entry too, while its change events
//! can stage again from those chunks (see `change_stream::unjournaled`).

use std::collections::{BTreeMap, HashSet};

use nodedb_wal::WalRecord;
use nodedb_wal::record::RecordType;

use crate::control::wal_replication::encode::RedoEntryTarget;
use crate::types::{DatabaseId, Lsn, TenantId, VShardId};
use crate::wal::{
    CalvinPositionId, RedoChunkHeader, RedoChunkRecord, RedoChunkRef, RedoRecord, RedoStreamId,
};

use super::store::RedoChunkStore;
use super::stream::OpenStream;

/// What a boot rebuild found.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub struct RebuildStats {
    /// Streams the store holds open again.
    pub open: usize,
    /// Streams the WAL shows closed.
    pub closed: usize,
}

/// The pieces of one chunk read so far.
struct ChunkPieces {
    pieces: u32,
    got: BTreeMap<u32, Vec<u8>>,
    first: u64,
    last: u64,
}

/// One stream read so far.
struct Building {
    /// Where the stream's first record says its entries go.
    target: RedoEntryTarget,
    group_id: u64,
    term: u64,
    len: u64,
    chunks: BTreeMap<u32, ChunkPieces>,
}

impl Building {
    fn new(record: &WalRecord, header: &RedoChunkHeader) -> Self {
        Self {
            target: RedoEntryTarget {
                tenant_id: TenantId::new(record.header.tenant_id),
                database_id: DatabaseId::new(record.header.database_id),
                vshard_id: VShardId::new(record.header.vshard_id),
            },
            group_id: header.group_id,
            term: header.term,
            len: header.len,
            chunks: BTreeMap::new(),
        }
    }

    /// The references of the whole chunks from index `0`, the first
    /// record's LSN, and the bytes they hold. `None` when chunk `0` is not
    /// whole.
    fn whole_prefix(self) -> Option<(Vec<RedoChunkRef>, u64, u64)> {
        let mut chunks = Vec::new();
        let mut first = u64::MAX;
        let mut held = 0u64;
        for (index, chunk) in self.chunks {
            let whole = index as usize == chunks.len()
                && chunk.got.len() == chunk.pieces as usize
                && chunk.got.keys().copied().eq(0..chunk.pieces);
            if !whole {
                break;
            }
            first = first.min(chunk.first);
            let mut crc = 0u32;
            let mut len = 0u64;
            for bytes in chunk.got.values() {
                crc = crc32c::crc32c_append(crc, bytes);
                len += bytes.len() as u64;
            }
            held += len;
            chunks.push(RedoChunkRef {
                index,
                first_lsn: chunk.first,
                last_lsn: chunk.last,
                len,
                crc,
            });
        }
        (!chunks.is_empty()).then_some((chunks, first, held))
    }
}

impl RedoChunkStore {
    /// Rebuild the open streams from `records`, the whole WAL in LSN order.
    /// Runs at boot, before the data-group apply loop starts.
    pub fn rebuild(&self, records: &[WalRecord]) -> crate::Result<RebuildStats> {
        let mut building: BTreeMap<RedoStreamId, Building> = BTreeMap::new();
        let mut keys: HashSet<u64> = HashSet::new();
        let mut redo_records: Vec<&WalRecord> = Vec::new();
        let mut chunk_lsns: HashSet<u64> = HashSet::new();
        let mut abandoned: Vec<RedoStreamId> = Vec::new();
        let mut closed = 0usize;
        for record in records {
            let key = record.apply_key();
            if key != 0 {
                keys.insert(key);
            }
            match RecordType::from_raw(record.logical_record_type()) {
                Some(RecordType::RedoChunk) => {
                    chunk_lsns.insert(record.header.lsn);
                    match RedoChunkRecord::from_bytes(&record.payload)? {
                        RedoChunkRecord::Piece(piece) => {
                            let stream = building
                                .entry(piece.header.stream)
                                .or_insert_with(|| Building::new(record, &piece.header));
                            let chunk =
                                stream
                                    .chunks
                                    .entry(piece.header.index)
                                    .or_insert(ChunkPieces {
                                        pieces: piece.pieces,
                                        got: BTreeMap::new(),
                                        first: record.header.lsn,
                                        last: record.header.lsn,
                                    });
                            chunk.first = chunk.first.min(record.header.lsn);
                            chunk.last = chunk.last.max(record.header.lsn);
                            chunk.got.insert(piece.piece, piece.bytes);
                        }
                        RedoChunkRecord::Closed { stream } => {
                            closed += usize::from(building.remove(&stream).is_some());
                            abandoned.push(stream);
                        }
                    }
                }
                Some(RecordType::SnapshotInstalled) => {
                    if let Ok(raw) = <[u8; 8]>::try_from(record.payload.as_slice()) {
                        let group_id = u64::from_le_bytes(raw);
                        let before = building.len();
                        building.retain(|_, stream| stream.group_id != group_id);
                        closed += before - building.len();
                    }
                }
                Some(RecordType::TransactionRedo) => redo_records.push(record),
                _ => {}
            }
        }
        for (marker, reference) in crate::wal::redo::markers_in(records)? {
            if let Some(first) = reference.first_lsn()
                && chunk_lsns.contains(&first)
            {
                self.wal
                    .floor_holds()
                    .hold_until_checkpoint(Lsn::new(first), Lsn::new(marker));
            }
        }
        let applied_positions = if building
            .keys()
            .any(|stream| stream.calvin_position().is_some())
        {
            stamped_positions(&redo_records)?
        } else {
            HashSet::new()
        };
        let mut state = self.lock();
        for stream in abandoned {
            state.abandoned.remember(stream);
        }
        let mut open = 0usize;
        for (stream, built) in building {
            let finished = match stream {
                RedoStreamId::Session {
                    idempotency_key, ..
                } => keys.contains(&idempotency_key),
                RedoStreamId::Calvin { .. } | RedoStreamId::MirrorCalvin { .. } => stream
                    .calvin_position()
                    .is_some_and(|at| applied_positions.contains(&at)),
            };
            if finished {
                closed += 1;
                continue;
            }
            let (group_id, term, len) = (built.group_id, built.term, built.len);
            let target = built.target;
            let Some((chunks, first, held)) = built.whole_prefix() else {
                continue;
            };
            let hold = self.wal.floor_holds().hold(Lsn::new(first));
            if state.abandoned.contains(&stream) {
                state.abandons.insert(stream, target);
            }
            state.streams.insert(
                stream,
                OpenStream {
                    stream,
                    group_id,
                    term,
                    len,
                    chunks,
                    held,
                    hold,
                },
            );
            open += 1;
        }
        self.note_open(&state);
        Ok(RebuildStats { open, closed })
    }
}

/// The Calvin position every stamped transaction redo names.
fn stamped_positions(records: &[&WalRecord]) -> crate::Result<HashSet<CalvinPositionId>> {
    let mut positions = HashSet::new();
    for record in records {
        if let Some(stamp) = RedoRecord::from_bytes(&record.payload)?.calvin_stamp {
            positions.insert(CalvinPositionId {
                mirror_database: stamp.mirror_database,
                vshard: stamp.vshard_id,
                epoch: stamp.epoch,
                position: stamp.position,
            });
        }
    }
    Ok(positions)
}

#[cfg(test)]
#[path = "rebuild_tests.rs"]
mod tests;
