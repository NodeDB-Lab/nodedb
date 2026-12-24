// SPDX-License-Identifier: BUSL-1.1

//! The node's open chunked redo streams.
//!
//! Every replica decides each chunk and final entry from the log alone: the
//! chunk order, the stream term and the declared lengths. No replica refuses
//! an entry for its own memory. The group leader bounds memory instead: its
//! write gate admits a stream's first chunk only while this node's open and
//! admitted stream bytes, plus the new stream's length, stay within
//! `tuning.calvin.max_open_redo_bytes`. A node then holds at most that cap
//! per data group it hosts.
//!
//! A stream closes when its final entry takes it, when its proposer abandons
//! it, when its group applies an entry of a later term, when its Calvin
//! position applies through another copy, or when this node stops hosting
//! its group.

use std::collections::{BTreeMap, BTreeSet, HashMap};
use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};
use std::sync::{Arc, Mutex, MutexGuard};
use std::time::Instant;

use nodedb_types::config::tuning::CalvinTuning;
use tokio::sync::Notify;

use crate::control::metrics::SystemMetrics;
use crate::control::wal_replication::encode::RedoEntryTarget;
use crate::types::Lsn;
use crate::wal::manager::{ChunkLsns, RedoChunkPlacement, WalFloorHold};
use crate::wal::{
    CalvinPositionId, RedoChunkHeader, RedoChunkRef, RedoStreamId, WalManager, chunk_crc,
};

use super::abandoned::AbandonedStreams;
use super::error::RedoChunkError;
use super::stream::OpenStream;

/// The size bounds of chunked redo.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct RedoChunkLimits {
    /// Largest encoded redo entry a proposer puts in a data-group log.
    pub max_entry_bytes: usize,
    /// Most bytes of open streams the leader admits on its node.
    pub max_open_bytes: u64,
    /// Maximum WAL bytes retained by active floor holds before the leader refuses new streams.
    pub max_wal_floor_lag_bytes: u64,
}

impl RedoChunkLimits {
    pub fn from_tuning(tuning: &CalvinTuning) -> Self {
        Self {
            max_entry_bytes: tuning.max_redo_entry_bytes,
            max_open_bytes: tuning.max_open_redo_bytes,
            max_wal_floor_lag_bytes: tuning.max_wal_floor_lag_bytes,
        }
    }
}

/// A first chunk the leader admitted that has not applied yet.
#[derive(Debug, Clone, Copy)]
pub(super) struct Pending {
    pub(super) len: u64,
    /// The proposer's deadline. Past it the admission counts no more.
    pub(super) until: Instant,
}

/// The floor of a stream whose final entry failed on this node.
pub(super) struct ParkedStream {
    pub(super) group_id: u64,
    /// Keeps the floor until the stream drops.
    pub(super) _hold: WalFloorHold,
}

#[derive(Default)]
pub(super) struct StoreState {
    pub(super) streams: BTreeMap<RedoStreamId, OpenStream>,
    pub(super) pending: HashMap<RedoStreamId, Pending>,
    /// Streams whose final entry failed on this node. The next boot rebuilds
    /// them from the records their floors keep.
    pub(super) parked: Vec<ParkedStream>,
    /// Session streams whose abandon proposal failed or that opened after
    /// their abandon, and the target the abandon entry goes to. The abandoner
    /// retries each, open here or not, until it leaves this map.
    pub(super) abandons: BTreeMap<RedoStreamId, RedoEntryTarget>,
    /// Session streams whose abandon applied here.
    pub(super) abandoned: AbandonedStreams,
}

/// One committed chunk entry, as the apply loop hands it over.
#[derive(Debug, Clone)]
pub struct ChunkApply {
    pub group_id: u64,
    /// The Raft term of the chunk entry.
    pub term: u64,
    /// The chunk entry's idempotency key.
    pub apply_key: u64,
    pub placement: RedoChunkPlacement,
    pub stream: RedoStreamId,
    pub index: u32,
    /// The byte length of the whole stream.
    pub len: u64,
    pub bytes: Vec<u8>,
}

/// The node's open chunked redo streams.
pub struct RedoChunkStore {
    pub(super) wal: Arc<WalManager>,
    limits: RedoChunkLimits,
    metrics: Option<Arc<SystemMetrics>>,
    pub(super) state: Mutex<StoreState>,
    /// How many streams are open: the per-entry term check skips the lock
    /// when none is.
    open_count: AtomicUsize,
    /// Wakes the abandoner when a failed abandon is queued.
    pub(super) abandon_wake: Arc<Notify>,
    /// Whether an abandoner task runs for this store.
    pub(super) abandoner: AtomicBool,
    /// The data groups whose replica here owes a snapshot install (see
    /// [`super::owed`]). A leaf lock, apart from `state`.
    pub(super) owed: Mutex<BTreeSet<u64>>,
}

impl RedoChunkStore {
    pub fn new(wal: Arc<WalManager>, limits: RedoChunkLimits) -> Self {
        Self {
            wal,
            limits,
            metrics: None,
            state: Mutex::new(StoreState::default()),
            open_count: AtomicUsize::new(0),
            abandon_wake: Arc::new(Notify::new()),
            abandoner: AtomicBool::new(false),
            owed: Mutex::new(BTreeSet::new()),
        }
    }

    pub fn with_metrics(mut self, metrics: Arc<SystemMetrics>) -> Self {
        self.metrics = Some(metrics);
        self
    }

    pub fn limits(&self) -> RedoChunkLimits {
        self.limits
    }

    pub(super) fn lock(&self) -> MutexGuard<'_, StoreState> {
        self.state.lock().unwrap_or_else(|p| p.into_inner())
    }

    /// Record how many streams `state` holds open.
    pub(super) fn note_open(&self, state: &StoreState) {
        self.open_count
            .store(state.streams.len(), Ordering::Release);
    }

    /// How many streams are open.
    pub fn open_streams(&self) -> usize {
        self.open_count.load(Ordering::Acquire)
    }

    /// The declared bytes of every open stream.
    pub fn open_bytes(&self) -> u64 {
        self.lock().streams.values().map(|open| open.len).sum()
    }

    /// Admit the first chunk of `stream`, declaring `len` bytes, on this
    /// group leader. The admission counts until the chunk applies here or
    /// `until` passes. A re-proposal of an admitted or open stream passes.
    pub fn admit_stream(
        &self,
        stream: RedoStreamId,
        len: u64,
        until: Instant,
    ) -> Result<(), RedoChunkError> {
        let now = Instant::now();
        {
            let mut state = self.lock();
            state.pending.retain(|_, pending| pending.until > now);
            if state.streams.contains_key(&stream) {
                return Ok(());
            }
            if let Some(pending) = state.pending.get_mut(&stream) {
                pending.until = pending.until.max(until);
                return Ok(());
            }
            let open = state.streams.values().map(|open| open.len).sum::<u64>()
                + state
                    .pending
                    .values()
                    .map(|pending| pending.len)
                    .sum::<u64>();
            let cap = self.limits.max_open_bytes;
            if open.saturating_add(len) > cap {
                return Err(RedoChunkError::StoreFull {
                    stream,
                    open,
                    len,
                    cap,
                });
            }
        }

        // Release `self.state` before reading `wal_floor_stats()` so lock order
        // never inverts against `hold_chunk` (`state` -> `floor_holds`).
        let wal_cap = self.limits.max_wal_floor_lag_bytes;
        if wal_cap > 0 {
            let stats = self.wal.wal_floor_stats();
            if stats.retained_bytes >= wal_cap {
                if let Some(m) = &self.metrics {
                    m.wal_floor_backpressure_total
                        .fetch_add(1, Ordering::Relaxed);
                }
                return Err(RedoChunkError::WalFloorLagExceeded {
                    stream,
                    lowest_lsn: stats.lowest_lsn,
                    retained_bytes: stats.retained_bytes,
                    cap: wal_cap,
                });
            }
        }

        let now = Instant::now();
        let mut state = self.lock();
        state.pending.retain(|_, pending| pending.until > now);
        if state.streams.contains_key(&stream) {
            return Ok(());
        }
        if let Some(pending) = state.pending.get_mut(&stream) {
            pending.until = pending.until.max(until);
            return Ok(());
        }
        let open = state.streams.values().map(|open| open.len).sum::<u64>()
            + state
                .pending
                .values()
                .map(|pending| pending.len)
                .sum::<u64>();
        let cap = self.limits.max_open_bytes;
        if open.saturating_add(len) > cap {
            return Err(RedoChunkError::StoreFull {
                stream,
                open,
                len,
                cap,
            });
        }
        state.pending.insert(stream, Pending { len, until });
        Ok(())
    }

    /// Apply one chunk: check it against its stream, append its records
    /// keyed with the entry's key, wait until they are durable, then hold it.
    pub async fn apply_chunk(&self, chunk: ChunkApply) -> Result<(), RedoChunkError> {
        self.check_chunk(&chunk)?;
        let header = RedoChunkHeader {
            stream: chunk.stream,
            group_id: chunk.group_id,
            term: chunk.term,
            len: chunk.len,
            index: chunk.index,
        };
        let lsns = self
            .wal
            .append_redo_chunk(chunk.apply_key, chunk.placement, header, &chunk.bytes)
            .map_err(|e| RedoChunkError::storage(chunk.stream, e))?;
        self.wal
            .wait_durable(lsns.last)
            .await
            .map_err(|e| RedoChunkError::storage(chunk.stream, e))?;
        self.hold_chunk(chunk, lsns);
        Ok(())
    }

    /// Refuse a chunk the stream cannot take next.
    fn check_chunk(&self, chunk: &ChunkApply) -> Result<(), RedoChunkError> {
        let stream = chunk.stream;
        let bytes = chunk.bytes.len() as u64;
        let state = self.lock();
        let Some(open) = state.streams.get(&stream) else {
            if chunk.index != 0 {
                return Err(RedoChunkError::NotOpen { stream });
            }
            if bytes > chunk.len {
                return Err(RedoChunkError::Overflow {
                    stream,
                    held: bytes,
                    len: chunk.len,
                });
            }
            return Ok(());
        };
        let expected = u32::try_from(open.chunks.len()).unwrap_or(u32::MAX);
        if chunk.index != expected {
            return Err(RedoChunkError::OutOfOrder {
                stream,
                index: chunk.index,
                expected,
            });
        }
        if open.group_id != chunk.group_id || open.term != chunk.term {
            return Err(RedoChunkError::TermChanged {
                stream,
                term: chunk.term,
                open_term: open.term,
            });
        }
        if open.len != chunk.len {
            return Err(RedoChunkError::LengthChanged {
                stream,
                declared: chunk.len,
                len: open.len,
            });
        }
        if open.held.saturating_add(bytes) > open.len {
            return Err(RedoChunkError::Overflow {
                stream,
                held: open.held.saturating_add(bytes),
                len: open.len,
            });
        }
        Ok(())
    }

    /// Hold the reference of a durable chunk whose records sit at `lsns`. A
    /// stream that opens after its abandon applied queues another abandon.
    fn hold_chunk(&self, chunk: ChunkApply, lsns: ChunkLsns) {
        let held = chunk.bytes.len() as u64;
        let reference = RedoChunkRef {
            index: chunk.index,
            first_lsn: lsns.first.as_u64(),
            last_lsn: lsns.last.as_u64(),
            len: held,
            crc: chunk_crc(&chunk.bytes),
        };
        let mut state = self.lock();
        match state.streams.get_mut(&chunk.stream) {
            Some(open) => {
                open.held += held;
                open.chunks.push(reference);
            }
            None => {
                state.pending.remove(&chunk.stream);
                if state.abandoned.contains(&chunk.stream) {
                    state.abandons.insert(chunk.stream, chunk.placement.into());
                    self.abandon_wake.notify_one();
                }
                let hold = self.wal.floor_holds().hold(lsns.first);
                state.streams.insert(
                    chunk.stream,
                    OpenStream {
                        stream: chunk.stream,
                        group_id: chunk.group_id,
                        term: chunk.term,
                        len: chunk.len,
                        chunks: vec![reference],
                        held,
                        hold,
                    },
                );
            }
        }
        self.note_open(&state);
    }

    /// Take `stream` for its final entry. The final entry decides it from
    /// the log, so it leaves the store whatever the final entry's outcome.
    pub fn take_for_final(&self, stream: &RedoStreamId) -> Option<OpenStream> {
        let mut state = self.lock();
        let taken = state.streams.remove(stream);
        state.abandons.remove(stream);
        self.note_open(&state);
        taken
    }

    /// Keep the records of a taken stream whose final entry failed on this
    /// node, so the next boot rebuilds the stream for the entry's re-apply.
    pub fn park(&self, open: OpenStream) {
        let group_id = open.group_id;
        let hold = open.into_hold();
        self.lock().parked.push(ParkedStream {
            group_id,
            _hold: hold,
        });
    }

    /// Release a taken stream whose final entry applied durably. The marker
    /// the outcome appended reads the stream's chunk records back at every
    /// boot, so the records stay until a truncation's checkpoint passes
    /// `past`, the LSN below which every record of the outcome sits.
    pub fn retire(&self, open: OpenStream, past: Lsn) {
        let hold = open.into_hold();
        // The checkpoint hold lands before the guard drops, so the floor
        // never lapses in between.
        self.wal
            .floor_holds()
            .hold_until_checkpoint(hold.lsn(), past);
        drop(hold);
    }

    /// Drop `stream` for its abandon entry, and make the drop durable under
    /// the entry's key.
    pub async fn abandon(
        &self,
        stream: RedoStreamId,
        apply_key: u64,
        placement: RedoChunkPlacement,
    ) -> Result<(), RedoChunkError> {
        {
            let mut state = self.lock();
            state.streams.remove(&stream);
            state.pending.remove(&stream);
            state.abandons.remove(&stream);
            state.abandoned.remember(stream);
            self.note_open(&state);
        }
        let lsn = self
            .wal
            .append_redo_stream_closed(apply_key, placement, stream)
            .map_err(|e| RedoChunkError::storage(stream, e))?;
        self.wal
            .wait_durable(lsn)
            .await
            .map_err(|e| RedoChunkError::storage(stream, e))
    }

    /// Drop every stream of `group_id` opened in a term before `term`: the
    /// group applies an entry of `term`, so no earlier term adds an entry.
    pub fn end_terms_before(&self, group_id: u64, term: u64) {
        if self.open_streams() == 0 {
            return;
        }
        let mut state = self.lock();
        let state = &mut *state;
        state.streams.retain(|stream, open| {
            let keep = open.group_id != group_id || open.term >= term;
            if !keep {
                state.abandons.remove(stream);
            }
            keep
        });
        self.note_open(state);
    }

    /// Drop every stream of the Calvin position `at`. The position applied
    /// through one copy of its redo, so no other attempt's stream installs.
    /// The Calvin apply path calls it once the position's install is durable.
    pub fn drop_calvin_position(&self, at: CalvinPositionId) {
        self.drop_applied_calvin_streams(|position| position == at);
    }

    /// Drop every Calvin stream whose position `applied` names. Boot calls
    /// it once the applied ledgers recovered: a position that applied
    /// through one copy installs no other.
    pub fn drop_applied_calvin_streams(&self, applied: impl Fn(CalvinPositionId) -> bool) {
        if self.open_streams() == 0 {
            return;
        }
        let mut state = self.lock();
        state
            .streams
            .retain(|stream, _| !stream.calvin_position().is_some_and(&applied));
        self.note_open(&state);
    }
}

#[cfg(test)]
#[path = "store_tests.rs"]
pub(super) mod tests;
