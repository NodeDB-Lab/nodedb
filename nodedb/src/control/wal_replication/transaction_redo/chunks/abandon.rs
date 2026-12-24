// SPDX-License-Identifier: BUSL-1.1

//! The session streams whose abandon is still to apply.
//!
//! The session proposes an abandon once. When that proposal fails, the
//! stream joins this queue, and the abandoner retries it until an abandon
//! applies. A stream that opens after its abandon applied joins it too (see
//! [`super::abandoned`]). A stream leaves the queue too when its final entry takes it. An
//! open stream also leaves when a later term of its group closes it. A
//! stream that never opened here has no term to end, so it leaves when its
//! abandon or its final entry applies, or when the group's leader takes the
//! abandon of a node that left the group.

use std::sync::Arc;
use std::sync::atomic::Ordering;

use tokio::sync::Notify;

use crate::control::wal_replication::encode::RedoEntryTarget;
use crate::wal::RedoStreamId;
use crate::wal::manager::RedoChunkPlacement;

use super::store::RedoChunkStore;

/// One queued abandon whose stream is open on this node.
#[derive(Debug, Clone, Copy)]
pub struct DueAbandon {
    pub stream: RedoStreamId,
    /// Where the abandon entry goes.
    pub target: RedoEntryTarget,
    /// The data group whose log carries the stream.
    pub group_id: u64,
    /// The Raft term of the stream's first chunk entry.
    pub term: u64,
    /// The stream's declared byte length.
    pub len: u64,
}

impl From<RedoChunkPlacement> for RedoEntryTarget {
    fn from(placement: RedoChunkPlacement) -> Self {
        Self {
            tenant_id: placement.tenant_id,
            database_id: placement.database_id,
            vshard_id: placement.vshard_id,
        }
    }
}

impl RedoChunkStore {
    /// Queue the abandon of `stream` for the abandoner, and wake it.
    pub fn queue_abandon(&self, stream: RedoStreamId, target: RedoEntryTarget) {
        self.lock().abandons.insert(stream, target);
        self.abandon_wake.notify_one();
    }

    /// Every queued abandon and its target, open stream or not. A stream
    /// whose first chunk never applies has no other way out of the queue.
    pub fn queued_abandons(&self) -> Vec<(RedoStreamId, RedoEntryTarget)> {
        self.lock()
            .abandons
            .iter()
            .map(|(stream, target)| (*stream, *target))
            .collect()
    }

    /// The queued abandons whose stream is open here, each with the facts of
    /// its stream.
    pub fn due_abandons(&self) -> Vec<DueAbandon> {
        let state = self.lock();
        let streams = &state.streams;
        state
            .abandons
            .iter()
            .filter_map(|(stream, target)| {
                streams.get(stream).map(|open| DueAbandon {
                    stream: *stream,
                    target: *target,
                    group_id: open.group_id,
                    term: open.term,
                    len: open.len,
                })
            })
            .collect()
    }

    /// Remove `stream` from the queue: another node's leader took its
    /// abandon, and this node applies no entry of the group. An abandon that
    /// applies here leaves the queue in [`RedoChunkStore::abandon`].
    pub fn settle_abandon(&self, stream: &RedoStreamId) {
        self.lock().abandons.remove(stream);
    }

    /// Remove `stream` from the queue unless it is open here. A snapshot
    /// install can cover the abandon entry, and then no apply removes it. An
    /// open stream was queued again after the abandon, so it stays.
    pub fn settle_closed_abandon(&self, stream: &RedoStreamId) {
        let mut state = self.lock();
        if !state.streams.contains_key(stream) {
            state.abandons.remove(stream);
        }
    }

    /// Wakes the abandoner when an abandon is queued.
    pub fn abandon_wake(&self) -> Arc<Notify> {
        Arc::clone(&self.abandon_wake)
    }

    /// Claim the one abandoner task of this store. `false` when one runs.
    pub fn claim_abandoner(&self) -> bool {
        !self.abandoner.swap(true, Ordering::AcqRel)
    }
}

#[cfg(test)]
#[path = "abandon_tests.rs"]
mod tests;
