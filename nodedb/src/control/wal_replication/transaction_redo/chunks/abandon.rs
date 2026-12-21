// SPDX-License-Identifier: BUSL-1.1

//! The session streams whose abandon proposal failed.
//!
//! The session proposes an abandon once. When that proposal fails, the
//! stream joins this queue, and the abandoner retries it while the stream is
//! open on this node. The stream closes once its proposer's term ends, so
//! the term bounds the retries.

use std::sync::Arc;
use std::sync::atomic::Ordering;

use tokio::sync::Notify;

use crate::control::wal_replication::encode::RedoEntryTarget;
use crate::wal::RedoStreamId;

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

impl RedoChunkStore {
    /// Queue the abandon of `stream` for the abandoner, and wake it.
    pub fn queue_abandon(&self, stream: RedoStreamId, target: RedoEntryTarget) {
        self.lock().abandons.insert(stream, target);
        self.abandon_wake.notify_one();
    }

    /// The queued abandons whose stream is open. Drops every queued abandon
    /// whose stream closed.
    pub fn due_abandons(&self) -> Vec<DueAbandon> {
        let mut state = self.lock();
        let state = &mut *state;
        let streams = &state.streams;
        state
            .abandons
            .retain(|stream, _| streams.contains_key(stream));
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

    /// Remove `stream` from the queue: its abandon applied on this node.
    pub fn settle_abandon(&self, stream: &RedoStreamId) {
        self.lock().abandons.remove(stream);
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
