// SPDX-License-Identifier: BUSL-1.1

//! The session streams whose abandon applied on this node.
//!
//! A first chunk can apply after its stream's abandon: the session gave up
//! while the chunk was still on its way to the leader. Every replica then
//! opens the stream again, and nothing else closes it before its group's
//! next term. A node that remembers the abandon queues another one, and that
//! entry closes the stream on every replica.
//!
//! The memory never refuses a chunk. It differs between replicas after a
//! snapshot install, a restart or an eviction, and only the log decides a
//! chunk. Several replicas can each queue an abandon for one stream. The
//! first closes it, and the others drop nothing.

use std::collections::{HashSet, VecDeque};

use crate::wal::RedoStreamId;

/// How many abandoned streams the node remembers. Past it the oldest goes. A
/// late chunk of a forgotten stream stays open until its group's next term.
const MAX_REMEMBERED: usize = 4096;

/// The latest abandoned session streams, oldest first.
#[derive(Default)]
pub(super) struct AbandonedStreams {
    order: VecDeque<RedoStreamId>,
    known: HashSet<RedoStreamId>,
}

impl AbandonedStreams {
    /// Remember the abandon of `stream`. Only a session abandons its stream
    /// for good, so any other stream is not kept.
    pub(super) fn remember(&mut self, stream: RedoStreamId) {
        if !matches!(stream, RedoStreamId::Session { .. }) || !self.known.insert(stream) {
            return;
        }
        self.order.push_back(stream);
        if self.order.len() > MAX_REMEMBERED
            && let Some(oldest) = self.order.pop_front()
        {
            self.known.remove(&oldest);
        }
    }

    pub(super) fn contains(&self, stream: &RedoStreamId) -> bool {
        self.known.contains(stream)
    }
}

#[cfg(test)]
#[path = "abandoned_tests.rs"]
mod tests;
