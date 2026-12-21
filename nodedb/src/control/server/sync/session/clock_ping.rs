// SPDX-License-Identifier: BUSL-1.1

//! Vector clock sync + ping/pong.

use std::time::Instant;

use tracing::debug;

use super::super::wire::*;
use super::state::SyncSession;

/// Maximum number of distinct collections tracked in a session's `server_clock`.
pub const MAX_VECTOR_CLOCK_COLLECTIONS: usize = 10_000;

impl SyncSession {
    /// Update the server's view of the client's clock and return the
    /// server's current clock.
    ///
    /// Rejects with [`crate::Error::LimitExceeded`] before mutating
    /// `server_clock` if applying `msg.clocks` would exceed
    /// [`MAX_VECTOR_CLOCK_COLLECTIONS`].
    pub fn handle_vector_clock_sync(
        &mut self,
        msg: &VectorClockSyncMsg,
    ) -> crate::Result<Option<SyncFrame>> {
        self.last_activity = Instant::now();
        let new_collections = msg
            .clocks
            .keys()
            .filter(|collection| !self.server_clock.contains_key(*collection))
            .count();
        let projected = self.server_clock.len().saturating_add(new_collections);
        if projected > MAX_VECTOR_CLOCK_COLLECTIONS {
            return Err(crate::Error::LimitExceeded {
                limit_name: "vector_clock_collections",
                value: projected as u64,
                max: MAX_VECTOR_CLOCK_COLLECTIONS as u64,
            });
        }
        for (collection, lsn) in &msg.clocks {
            self.server_clock
                .entry(collection.clone())
                .and_modify(|v| *v = (*v).max(*lsn))
                .or_insert(*lsn);
        }
        debug!(
            session = %self.session_id,
            collections = msg.clocks.len(),
            "vector clock sync"
        );
        let response = VectorClockSyncMsg {
            clocks: self.server_clock.clone(),
            sender_id: 0,
        };
        Ok(SyncFrame::try_encode(
            SyncMessageType::VectorClockSync,
            &response,
        ))
    }

    pub fn handle_ping(&mut self, msg: &PingPongMsg) -> Option<SyncFrame> {
        self.last_activity = Instant::now();
        let pong = PingPongMsg {
            timestamp_ms: msg.timestamp_ms,
            is_pong: true,
        };
        SyncFrame::try_encode(SyncMessageType::PingPong, &pong)
    }
}

#[cfg(test)]
#[path = "clock_ping_tests.rs"]
mod tests;
