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
mod tests {
    use super::*;
    use std::collections::HashMap;

    fn make_session() -> SyncSession {
        SyncSession::new("test-session-1".into())
    }

    #[test]
    fn ping_pong() {
        let mut session = make_session();

        let ping = PingPongMsg {
            timestamp_ms: 99999,
            is_pong: false,
        };
        let response = session.handle_ping(&ping).expect("ping response");
        let pong: PingPongMsg = response.decode_body().unwrap();
        assert!(pong.is_pong);
        assert_eq!(pong.timestamp_ms, 99999);
    }

    #[test]
    fn vector_clock_sync() {
        let mut session = make_session();
        session.authenticated = true;

        let mut clocks = HashMap::new();
        clocks.insert("orders".into(), 42u64);

        let msg = VectorClockSyncMsg {
            clocks,
            sender_id: 5,
        };
        let response = session
            .handle_vector_clock_sync(&msg)
            .expect("within collection limit")
            .expect("clock sync response");
        let sync: VectorClockSyncMsg = response.decode_body().unwrap();
        assert_eq!(*sync.clocks.get("orders").unwrap(), 42);
    }

    #[test]
    fn vector_clock_sync_rejects_excess_collections_without_truncating() {
        let mut session = make_session();
        session.authenticated = true;

        // A single frame pushing past MAX_VECTOR_CLOCK_COLLECTIONS must fail
        // atomically without mutating server_clock.
        let mut oversized = HashMap::with_capacity(MAX_VECTOR_CLOCK_COLLECTIONS + 1);
        for i in 0..=MAX_VECTOR_CLOCK_COLLECTIONS {
            oversized.insert(format!("col_{i}"), i as u64);
        }
        let err = session
            .handle_vector_clock_sync(&VectorClockSyncMsg {
                clocks: oversized,
                sender_id: 1,
            })
            .unwrap_err();
        assert!(matches!(
            err,
            crate::Error::LimitExceeded {
                limit_name: "vector_clock_collections",
                value,
                max,
            } if value == (MAX_VECTOR_CLOCK_COLLECTIONS + 1) as u64
                && max == MAX_VECTOR_CLOCK_COLLECTIONS as u64
        ));
        assert!(session.server_clock.is_empty());

        // Filling right up to MAX_VECTOR_CLOCK_COLLECTIONS succeeds, and
        // updating existing collections at the cap also succeeds.
        let mut at_cap = HashMap::with_capacity(MAX_VECTOR_CLOCK_COLLECTIONS);
        for i in 0..MAX_VECTOR_CLOCK_COLLECTIONS {
            at_cap.insert(format!("col_{i}"), i as u64);
        }
        assert!(
            session
                .handle_vector_clock_sync(&VectorClockSyncMsg {
                    clocks: at_cap,
                    sender_id: 1,
                })
                .expect("at-cap sync succeeds")
                .is_some()
        );
        assert_eq!(session.server_clock.len(), MAX_VECTOR_CLOCK_COLLECTIONS);

        let update_existing = HashMap::from([("col_0".to_string(), 999_999u64)]);
        assert!(
            session
                .handle_vector_clock_sync(&VectorClockSyncMsg {
                    clocks: update_existing,
                    sender_id: 1,
                })
                .expect("updating existing key at cap succeeds")
                .is_some()
        );
        assert_eq!(session.server_clock.get("col_0"), Some(&999_999));

        // Adding one more new collection past the cap must fail explicitly.
        let overflow = HashMap::from([("extra_col".to_string(), 1u64)]);
        let err = session
            .handle_vector_clock_sync(&VectorClockSyncMsg {
                clocks: overflow,
                sender_id: 1,
            })
            .unwrap_err();
        assert!(matches!(
            err,
            crate::Error::LimitExceeded {
                limit_name: "vector_clock_collections",
                ..
            }
        ));
        assert!(!session.server_clock.contains_key("extra_col"));
        assert_eq!(session.server_clock.len(), MAX_VECTOR_CLOCK_COLLECTIONS);
    }
}
