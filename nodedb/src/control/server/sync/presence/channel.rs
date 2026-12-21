// SPDX-License-Identifier: BUSL-1.1

//! Per-channel presence state: subscriber tracking and broadcast generation.

use std::collections::{HashMap, HashSet};
use std::time::Instant;

use nodedb_types::sync::wire::{PeerPresence, PresenceBroadcastMsg, PresenceLeaveMsg};

use super::types::PeerState;

/// State for a single presence channel (e.g., `"doc:doc-123"`).
///
/// Tracks all peers currently present in the channel and generates
/// broadcast/leave messages for state changes.
#[derive(Debug)]
pub struct ChannelState {
    /// Channel name (e.g., `"doc:doc-123"`).
    name: String,
    /// Active peers: `session_id → PeerState`.
    /// Keyed by session_id (not user_id) because a single user may have
    /// multiple sessions (multiple tabs/devices).
    peers: HashMap<String, PeerState>,
    /// Sessions that receive the channel's frames without being present:
    /// a shape subscription joins its channel this way, before the session
    /// sends any update of its own.
    listeners: HashSet<String>,
}

impl ChannelState {
    /// Create a new empty channel.
    pub fn new(name: String) -> Self {
        Self {
            name,
            peers: HashMap::new(),
            listeners: HashSet::new(),
        }
    }

    /// Number of active peers in this channel.
    pub fn peer_count(&self) -> usize {
        self.peers.len()
    }

    /// Whether the channel has no peer and no listener (can be garbage
    /// collected).
    pub fn is_empty(&self) -> bool {
        self.peers.is_empty() && self.listeners.is_empty()
    }

    /// Add a session that receives the channel's frames without being
    /// present.
    pub fn add_listener(&mut self, session_id: &str) {
        self.listeners.insert(session_id.to_owned());
    }

    /// Remove a listening session. Its leave sends nothing: it was never
    /// present.
    pub fn remove_listener(&mut self, session_id: &str) {
        self.listeners.remove(session_id);
    }

    /// Add or update a peer's presence state.
    ///
    /// Returns a `PresenceBroadcastMsg` containing all current peers
    /// (to be sent to all subscribers except the sender).
    pub fn upsert_peer(&mut self, session_id: &str, peer: PeerState) -> PresenceBroadcastMsg {
        self.peers.insert(session_id.to_owned(), peer);
        self.build_broadcast()
    }

    /// Remove a peer by session ID.
    ///
    /// Returns `Some(PresenceLeaveMsg)` if the peer existed, `None` otherwise.
    pub fn remove_peer(&mut self, session_id: &str) -> Option<PresenceLeaveMsg> {
        let removed = self.peers.remove(session_id)?;
        Some(PresenceLeaveMsg {
            channel: self.name.clone(),
            user_id: removed.user_id,
        })
    }

    /// Sweep expired peers whose last update exceeds `ttl_ms`.
    ///
    /// Returns a list of `PresenceLeaveMsg` for each expired peer.
    pub fn sweep_expired(&mut self, ttl_ms: u64) -> Vec<PresenceLeaveMsg> {
        let mut expired = Vec::new();
        self.peers.retain(|_session_id, peer| {
            if peer.elapsed_ms() > ttl_ms {
                expired.push(PresenceLeaveMsg {
                    channel: self.name.clone(),
                    user_id: peer.user_id.clone(),
                });
                false
            } else {
                true
            }
        });
        expired
    }

    /// Build a broadcast message with all current peers.
    pub fn build_broadcast(&self) -> PresenceBroadcastMsg {
        let now = Instant::now();
        let peers = self
            .peers
            .values()
            .map(|p| PeerPresence {
                user_id: p.user_id.clone(),
                state: p.state.clone(),
                last_seen_ms: now.duration_since(p.last_seen).as_millis() as u64,
            })
            .collect();
        PresenceBroadcastMsg {
            channel: self.name.clone(),
            peers,
        }
    }

    /// The session IDs a broadcast fans out to: every peer and every
    /// listener, each once.
    pub fn session_ids(&self) -> impl Iterator<Item = &str> {
        self.peers.keys().map(|s| s.as_str()).chain(
            self.listeners
                .iter()
                .filter(|s| !self.peers.contains_key(s.as_str()))
                .map(|s| s.as_str()),
        )
    }

    /// Check if a specific session is subscribed to this channel, as a
    /// peer or a listener.
    pub fn has_session(&self, session_id: &str) -> bool {
        self.peers.contains_key(session_id) || self.listeners.contains(session_id)
    }
}

#[cfg(test)]
#[path = "channel_tests.rs"]
mod tests;
