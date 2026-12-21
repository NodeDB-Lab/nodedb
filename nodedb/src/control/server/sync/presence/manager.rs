// SPDX-License-Identifier: BUSL-1.1

//! PresenceManager: channel subscription, broadcast fan-out, TTL sweeping.
//!
//! Lives entirely in the Control Plane (Tokio, `Send + Sync`). No persistence,
//! no WAL, no SPSC bridge — presence is ephemeral, in-memory only.
//!
//! **Lock strategy**: mutations (upsert/remove) return `OutboundFrames`
//! instead of broadcasting inline. The caller drops the write lock, then
//! sends frames outside the critical section. This keeps lock hold time O(1).

use std::collections::{HashMap, HashSet};
use std::sync::Arc;
use std::time::Instant;

use tokio::sync::mpsc;
use tracing::{debug, info, warn};

use nodedb_types::sync::wire::{PresenceUpdateMsg, SyncFrame, SyncMessageType};

use crate::types::{DatabaseId, TenantId};

use super::channel::ChannelState;
use super::types::{PeerState, PresenceConfig};

/// One presence frame for one subscriber: serialized once, shared across
/// every subscriber of its channel.
///
/// The frame names its channel, so the receiving session checks at push
/// time that it is still a member. A frame queued before the session left
/// the channel does not go out.
#[derive(Debug, Clone)]
pub struct PresenceFrame {
    /// The client-visible channel name the frame belongs to.
    pub channel: Arc<str>,
    /// The encoded `SyncFrame`.
    pub bytes: Arc<Vec<u8>>,
}

/// Handle for sending outbound frames to a specific WebSocket session.
#[derive(Debug, Clone)]
pub struct SessionSender {
    tx: mpsc::Sender<PresenceFrame>,
}

impl SessionSender {
    pub fn new(tx: mpsc::Sender<PresenceFrame>) -> Self {
        Self { tx }
    }

    /// Try to send one frame. Returns `false` if buffer full or closed.
    pub fn try_send(&self, frame: &PresenceFrame) -> bool {
        self.tx.try_send(frame.clone()).is_ok()
    }
}

/// Frames to send after releasing the write lock.
///
/// The caller collects these from mutation methods, drops the lock,
/// then calls `send_all()` to fan out without holding the lock.
pub struct OutboundFrames {
    /// (session_id, frame) pairs to deliver.
    targets: Vec<(String, PresenceFrame)>,
}

impl OutboundFrames {
    fn new() -> Self {
        Self {
            targets: Vec::new(),
        }
    }

    fn add_broadcast(
        &mut self,
        channel: &ChannelState,
        exclude_session: &str,
        frame: PresenceFrame,
    ) {
        for session_id in channel.session_ids() {
            if session_id != exclude_session {
                self.targets.push((session_id.to_owned(), frame.clone()));
            }
        }
    }

    fn add_broadcast_all(&mut self, channel: &ChannelState, frame: PresenceFrame) {
        for session_id in channel.session_ids() {
            self.targets.push((session_id.to_owned(), frame.clone()));
        }
    }

    /// Send all queued frames via registered senders.
    /// Call this AFTER dropping the PresenceManager write lock.
    pub fn send_all(self, senders: &HashMap<String, SessionSender>) {
        for (session_id, frame) in &self.targets {
            if let Some(sender) = senders.get(session_id)
                && !sender.try_send(frame)
            {
                debug!(
                    session = session_id.as_str(),
                    "presence: send buffer full, dropping"
                );
            }
        }
    }

    /// Whether there are any frames to send.
    pub fn is_empty(&self) -> bool {
        self.targets.is_empty()
    }
}

/// Internal channel identity. The client-visible name stays on `ChannelState`
/// and its outbound payloads, while membership is always tenant/database scoped.
#[derive(Debug, Clone, PartialEq, Eq, Hash)]
struct ChannelKey {
    tenant_id: TenantId,
    database_id: DatabaseId,
    name: String,
}

impl ChannelKey {
    fn new(tenant_id: TenantId, database_id: DatabaseId, name: &str) -> Self {
        Self {
            tenant_id,
            database_id,
            name: name.to_owned(),
        }
    }
}

/// Central presence manager for all scoped channels on this node.
pub struct PresenceManager {
    channels: HashMap<ChannelKey, ChannelState>,
    session_channels: HashMap<String, HashSet<ChannelKey>>,
    /// Senders are public so `OutboundFrames::send_all` can access them
    /// after the caller drops the write lock.
    senders: HashMap<String, SessionSender>,
    config: PresenceConfig,
}

impl PresenceManager {
    pub fn new(config: PresenceConfig) -> Self {
        Self {
            channels: HashMap::new(),
            session_channels: HashMap::new(),
            senders: HashMap::new(),
            config,
        }
    }

    /// Get the configured sweep interval (for the timer task).
    pub fn sweep_interval_ms(&self) -> u64 {
        self.config.sweep_interval_ms
    }

    /// Access senders map (for `OutboundFrames::send_all` after lock release).
    pub fn senders(&self) -> &HashMap<String, SessionSender> {
        &self.senders
    }

    /// Register a session's outbound sender.
    pub fn register_session(&mut self, session_id: String, sender: SessionSender) {
        self.senders.insert(session_id, sender);
    }

    /// Unregister a session and remove it from all channels.
    /// Returns outbound leave frames to send after releasing the lock.
    pub fn unregister_session(&mut self, session_id: &str) -> OutboundFrames {
        self.senders.remove(session_id);
        let mut outbound = OutboundFrames::new();

        let channel_keys = match self.session_channels.remove(session_id) {
            Some(keys) => keys,
            None => return outbound,
        };

        let mut empty_channels = Vec::new();
        for channel_key in &channel_keys {
            if let Some(channel) = self.channels.get_mut(channel_key) {
                channel.remove_listener(session_id);
                if let Some(leave) = channel.remove_peer(session_id)
                    && let Some(frame) =
                        serialize_frame(SyncMessageType::PresenceLeave, &leave, &leave.channel)
                {
                    outbound.add_broadcast_all(channel, frame);
                }
                if channel.is_empty() {
                    empty_channels.push(channel_key.clone());
                }
            }
        }
        for key in &empty_channels {
            self.channels.remove(key);
        }

        outbound
    }

    /// Handle a `PresenceUpdate` from a client.
    /// Returns outbound broadcast frames to send after releasing the lock.
    pub fn handle_update(
        &mut self,
        session_id: &str,
        user_id: &str,
        tenant_id: TenantId,
        database_id: DatabaseId,
        msg: &PresenceUpdateMsg,
    ) -> OutboundFrames {
        let mut outbound = OutboundFrames::new();
        let channel_key = ChannelKey::new(tenant_id, database_id, &msg.channel);

        let session_channel_count = self.session_channels.get(session_id).map_or(0, |s| s.len());
        let is_new_channel = !self
            .session_channels
            .get(session_id)
            .is_some_and(|s| s.contains(&channel_key));

        if is_new_channel && session_channel_count >= self.config.max_channels_per_session {
            warn!(
                session = session_id,
                channel = %msg.channel,
                limit = self.config.max_channels_per_session,
                "presence: max channels per session exceeded, ignoring"
            );
            return outbound;
        }

        if is_new_channel
            && let Some(ch) = self.channels.get(&channel_key)
            && ch.peer_count() >= self.config.max_subscribers_per_channel
        {
            warn!(
                session = session_id,
                channel = %msg.channel,
                limit = self.config.max_subscribers_per_channel,
                "presence: max subscribers per channel exceeded, ignoring"
            );
            return outbound;
        }

        let peer = PeerState {
            user_id: user_id.to_owned(),
            session_id: session_id.to_owned(),
            state: msg.state.clone(),
            last_seen: Instant::now(),
        };

        let channel = self
            .channels
            .entry(channel_key.clone())
            .or_insert_with(|| ChannelState::new(msg.channel.clone()));
        let broadcast = channel.upsert_peer(session_id, peer);

        self.session_channels
            .entry(session_id.to_owned())
            .or_default()
            .insert(channel_key);

        if let Some(frame) =
            serialize_frame(SyncMessageType::PresenceBroadcast, &broadcast, &msg.channel)
        {
            outbound.add_broadcast(channel, session_id, frame);
        }

        debug!(
            session = session_id,
            channel = %msg.channel,
            peers = broadcast.peers.len(),
            "presence: update broadcast"
        );

        outbound
    }

    /// Subscribe a session to a presence channel without sending state.
    ///
    /// Called from ShapeSubscribe to auto-join the presence channel for the
    /// shape's collection+doc. The session will receive broadcasts from other
    /// peers but won't appear as present until it sends a PresenceUpdate.
    pub fn subscribe_to_channel(
        &mut self,
        session_id: &str,
        tenant_id: TenantId,
        database_id: DatabaseId,
        channel: &str,
    ) {
        let channel_key = ChannelKey::new(tenant_id, database_id, channel);
        let session_channels = self
            .session_channels
            .entry(session_id.to_owned())
            .or_default();
        if !session_channels.contains(&channel_key)
            && session_channels.len() >= self.config.max_channels_per_session
        {
            return;
        }

        // The session listens: it receives the channel's frames, and is not
        // present until it sends an update.
        self.channels
            .entry(channel_key.clone())
            .or_insert_with(|| ChannelState::new(channel.to_owned()))
            .add_listener(session_id);

        session_channels.insert(channel_key);
    }

    /// Remove a session from one presence channel. Returns the leave frame
    /// for the channel's other peers, to send after releasing the lock.
    ///
    /// Used when the session loses the read grant a shape presence channel
    /// was joined under.
    pub fn leave_channel(
        &mut self,
        session_id: &str,
        tenant_id: TenantId,
        database_id: DatabaseId,
        channel: &str,
    ) -> OutboundFrames {
        let mut outbound = OutboundFrames::new();
        let channel_key = ChannelKey::new(tenant_id, database_id, channel);
        if let Some(joined) = self.session_channels.get_mut(session_id) {
            joined.remove(&channel_key);
            if joined.is_empty() {
                self.session_channels.remove(session_id);
            }
        }
        let Some(state) = self.channels.get_mut(&channel_key) else {
            return outbound;
        };
        state.remove_listener(session_id);
        if let Some(leave) = state.remove_peer(session_id)
            && let Some(frame) = serialize_frame(SyncMessageType::PresenceLeave, &leave, channel)
        {
            outbound.add_broadcast_all(state, frame);
        }
        if state.is_empty() {
            self.channels.remove(&channel_key);
        }
        outbound
    }

    /// Sweep expired peers. Returns outbound leave frames.
    pub fn sweep_expired(&mut self) -> OutboundFrames {
        let ttl = self.config.ttl_ms;
        let mut outbound = OutboundFrames::new();
        let mut total_evicted = 0;
        let mut empty_channels = Vec::new();

        // Collect leaves and their targets during mutable iteration.
        // We have `channel` from the iterator — use it directly for targets.
        let mut pending_leaves: Vec<(Vec<String>, PresenceFrame)> = Vec::new();

        for (channel_key, channel) in &mut self.channels {
            let leaves = channel.sweep_expired(ttl);
            total_evicted += leaves.len();
            for leave in &leaves {
                if let Some(frame) =
                    serialize_frame(SyncMessageType::PresenceLeave, leave, &leave.channel)
                {
                    // Collect remaining session IDs from the channel.
                    let targets: Vec<String> =
                        channel.session_ids().map(|s| s.to_owned()).collect();
                    pending_leaves.push((targets, frame));
                }
            }
            if channel.is_empty() {
                empty_channels.push(channel_key.clone());
            }
        }

        // Build outbound from collected targets.
        for (targets, frame) in pending_leaves {
            for session_id in targets {
                outbound.targets.push((session_id, frame.clone()));
            }
        }

        for key in &empty_channels {
            self.channels.remove(key);
        }

        if total_evicted > 0 {
            let channels_ref = &self.channels;
            self.session_channels.retain(|sid, session_chs| {
                session_chs.retain(|channel_key| {
                    channels_ref
                        .get(channel_key)
                        .is_some_and(|ch| ch.has_session(sid))
                });
                !session_chs.is_empty()
            });
            info!(evicted = total_evicted, "presence: TTL sweep complete");
        }

        outbound
    }

    pub fn channel_count(&self) -> usize {
        self.channels.len()
    }

    pub fn total_peers(&self) -> usize {
        self.channels.values().map(|ch| ch.peer_count()).sum()
    }
}

/// Serialize a frame of `channel` once and wrap it in `Arc` for zero-copy
/// fan-out.
fn serialize_frame<T: serde::Serialize + zerompk::ToMessagePack>(
    msg_type: SyncMessageType,
    msg: &T,
    channel: &str,
) -> Option<PresenceFrame> {
    let frame = SyncFrame::try_encode(msg_type, msg)?;
    Some(PresenceFrame {
        channel: Arc::from(channel),
        bytes: Arc::new(frame.to_bytes()),
    })
}

#[cfg(test)]
#[path = "manager_tests.rs"]
mod tests;
