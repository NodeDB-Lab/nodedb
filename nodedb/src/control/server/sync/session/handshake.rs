// SPDX-License-Identifier: BUSL-1.1

//! Handshake + fork detection.

use std::collections::HashMap;
use std::sync::Arc;
use std::time::Instant;

use tracing::{info, warn};

use crate::control::security::sessions::{SessionBindRequest, bind_session};
use crate::control::state::SharedState;

use super::super::dlq::DeviceMetadata;
use super::super::security::{UpgradeAuthResult, validate_upgrade_token};
use super::super::wire::*;
use super::fencing::FencingDecision;
use super::state::SyncSession;

impl SyncSession {
    /// Process a handshake message: validate JWT, store client clock, detect forks.
    ///
    /// `shared` carries both the JWT verifier (the configured `[auth.jwt]`
    /// providers) and the durable `SyncProducerRegistry` consulted when the
    /// session is a Lite client. When it is `None` (unit-test path without
    /// SharedState) the handshake proceeds with no fencing (`producer_id = 0`)
    /// and any presented token is refused, since nothing can verify it.
    ///
    /// Returns a HandshakeAck frame to send back to the client. An accepted
    /// handshake also queues its purge catch-up in `purge_catch_up`, which
    /// the session sends ahead of the ack.
    pub async fn handle_handshake(
        &mut self,
        msg: &HandshakeMsg,
        current_server_clock: HashMap<String, u64>,
        shared: Option<&Arc<SharedState>>,
    ) -> Option<SyncFrame> {
        // A handshake is an authentication boundary, not an additive update to
        // a prior one. Clear the prior binding before examining this attempt so
        // every failure leaves the connection unable to use its old identity.
        self.clear_handshake_binding();
        self.last_activity = Instant::now();

        // A client of another sync protocol version frames messages in a
        // layout this server does not decode, so it is refused before any
        // other frame. Version 0 (missing field) is refused the same way.
        if let Err(mismatch) = msg.check_wire_version() {
            let e = crate::Error::from(mismatch);
            warn!(
                session = %self.session_id,
                client_wire_version = msg.wire_version,
                error = %e,
                "sync handshake rejected: incompatible wire version"
            );
            let ack = HandshakeAckMsg {
                success: false,
                session_id: self.session_id.clone(),
                server_clock: current_server_clock,
                error: Some(format!("incompatible wire version: {e}")),
                fork_detected: false,
                server_wire_version: SYNC_WIRE_VERSION,
                producer_id: 0,
                accepted_epoch: 0,
                delta_signing_key: [0; 32],
                server_watermark: 0,
            };
            return SyncFrame::try_encode(SyncMessageType::HandshakeAck, &ack);
        }

        // Trust mode: an empty token resolves to the configured durable
        // principal. Never fabricate an identity that cannot own catalog data.
        if msg.jwt_token.is_empty() {
            let Some(identity) = shared.and_then(|state| {
                crate::control::server::session_auth::configured_trust_identity(state)
            }) else {
                let ack = HandshakeAckMsg {
                    success: false,
                    session_id: self.session_id.clone(),
                    server_clock: current_server_clock,
                    error: Some("configured trust identity is unavailable".into()),
                    fork_detected: false,
                    server_wire_version: SYNC_WIRE_VERSION,
                    producer_id: 0,
                    accepted_epoch: 0,
                    delta_signing_key: [0; 32],
                    server_watermark: 0,
                };
                return SyncFrame::try_encode(SyncMessageType::HandshakeAck, &ack);
            };
            self.tenant_id = Some(identity.tenant_id);
            self.username = Some(identity.username.clone());
            let user_id = identity.user_id;
            self.identity = Some(identity);
            self.authenticated = true;
            self.client_clock = msg.vector_clock.clone();
            self.subscribed_shapes = msg.subscribed_shapes.clone();
            self.server_clock = current_server_clock.clone();
            self.client_watermark = msg.last_server_watermark;
            self.device_metadata = DeviceMetadata {
                client_version: msg.client_version.clone(),
                // Preserve the accept-time TCP peer address set once in
                // `handle_sync_session` before this handshake frame arrives —
                // overwriting it with an empty string here silently defeats
                // the IP half of `check_blacklist_and_status` for every delta
                // this session pushes after a successful handshake.
                remote_addr: std::mem::take(&mut self.device_metadata.remote_addr),
                peer_id: 0,
            };
            if let Err(error) = self.bind_identity(shared) {
                return self.session_refused_frame(&current_server_clock, &error);
            }

            let tenant_id = self.tenant_id.map(|t| t.as_u64()).unwrap_or(0);
            match self
                .durable_fencing_decision(msg, shared, tenant_id, user_id)
                .await
            {
                Some(FencingDecision::Reject) => {
                    return self.fork_reject_frame(
                        &current_server_clock,
                        "FORK_DETECTED: stale epoch — regenerate LiteId and reconnect",
                    );
                }
                Some(FencingDecision::RejectTransient) => {
                    return self.transient_reject_frame(
                        &current_server_clock,
                        "SYNC_UNAVAILABLE: transient server error — retry the handshake",
                    );
                }
                Some(FencingDecision::Accept {
                    producer_id,
                    accepted_epoch,
                }) => {
                    self.producer_id = producer_id;
                    self.accepted_epoch = accepted_epoch;
                }
                None => {}
            }

            let server_watermark = match self.prepare_purge_catch_up(shared).await {
                Ok(watermark) => watermark,
                Err(error) => {
                    warn!(session = %self.session_id, %error, "sync purge catch-up unavailable");
                    return self.transient_reject_frame(
                        &current_server_clock,
                        "SYNC_UNAVAILABLE: purge record read failed",
                    );
                }
            };

            info!(session = %self.session_id, "sync handshake OK (trust mode)");

            let ack = HandshakeAckMsg {
                success: true,
                session_id: self.session_id.clone(),
                server_clock: current_server_clock,
                error: None,
                fork_detected: false,
                server_wire_version: SYNC_WIRE_VERSION,
                producer_id: self.producer_id,
                accepted_epoch: self.accepted_epoch,
                delta_signing_key: [0; 32],
                server_watermark,
            };
            return SyncFrame::try_encode(SyncMessageType::HandshakeAck, &ack);
        }

        // A presented token goes through the same gate as every other bearer
        // route: the configured `[auth.jwt]` providers plus the stateful JWT
        // policy. Without `SharedState` there is no gate at all, so the token
        // is unverifiable and the handshake is refused rather than falling
        // through to the trust branch above.
        let (identity, verified_jwt) = match validate_upgrade_token(
            shared.map(Arc::as_ref),
            &msg.jwt_token,
            &self.device_metadata.remote_addr,
            &self.session_id,
        )
        .await
        {
            UpgradeAuthResult::Authenticated {
                identity,
                verified_jwt,
                ..
            } => (*identity, *verified_jwt),
            UpgradeAuthResult::Rejected { reason } => {
                warn!(
                    session = %self.session_id,
                    "sync handshake FAILED: bearer token not authenticated"
                );
                let ack = HandshakeAckMsg {
                    success: false,
                    session_id: self.session_id.clone(),
                    server_clock: HashMap::new(),
                    error: Some(reason.into()),
                    fork_detected: false,
                    server_wire_version: SYNC_WIRE_VERSION,
                    producer_id: 0,
                    accepted_epoch: 0,
                    delta_signing_key: [0; 32],
                    server_watermark: 0,
                };
                return SyncFrame::try_encode(SyncMessageType::HandshakeAck, &ack);
            }
        };

        self.tenant_id = Some(identity.tenant_id);
        self.username = Some(identity.username.clone());
        self.identity = Some(identity.clone());
        self.verified_jwt = Some(verified_jwt);
        self.authenticated = true;
        self.client_clock = msg.vector_clock.clone();
        self.subscribed_shapes = msg.subscribed_shapes.clone();
        self.server_clock = current_server_clock.clone();
        self.client_watermark = msg.last_server_watermark;
        self.device_metadata = DeviceMetadata {
            client_version: msg.client_version.clone(),
            // See the trust-mode branch above: preserve the accept-time TCP
            // peer address rather than wiping it.
            remote_addr: std::mem::take(&mut self.device_metadata.remote_addr),
            peer_id: 0,
        };
        if let Err(error) = self.bind_identity(shared) {
            return self.session_refused_frame(&current_server_clock, &error);
        }

        let tenant_id = identity.tenant_id.as_u64();
        match self
            .durable_fencing_decision(msg, shared, tenant_id, identity.user_id)
            .await
        {
            Some(FencingDecision::Reject) => {
                return self.fork_reject_frame(
                    &current_server_clock,
                    "FORK_DETECTED: stale epoch — regenerate LiteId and reconnect",
                );
            }
            Some(FencingDecision::RejectTransient) => {
                return self.transient_reject_frame(
                    &current_server_clock,
                    "SYNC_UNAVAILABLE: transient server error — retry the handshake",
                );
            }
            Some(FencingDecision::Accept {
                producer_id,
                accepted_epoch,
            }) => {
                self.producer_id = producer_id;
                self.accepted_epoch = accepted_epoch;
            }
            None => {}
        }

        self.delta_signing_key = match shared {
            Some(state) if state.wal.payloads_authenticated() => {
                match state
                    .credentials
                    .catalog()
                    .get_or_create_crdt_signing_key(identity.tenant_id.as_u64(), identity.user_id)
                {
                    Ok(key) => Some(key),
                    Err(error) => {
                        warn!(session = %self.session_id, %error, "sync signing key unavailable");
                        return self.transient_reject_frame(
                            &current_server_clock,
                            "SYNC_UNAVAILABLE: signing key persistence failed",
                        );
                    }
                }
            }
            Some(_) | None => None,
        };

        let server_watermark = match self.prepare_purge_catch_up(shared).await {
            Ok(watermark) => watermark,
            Err(error) => {
                warn!(session = %self.session_id, %error, "sync purge catch-up unavailable");
                return self.transient_reject_frame(
                    &current_server_clock,
                    "SYNC_UNAVAILABLE: purge record read failed",
                );
            }
        };

        info!(
            session = %self.session_id,
            user = %identity.username,
            tenant = identity.tenant_id.as_u64(),
            shapes = self.subscribed_shapes.len(),
            "sync handshake OK"
        );

        let ack = HandshakeAckMsg {
            success: true,
            session_id: self.session_id.clone(),
            server_clock: current_server_clock,
            error: None,
            fork_detected: false,
            server_wire_version: SYNC_WIRE_VERSION,
            producer_id: self.producer_id,
            accepted_epoch: self.accepted_epoch,
            delta_signing_key: self.delta_signing_key.unwrap_or([0; 32]),
            server_watermark,
        };
        SyncFrame::try_encode(SyncMessageType::HandshakeAck, &ack)
    }

    /// Register the handshake's identity in the session registry, so a session cap
    /// refuses the handshake itself. A sync session has its own idle timeout, so it
    /// stays marked busy for the idle sweep.
    fn bind_identity(&mut self, shared: Option<&Arc<SharedState>>) -> crate::Result<()> {
        let (Some(state), Some(identity)) = (shared, self.identity.as_ref()) else {
            return Ok(());
        };
        // A lockdown refuses the handshake before it moves fencing or signing
        // key state, as it refuses every later frame.
        crate::control::server::session_auth::check_lockdown(
            state,
            identity,
            &self.device_metadata.remote_addr,
        )?;
        let binding = bind_session(
            state,
            SessionBindRequest {
                session_id: Some(self.session_id.clone()),
                verified_jwt: self.verified_jwt.as_ref(),
                ..SessionBindRequest::new(identity, "sync", &self.device_metadata.remote_addr)
            },
        )?;
        binding.set_statement("sync");
        self.binding = Some(binding);
        Ok(())
    }

    /// A retryable rejection for a bind the session registry refused.
    fn session_refused_frame(
        &mut self,
        server_clock: &HashMap<String, u64>,
        error: &crate::Error,
    ) -> Option<SyncFrame> {
        self.transient_reject_frame(
            server_clock,
            &format!("SYNC_UNAVAILABLE: session refused: {error}"),
        )
    }

    /// Clear all state derived from a successful handshake or from the
    /// candidate currently being authenticated. Connection lifetime, activity,
    /// rate-limiting, and telemetry counters deliberately survive.
    pub(super) fn clear_handshake_binding(&mut self) {
        self.tenant_id = None;
        self.username = None;
        self.identity = None;
        self.verified_jwt = None;
        self.authenticated = false;
        self.binding = None;
        self.client_clock.clear();
        self.server_clock.clear();
        self.subscribed_shapes.clear();
        self.client_watermark = 0;
        self.purge_catch_up.clear();
        self.producer_id = 0;
        self.accepted_epoch = 0;
        self.delta_signing_key = None;
        self.refresh_hinted_expiry_ms = None;
        // The peer address is a property of the accepted TCP connection, not
        // of the authentication binding: it is stamped once before any frame
        // is read and is the same address whether this handshake succeeds or
        // fails. Clearing it here will leave the IP half of
        // `check_blacklist_and_status` inert for the rest of the connection,
        // so it survives alongside the other connection-lifetime state above.
        // Everything genuinely derived from the handshake is reset.
        self.device_metadata = DeviceMetadata {
            remote_addr: std::mem::take(&mut self.device_metadata.remote_addr),
            ..DeviceMetadata::default()
        };
        self.announced_collections.clear();
        self.presence_shapes.clear();
    }

    /// Build a bounded, generic rejection for a Handshake frame whose body
    /// cannot be decoded. The fixed message intentionally exposes no
    /// decoder or payload details to the peer.
    pub(super) fn malformed_handshake_reject_frame(&self) -> Option<SyncFrame> {
        self.build_reject_frame(&HashMap::new(), "malformed handshake", false)
    }

    /// Build a failed HandshakeAck rejection frame: `success=false`, the
    /// supplied `message` in the `error` field, and the given `fork_detected`
    /// flag. Shared by [`Self::fork_reject_frame`] and
    /// [`Self::transient_reject_frame`] so the envelope stays identical.
    fn build_reject_frame(
        &self,
        server_clock: &HashMap<String, u64>,
        message: &str,
        fork_detected: bool,
    ) -> Option<SyncFrame> {
        let ack = HandshakeAckMsg {
            success: false,
            session_id: self.session_id.clone(),
            server_clock: server_clock.clone(),
            error: Some(message.into()),
            fork_detected,
            server_wire_version: SYNC_WIRE_VERSION,
            producer_id: 0,
            accepted_epoch: 0,
            delta_signing_key: [0; 32],
            server_watermark: 0,
        };
        SyncFrame::try_encode(SyncMessageType::HandshakeAck, &ack)
    }

    /// Build a fork-detected rejection frame (`fork_detected=true`): the client
    /// treats the session as a permanent fork and wipes its local state.
    fn fork_reject_frame(
        &mut self,
        server_clock: &HashMap<String, u64>,
        message: &str,
    ) -> Option<SyncFrame> {
        warn!(
            session = %self.session_id,
            "FORK DETECTED: {message}"
        );
        self.clear_handshake_binding();
        self.build_reject_frame(server_clock, message, true)
    }

    /// Build a failed-but-retryable handshake ack for a transient server-side
    /// error (registry I/O, Raft propose failure / leader mid-election).
    ///
    /// Distinct from [`Self::fork_reject_frame`]: `fork_detected = false`, so
    /// the client retries the handshake rather than treating the session as a
    /// permanent fork and wiping its local state.
    fn transient_reject_frame(
        &mut self,
        server_clock: &HashMap<String, u64>,
        message: &str,
    ) -> Option<SyncFrame> {
        warn!(
            session = %self.session_id,
            "sync handshake transient error (retryable): {message}"
        );
        self.clear_handshake_binding();
        self.build_reject_frame(server_clock, message, false)
    }
}

#[cfg(test)]
#[path = "handshake_tests.rs"]
mod tests;
