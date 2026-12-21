// SPDX-License-Identifier: BUSL-1.1

//! Frame dispatch: `process_frame` routes incoming frames to the
//! per-kind handler methods.

use std::sync::{Arc, Mutex};

use tracing::{debug, error, info, warn};

use crate::control::security::audit::AuditLog;
use crate::control::security::rls::RlsPolicyStore;
use crate::control::state::SharedState;

use super::super::dlq::SyncDlq;
use super::super::inbound_body::decode_inbound;
use super::super::wire::*;
use super::state::SyncSession;

impl SyncSession {
    /// Process an incoming frame and return a response frame (if any).
    ///
    /// Security-context parameters provide rate limiting, audit, and DLQ
    /// persistence. Exact CRDT RLS is not evaluated here because raw deltas
    /// cannot describe the merged row; admission evaluates the authoritative
    /// Data-Plane preview before WAL. `rls_store` remains only for protocol
    /// compatibility while callers migrate to the admission boundary.
    ///
    /// `shared` is forwarded to `handle_handshake` so the durable
    /// `SyncProducerRegistry` can be consulted during the Lite client
    /// fencing decision, and so the handshake and token-refresh paths can
    /// authenticate a presented JWT against the configured `[auth.jwt]`
    /// providers. Without it neither can verify a credential, and both
    /// refuse.
    ///
    /// # Timeseries push
    ///
    /// In production, the listener intercepts `TimeseriesPush` before
    /// calling `process_frame` and routes it through
    /// [`SharedStateTimeseriesDispatcher`] for Data Plane ingest. If a frame of
    /// this type ever reaches `process_frame`, it means the listener
    /// interception is broken and `SharedState` is not available here;
    /// we emit a loud rejection ACK and an `error!` log so the failure
    /// is audible rather than silently dropping data after ACKing.
    ///
    /// [`SharedStateTimeseriesDispatcher`]: super::super::timeseries_handler::SharedStateTimeseriesDispatcher
    pub async fn process_frame(
        &mut self,
        frame: &SyncFrame,
        rls_store: Option<&RlsPolicyStore>,
        audit_log: Option<&Mutex<AuditLog>>,
        dlq: Option<&Mutex<SyncDlq>>,
        shared: Option<&Arc<SharedState>>,
    ) -> crate::Result<Option<SyncFrame>> {
        match frame.msg_type {
            SyncMessageType::Handshake => {
                let response = match decode_inbound::<HandshakeMsg>(&self.session_id, frame) {
                    Some(msg) => {
                        self.handle_handshake(&msg, self.server_clock.clone(), shared)
                            .await
                    }
                    None => {
                        // A malformed handshake is an authentication-boundary
                        // failure. It must revoke any prior identity before the
                        // terminal failure ack is returned to the listener.
                        self.clear_handshake_binding();
                        self.malformed_handshake_reject_frame()
                    }
                };
                Ok(response)
            }
            SyncMessageType::DeltaPush => {
                // An undecodable push names no mutation id, so no DeltaReject
                // can answer it. The session loop closes the session first.
                let Some(mut msg) = decode_inbound::<DeltaPushMsg>(&self.session_id, frame) else {
                    return Ok(None);
                };
                if let Some(refusal) = self.refuse_delta_collection(&mut msg) {
                    return Ok(Some(refusal));
                }
                let response = if let Some(shared) = shared {
                    // Authorize before session bookkeeping or a provisional ACK.
                    // The Data-Plane finalizer repeats this check to cover a
                    // permission revocation between admission and dispatch.
                    if super::super::async_dispatch::authorize_delta_write(
                        shared,
                        self.identity.as_ref(),
                        &msg.collection,
                    )
                    .is_err()
                    {
                        return Ok(
                            super::super::async_dispatch::permission_denied_delta_reject(&msg),
                        );
                    }

                    // The handler takes each lock only for its own step, so no fsync wait
                    // runs under the audit lock or the DLQ lock.
                    self.handle_delta_push(
                        &msg,
                        rls_store,
                        Some(&*shared.audit),
                        Some(&shared.sync_dlq),
                    )
                } else {
                    self.handle_delta_push(&msg, rls_store, audit_log, dlq)
                };
                Ok(response)
            }
            SyncMessageType::VectorClockSync => {
                let Some(msg) = decode_inbound::<VectorClockSyncMsg>(&self.session_id, frame)
                else {
                    return Ok(None);
                };
                self.handle_vector_clock_sync(&msg)
            }
            // Shape subscriptions are authorized and dispatched exclusively by
            // the asynchronous SharedState path in the session loop. This
            // synchronous fallback intentionally has no authority.
            SyncMessageType::ShapeSubscribe => Ok(None),
            SyncMessageType::ShapeUnsubscribe => {
                let Some(msg) = decode_inbound::<super::super::shape::handler::ShapeUnsubscribeMsg>(
                    &self.session_id,
                    frame,
                ) else {
                    return Ok(None);
                };
                if let Some(s) = shared {
                    super::super::shape::handler::handle_unsubscribe(
                        &self.session_id,
                        &msg,
                        &s.shape_registry,
                    );
                    // The shape stops admitting row pushes with the
                    // unsubscribe, not at the next reconnect.
                    s.crdt_sync_delivery
                        .unsubscribe_shape(&self.session_id, &msg.shape_id);
                } else {
                    let registry = super::super::shape::registry::ShapeRegistry::new();
                    super::super::shape::handler::handle_unsubscribe(
                        &self.session_id,
                        &msg,
                        &registry,
                    );
                }
                Ok(None)
            }
            SyncMessageType::TimeseriesPush => {
                // Production path: listener.rs intercepts TimeseriesPush
                // before this dispatch and runs it through
                // SharedStateDispatcher. Reaching this arm means the
                // listener interception is broken — emit a rejection
                // ACK and a loud error log instead of silently dropping
                // data.
                let Some(msg) = decode_inbound::<TimeseriesPushMsg>(&self.session_id, frame) else {
                    return Ok(None);
                };
                error!(
                    session = %self.session_id,
                    collection = %msg.collection,
                    samples = msg.sample_count,
                    "timeseries push reached generic process_frame — listener \
                     interception is broken; data NOT ingested, returning \
                     rejection ACK"
                );
                let ack = TimeseriesAckMsg {
                    collection: msg.collection.clone(),
                    batch_id: msg.batch_id,
                    accepted: 0,
                    rejected: msg.sample_count,
                    lsn: 0,
                    // Nothing applied, so the producer frontier does not move.
                    applied_seq: msg.seq.saturating_sub(1),
                    // Retryable, not terminal: the data is fine and the wiring
                    // is not. Telling the sender to compensate will destroy a
                    // good batch over a server-side misconfiguration, whereas a
                    // re-send succeeds the moment interception is repaired.
                    status: AckStatus::Gap { expected: msg.seq },
                };
                Ok(SyncFrame::try_encode(SyncMessageType::TimeseriesAck, &ack))
            }
            SyncMessageType::TimeseriesAck => Ok(None),
            // ColumnarInsert is intercepted in session_handler before reaching here.
            // ColumnarInsertAck is server→client; receiving it here means a mis-wired
            // client — ignore silently.
            SyncMessageType::ColumnarInsert | SyncMessageType::ColumnarInsertAck => Ok(None),
            // ColumnarDelete is intercepted in session_handler before reaching
            // here. ColumnarDeleteAck is server→client; receiving it here means
            // a mis-wired client — ignore silently.
            SyncMessageType::ColumnarDelete | SyncMessageType::ColumnarDeleteAck => Ok(None),
            // VectorInsert / VectorDelete are intercepted in session_handler before
            // reaching here. VectorInsertAck / VectorDeleteAck are server→client;
            // receiving them here means a mis-wired client — ignore silently.
            SyncMessageType::VectorInsert
            | SyncMessageType::VectorDelete
            | SyncMessageType::VectorInsertAck
            | SyncMessageType::VectorDeleteAck => Ok(None),
            // FtsIndex / FtsDelete are intercepted in session_handler before
            // reaching here. FtsIndexAck / FtsDeleteAck are server→client;
            // receiving them here means a mis-wired client — ignore silently.
            SyncMessageType::FtsIndex
            | SyncMessageType::FtsDelete
            | SyncMessageType::FtsIndexAck
            | SyncMessageType::FtsDeleteAck => Ok(None),
            // SpatialInsert / SpatialDelete are intercepted in session_handler
            // before reaching here. The Ack variants are server→client; receiving
            // them here means a mis-wired client — ignore silently.
            SyncMessageType::SpatialInsert
            | SyncMessageType::SpatialDelete
            | SyncMessageType::SpatialInsertAck
            | SyncMessageType::SpatialDeleteAck => Ok(None),
            // KvPush is intercepted in session_handler before reaching here.
            // KvPushAck is server→client; receiving it here means a mis-wired
            // client — ignore silently.
            SyncMessageType::KvPush | SyncMessageType::KvPushAck => Ok(None),
            SyncMessageType::RowPushReject => {
                let Some(msg) = decode_inbound::<RowPushRejectMsg>(&self.session_id, frame) else {
                    return Ok(None);
                };
                self.handle_row_push_reject(&msg, shared);
                Ok(None)
            }
            SyncMessageType::ResyncRequest => {
                // In the production path (shared = Some), session_handler.rs
                // intercepts ResyncRequest before process_frame and dispatches
                // handle_resync_request_async. This arm is reached only when
                // shared is None (permissive/test path) — log and drop.
                if let Some(msg) = decode_inbound::<ResyncRequestMsg>(&self.session_id, frame) {
                    warn!(
                        session = %self.session_id,
                        reason = ?msg.reason,
                        from_mutation_id = msg.from_mutation_id,
                        collection = %msg.collection,
                        shape_id = %msg.shape_id,
                        "client requested re-sync (no SharedState; dropping)"
                    );
                }
                Ok(None)
            }
            SyncMessageType::TokenRefresh => {
                let response = match decode_inbound::<TokenRefreshMsg>(&self.session_id, frame) {
                    Some(msg) => self.handle_token_refresh(&msg, shared).await,
                    None => super::token::refusal_ack("TokenRefresh body did not decode"),
                };
                Ok(response)
            }
            SyncMessageType::Throttle => {
                if let Some(msg) = decode_inbound::<ThrottleMsg>(&self.session_id, frame) {
                    info!(
                        session = %self.session_id,
                        throttle = msg.throttle,
                        queue_depth = msg.queue_depth,
                        suggested_rate = msg.suggested_rate,
                        "client throttle signal received"
                    );
                }
                Ok(None)
            }
            SyncMessageType::PingPong => {
                let Some(msg) = decode_inbound::<PingPongMsg>(&self.session_id, frame) else {
                    return Ok(None);
                };
                if msg.is_pong {
                    Ok(None)
                } else {
                    Ok(self.handle_ping(&msg))
                }
            }
            SyncMessageType::PresenceUpdate
            | SyncMessageType::PresenceBroadcast
            | SyncMessageType::PresenceLeave => {
                debug!(
                    session = %self.session_id,
                    msg_type = frame.msg_type as u8,
                    "presence frame ignored (handled at listener level)"
                );
                Ok(None)
            }
            SyncMessageType::CollectionSchema => {
                // A peer announces a collection descriptor. The handler
                // materializes it create-only and answers with the held
                // collection's incarnation, or with a typed refusal.
                let response =
                    match decode_inbound::<CollectionSchemaSyncMsg>(&self.session_id, frame) {
                        Some(msg) => self.handle_collection_schema(&msg, shared).await,
                        None => super::collection_schema::undecodable_announce_reject(),
                    };
                Ok(response)
            }
            _ => {
                warn!(
                    session = %self.session_id,
                    msg_type = frame.msg_type as u8,
                    "unhandled sync message type"
                );
                Ok(None)
            }
        }
    }
}

#[cfg(test)]
#[path = "dispatch_tests.rs"]
mod tests;
