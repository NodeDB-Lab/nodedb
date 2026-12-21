// SPDX-License-Identifier: BUSL-1.1

//! Array-sync frame handling for a Lite WebSocket session.
//!
//! Builds the per-session inbound array engine and routes inbound array
//! frames (deltas, snapshots, schema, acks, catchup) to it. The inbound
//! engine applies them and may return a reject frame to send back to the
//! client.

use std::sync::Arc;

use tracing::warn;

use nodedb_types::sync::wire::array::{
    ArrayAckMsg, ArrayAdvisoryKind, ArrayAdvisoryRefusedMsg, ArrayCatchupRequestMsg,
    ArrayDeltaBatchMsg, ArrayDeltaMsg, ArrayRejectMsg, ArrayRejectReason, ArraySchemaSyncMsg,
    ArraySnapshotChunkMsg, ArraySnapshotMsg,
};

use super::super::inbound_body::decode_inbound;
use super::super::session::SyncSession;
use super::super::wire::{SyncFrame, SyncMessageType};
use crate::control::array_sync::InboundOutcome;
use crate::control::state::SharedState;

/// Build the per-session inbound array engine bound to `tenant_id`, or `None`
/// when `SharedState` is absent (the no-op listener path used in tests).
///
/// `tenant_id` MUST be the session's handshake-authenticated tenant: the
/// inbound engine stamps it onto every replicated array write (Raft-log
/// routing) and the fan-out uses it to match subscriber shapes. The caller
/// therefore builds this lazily, only after authentication — building it under
/// a placeholder tenant would misroute every inbound array delta.
pub(super) fn build_array_inbound(
    shared: &Option<Arc<SharedState>>,
    identity: crate::control::security::identity::AuthenticatedIdentity,
) -> Option<Arc<crate::control::array_sync::OriginArrayInbound>> {
    let tenant_id = identity.tenant_id;
    let database_id = identity
        .default_database
        .unwrap_or(crate::types::DatabaseId::DEFAULT);
    shared.as_ref().map(|s| {
        let engine = Arc::new(crate::control::array_sync::OriginApplyEngine::new(
            Arc::clone(&s.array_sync_schemas),
            Arc::clone(&s.array_sync_op_log),
        ));
        let fanout = Arc::new(crate::control::array_sync::ArrayFanout::new(
            Arc::clone(&s.shape_registry),
            Arc::clone(&s.array_delivery),
            Arc::clone(&s.array_subscriber_cursors),
            Arc::clone(&s.array_snapshot_hlcs),
            Arc::clone(&s.array_merger_registry),
            0,
            crate::control::server::sync::shape::ShapeScope {
                tenant_id: tenant_id.as_u64(),
                database_id,
            },
        ));
        let inbound = crate::control::array_sync::OriginArrayInbound::new(
            engine,
            Arc::clone(&s.array_sync_schemas),
            Arc::clone(s),
            identity,
        )
        .with_observer(fanout);
        Arc::new(inbound)
    })
}

/// True for the array message types this session routes to the inbound engine.
pub(super) fn is_array_frame(msg_type: SyncMessageType) -> bool {
    matches!(
        msg_type,
        SyncMessageType::ArrayDelta
            | SyncMessageType::ArrayDeltaBatch
            | SyncMessageType::ArraySnapshot
            | SyncMessageType::ArraySnapshotChunk
            | SyncMessageType::ArraySchema
            | SyncMessageType::ArrayAck
            | SyncMessageType::ArrayReject
            | SyncMessageType::ArrayCatchupRequest
            | SyncMessageType::ArrayOpResults
            | SyncMessageType::ArrayAdvisoryRefused
            | SyncMessageType::ArrayCatchupComplete
    )
}

/// Return a bounded rejection when an array frame lacks the current
/// authenticated handshake binding.
///
/// The caller invokes this before constructing or reusing an inbound engine,
/// so an unauthenticated frame cannot affect catalog, data, or fan-out state.
pub(super) fn unauthenticated_array_reject(
    frame: &SyncFrame,
    authenticated: bool,
    identity_present: bool,
) -> Option<SyncFrame> {
    if !is_array_frame(frame.msg_type) || (authenticated && identity_present) {
        return None;
    }

    // An advisory frame names no local op, so its refusal leaves the push
    // window alone.
    let advisory = match frame.msg_type {
        SyncMessageType::ArrayAck => Some(ArrayAdvisoryKind::Ack),
        SyncMessageType::ArrayCatchupRequest => Some(ArrayAdvisoryKind::CatchupRequest),
        _ => None,
    };
    if let Some(request) = advisory {
        return advisory_refusal_frame(&ArrayAdvisoryRefusedMsg {
            array: String::new(),
            request,
            reason: ArrayRejectReason::Unauthenticated,
            detail: "unauthenticated array frame".into(),
            request_id: None,
        });
    }

    let reject = ArrayRejectMsg {
        // Do not reflect untrusted frame contents into the response: this
        // keeps the rejection bounded even for a deliberately oversized body.
        array: String::new(),
        op_hlc_bytes: [0; 18],
        reason: ArrayRejectReason::Unauthenticated,
        detail: "unauthenticated array frame".into(),
    };
    SyncFrame::try_encode(SyncMessageType::ArrayReject, &reject)
}

/// The reject for an array frame whose body does not decode. It names no
/// array and no op, so the client holds every op it has in flight.
fn undecodable_frame_reject(msg_type: SyncMessageType) -> Option<SyncFrame> {
    let reject = ArrayRejectMsg {
        array: String::new(),
        op_hlc_bytes: [0; 18],
        reason: ArrayRejectReason::ShapeInvalid,
        detail: format!("array frame 0x{:02x} body did not decode", msg_type as u8),
    };
    SyncFrame::try_encode(SyncMessageType::ArrayReject, &reject)
}

fn reject_frame(reject: &ArrayRejectMsg) -> Option<SyncFrame> {
    SyncFrame::try_encode(SyncMessageType::ArrayReject, reject)
}

fn advisory_refusal_frame(refusal: &ArrayAdvisoryRefusedMsg) -> Option<SyncFrame> {
    SyncFrame::try_encode(SyncMessageType::ArrayAdvisoryRefused, refusal)
}

/// The refusal for an advisory frame whose body does not decode.
fn undecodable_advisory_refusal(request: ArrayAdvisoryKind) -> Option<SyncFrame> {
    advisory_refusal_frame(&ArrayAdvisoryRefusedMsg {
        array: String::new(),
        request,
        reason: ArrayRejectReason::ShapeInvalid,
        detail: "advisory array frame body did not decode".into(),
        request_id: None,
    })
}

/// The response for a completed inbound snapshot: its per-op results.
fn snapshot_outcome_frame(outcome: InboundOutcome) -> Option<SyncFrame> {
    match outcome {
        InboundOutcome::SnapshotApplied(results) => {
            SyncFrame::try_encode(SyncMessageType::ArrayOpResults, &results)
        }
        InboundOutcome::Applied
        | InboundOutcome::Idempotent
        | InboundOutcome::SnapshotPartial { .. }
        | InboundOutcome::SchemaImported
        | InboundOutcome::AckRecorded
        | InboundOutcome::CatchupRequested => None,
    }
}

/// The reason `session` may not send a frame naming `array`, or `None` when it
/// may. This is the entry check every other engine frame runs.
///
/// An array name stays as stored, in its own case and bare. An op's own bytes
/// also carry the name and replicate unchanged, so a name is not rewritten to
/// its bare form, and an own-database qualifier is refused.
fn array_entry_refusal(session: &SyncSession, array: &str) -> Option<String> {
    if let Some(reason) = session.entry_refusal(array) {
        return Some(reason);
    }
    (!nodedb_types::CollectionKey::is_bare_name(array))
        .then(|| format!("array name '{array}' must be bare"))
}

/// The reject of a data frame whose array name `array_entry_refusal` refuses.
/// It names no op, and its class is permanent: the same name always refuses.
fn refused_name_reject(array: &str, detail: String) -> Option<SyncFrame> {
    reject_frame(&ArrayRejectMsg {
        array: array.to_string(),
        op_hlc_bytes: [0; 18],
        reason: ArrayRejectReason::ShapeInvalid,
        detail,
    })
}

/// The refusal of an advisory frame whose array name is refused.
fn refused_name_advisory(
    request: ArrayAdvisoryKind,
    request_id: Option<u64>,
    array: &str,
    detail: String,
) -> Option<SyncFrame> {
    advisory_refusal_frame(&ArrayAdvisoryRefusedMsg {
        array: array.to_string(),
        request,
        reason: ArrayRejectReason::ShapeInvalid,
        detail,
        request_id,
    })
}

/// Route one inbound array frame to the inbound engine, returning the frame
/// to send back: a reject, or the per-op results of a multi-op frame.
pub(super) async fn dispatch_array_frame(
    frame: &SyncFrame,
    inbound: &crate::control::array_sync::OriginArrayInbound,
    session: &SyncSession,
) -> Option<SyncFrame> {
    let session_id = session.session_id.as_str();
    match frame.msg_type {
        SyncMessageType::ArrayDelta => match decode_inbound::<ArrayDeltaMsg>(session_id, frame) {
            Some(msg) => {
                if let Some(detail) = array_entry_refusal(session, &msg.array) {
                    return refused_name_reject(&msg.array, detail);
                }
                match inbound.handle_delta(&msg).await {
                    Ok(_) => None,
                    Err(reject) => reject_frame(&reject),
                }
            }
            None => undecodable_frame_reject(frame.msg_type),
        },
        SyncMessageType::ArrayDeltaBatch => {
            match decode_inbound::<ArrayDeltaBatchMsg>(session_id, frame) {
                Some(msg) => {
                    if let Some(detail) = array_entry_refusal(session, &msg.array) {
                        return refused_name_reject(&msg.array, detail);
                    }
                    let results = inbound.handle_delta_batch(&msg).await;
                    SyncFrame::try_encode(SyncMessageType::ArrayOpResults, &results)
                }
                None => undecodable_frame_reject(frame.msg_type),
            }
        }
        SyncMessageType::ArraySnapshot => {
            match decode_inbound::<ArraySnapshotMsg>(session_id, frame) {
                Some(msg) => {
                    if let Some(detail) = array_entry_refusal(session, &msg.array) {
                        return refused_name_reject(&msg.array, detail);
                    }
                    match inbound.handle_snapshot_header(&msg) {
                        Ok(_) => None,
                        Err(reject) => reject_frame(&reject),
                    }
                }
                None => undecodable_frame_reject(frame.msg_type),
            }
        }
        SyncMessageType::ArraySnapshotChunk => {
            match decode_inbound::<ArraySnapshotChunkMsg>(session_id, frame) {
                Some(msg) => {
                    if let Some(detail) = array_entry_refusal(session, &msg.array) {
                        return refused_name_reject(&msg.array, detail);
                    }
                    match inbound.handle_snapshot_chunk(&msg).await {
                        Ok(outcome) => snapshot_outcome_frame(outcome),
                        Err(reject) => reject_frame(&reject),
                    }
                }
                None => undecodable_frame_reject(frame.msg_type),
            }
        }
        SyncMessageType::ArraySchema => {
            match decode_inbound::<ArraySchemaSyncMsg>(session_id, frame) {
                Some(msg) => {
                    if let Some(detail) = array_entry_refusal(session, &msg.array) {
                        return refused_name_reject(&msg.array, detail);
                    }
                    match inbound.handle_schema(&msg).await {
                        Ok(_) => None,
                        Err(reject) => reject_frame(&reject),
                    }
                }
                None => undecodable_frame_reject(frame.msg_type),
            }
        }
        SyncMessageType::ArrayAck => match decode_inbound::<ArrayAckMsg>(session_id, frame) {
            Some(msg) => {
                if let Some(detail) = array_entry_refusal(session, &msg.array) {
                    return refused_name_advisory(ArrayAdvisoryKind::Ack, None, &msg.array, detail);
                }
                match inbound.handle_ack(&msg) {
                    Ok(_) => None,
                    Err(refusal) => advisory_refusal_frame(&refusal),
                }
            }
            None => undecodable_advisory_refusal(ArrayAdvisoryKind::Ack),
        },
        SyncMessageType::ArrayCatchupRequest => {
            match decode_inbound::<ArrayCatchupRequestMsg>(session_id, frame) {
                Some(msg) => {
                    if let Some(detail) = array_entry_refusal(session, &msg.array) {
                        return refused_name_advisory(
                            ArrayAdvisoryKind::CatchupRequest,
                            Some(msg.request_id),
                            &msg.array,
                            detail,
                        );
                    }
                    match inbound.handle_catchup_request(&msg, session_id) {
                        Ok(_) => None,
                        Err(refusal) => advisory_refusal_frame(&refusal),
                    }
                }
                None => undecodable_advisory_refusal(ArrayAdvisoryKind::CatchupRequest),
            }
        }
        SyncMessageType::ArrayAdvisoryRefused => {
            warn!(
                session = %session_id,
                "sync: received ArrayAdvisoryRefused (outbound-only); ignoring"
            );
            None
        }
        SyncMessageType::ArrayCatchupComplete => {
            warn!(
                session = %session_id,
                "sync: received ArrayCatchupComplete (outbound-only); ignoring"
            );
            None
        }
        SyncMessageType::ArrayReject => {
            if let Some(msg) = decode_inbound::<ArrayRejectMsg>(session_id, frame) {
                warn!(
                    session = %session_id,
                    array = %msg.array,
                    reason = ?msg.reason,
                    "sync: received ArrayReject (outbound-only); ignoring"
                );
            }
            None
        }
        SyncMessageType::ArrayOpResults => {
            warn!(
                session = %session_id,
                "sync: received ArrayOpResults (outbound-only); ignoring"
            );
            None
        }
        _ => None,
    }
}

#[cfg(test)]
#[path = "array_tests.rs"]
mod tests;
