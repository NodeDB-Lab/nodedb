// SPDX-License-Identifier: BUSL-1.1

//! The single place a CRDT delta's fate becomes a client frame.
//!
//! A delta can end three ways, and exactly one of them is terminal:
//!
//! 1. **Applied / admitted / retryably refused** — the Data Plane returns a
//!    [`SyncAckResult`] whose outcome is an [`AckStatus`]. Every such status is
//!    survivable for the sender, including [`AckStatus::Gap`], which means
//!    nothing applied and the identical delta at the same seq should be
//!    re-pushed. All of them ride a `DeltaAck`.
//! 2. **Terminally refused** — the validator produced a deterministic
//!    [`ViolationType`]. The sender must compensate, not retry: `DeltaReject`.
//! 3. **Never reached the apply** — quota, surrogate assignment, timeout, or a
//!    transport error. Whether that is terminal depends on the typed error, and
//!    it is read from the error, never guessed from its message.
//!
//! Routing all three through this one function is the point. The bug this
//! replaces came from deciding terminality by *which channel* an outcome
//! arrived on: a refusal carrying a reason was assumed terminal, so the
//! retryable ones were rewritten into permanent rejections. The sender rolled
//! its write back while the server held its stream position waiting for a
//! re-push that would never come — a write lost with every server counter
//! green. Terminality is now a property of the value, read in one place.

use tracing::warn;

use nodedb_types::sync::violation::ViolationType;
use nodedb_types::sync::wire::{AckStatus, SyncAckResult, SyncOutcome};

use super::super::super::refusal::ack_status_for_dispatch_error;
use super::super::super::wire::{
    CompensationHint, DeltaAckMsg, DeltaPushMsg, DeltaRejectMsg, SyncFrame, SyncMessageType,
};
use super::compensation::compensation_hint_for_dispatch_error;

/// Build the client frame for a completed dispatch.
///
/// `provisional_ack` is the frame the in-memory session already produced; its
/// `mutation_id` and `clock_skew_warning_ms` are preserved while the durable
/// outcome overwrites `applied_seq` and `status`.
pub(super) fn frame_for_dispatch(
    delta_msg: &DeltaPushMsg,
    provisional_ack: &SyncFrame,
    dispatch_result: crate::Result<Vec<u8>>,
) -> Option<SyncFrame> {
    frame_for_dispatch_with_lsn(delta_msg, provisional_ack, dispatch_result, None)
}

/// Build the client frame for a completed dispatch, stamping `wal_lsn` onto
/// `DeltaAckMsg.lsn` when available.
pub(super) fn frame_for_dispatch_with_lsn(
    delta_msg: &DeltaPushMsg,
    provisional_ack: &SyncFrame,
    dispatch_result: crate::Result<Vec<u8>>,
    wal_lsn: Option<u64>,
) -> Option<SyncFrame> {
    let payload = match dispatch_result {
        Ok(payload) => payload,
        Err(error) => return frame_for_dispatch_error(delta_msg, &error),
    };

    let gate_result = match zerompk::from_msgpack::<SyncAckResult>(&payload) {
        Ok(result) => result,
        Err(err) => {
            // The Data Plane's outcome is unreadable, so whether the delta
            // applied is unknown. Acking would assert success we cannot verify
            // and let the sender retire the write; rejecting would make it roll
            // back a write that may well have landed. Neither is honest — but a
            // re-push is idempotent (the gate dedups by seq), so refusing
            // retryably is the only answer that cannot lose data.
            warn!(
                collection = %delta_msg.collection,
                doc = %delta_msg.document_id,
                error = %err,
                "sync: failed to decode SyncAckResult from Data Plane; refusing retryably \
                 rather than acking an unverified apply"
            );
            return retryable_gap_ack(delta_msg, provisional_ack);
        }
    };

    match gate_result.outcome {
        SyncOutcome::Ack(status) => ack_frame(
            delta_msg,
            provisional_ack,
            status,
            gate_result.applied_seq,
            wal_lsn,
        ),
        SyncOutcome::Rejected(violation) => reject_frame(delta_msg, &violation),
    }
}

/// Rebuild the provisional ack with the durable status and applied sequence.
fn ack_frame(
    delta_msg: &DeltaPushMsg,
    provisional_ack: &SyncFrame,
    status: AckStatus,
    applied_seq: u64,
    wal_lsn: Option<u64>,
) -> Option<SyncFrame> {
    if let AckStatus::Gap { expected } = &status {
        warn!(
            collection = %delta_msg.collection,
            doc = %delta_msg.document_id,
            expected,
            "sync: delta refused retryably; nothing applied, client should re-push at this seq"
        );
    }
    let (mutation_id, clock_skew_warning_ms) = match provisional_ack.decode_body::<DeltaAckMsg>() {
        Some(existing) => (existing.mutation_id, existing.clock_skew_warning_ms),
        None => (delta_msg.mutation_id, None),
    };
    let ack = DeltaAckMsg {
        mutation_id,
        lsn: wal_lsn.unwrap_or(0),
        clock_skew_warning_ms,
        applied_seq,
        status,
    };
    SyncFrame::try_encode(SyncMessageType::DeltaAck, &ack)
}

/// Refuse retryably at the delta's own sequence, holding nothing against it.
///
/// Used when the outcome is unknown rather than refused: the sender re-pushes
/// the identical frame, which the gate deduplicates if it did in fact apply.
fn retryable_gap_ack(delta_msg: &DeltaPushMsg, provisional_ack: &SyncFrame) -> Option<SyncFrame> {
    ack_frame(
        delta_msg,
        provisional_ack,
        AckStatus::Gap {
            expected: delta_msg.seq,
        },
        // The mark is whatever the Data Plane last committed; reporting the
        // delta's own seq would claim an apply that may not have happened.
        delta_msg.seq.saturating_sub(1),
        None,
    )
}

/// Terminal refusal: carry the precise, structured hint the validator produced.
fn reject_frame(delta_msg: &DeltaPushMsg, violation: &ViolationType) -> Option<SyncFrame> {
    warn!(
        collection = %delta_msg.collection,
        doc = %delta_msg.document_id,
        violation = %violation,
        "sync: delta terminally rejected by the CRDT validator"
    );
    let reject = DeltaRejectMsg {
        mutation_id: delta_msg.mutation_id,
        reason: violation.to_string(),
        compensation: Some(violation.to_compensation_hint()),
    };
    SyncFrame::try_encode(SyncMessageType::DeltaReject, &reject)
}

/// The apply never reached (or never left) the Data Plane.
///
/// A retryable refusal keeps its retryable shape here too: the Data Plane
/// classified it as one, and re-wrapping it as a rejection would reintroduce
/// exactly the loss this module exists to prevent.
fn frame_for_dispatch_error(delta_msg: &DeltaPushMsg, error: &crate::Error) -> Option<SyncFrame> {
    // The validator's terminal verdict on the frame keeps its structured
    // violation and compensation hint.
    if let crate::Error::DataPlane(crate::bridge::envelope::ErrorCode::SyncRejected {
        violation,
        ..
    }) = error
    {
        return reject_frame(delta_msg, violation);
    }
    let hint = compensation_hint_for_dispatch_error(error);
    // A rate refusal carries its delay in the hint, which a gap ack cannot.
    // Every other failure that never judged the write is refused retryably,
    // through the classifier every engine ack uses.
    if !matches!(hint, CompensationHint::RateLimited { .. })
        && let AckStatus::Gap { expected } = ack_status_for_dispatch_error(error, delta_msg.seq)
    {
        warn!(
            collection = %delta_msg.collection,
            doc = %delta_msg.document_id,
            error = %error,
            "sync: delta refused retryably before apply; client should re-push at this seq"
        );
        let ack = DeltaAckMsg {
            mutation_id: delta_msg.mutation_id,
            lsn: 0,
            clock_skew_warning_ms: None,
            applied_seq: delta_msg.seq.saturating_sub(1),
            status: AckStatus::Gap { expected },
        };
        return SyncFrame::try_encode(SyncMessageType::DeltaAck, &ack);
    }

    warn!(
        collection = %delta_msg.collection,
        doc = %delta_msg.document_id,
        hint = hint.code(),
        error = %error,
        "sync: delta rejected by Data Plane"
    );
    let reject = DeltaRejectMsg {
        mutation_id: delta_msg.mutation_id,
        reason: error.to_string(),
        compensation: Some(hint),
    };
    SyncFrame::try_encode(SyncMessageType::DeltaReject, &reject)
}

#[cfg(test)]
#[path = "outcome_tests.rs"]
mod tests;
