// SPDX-License-Identifier: BUSL-1.1

//! Mapping of a Calvin cross-shard ABORT verdict to the error the client sees.

use nodedb_cluster::calvin::{AbortCause, AbortReason};

use crate::Error;
use crate::bridge::envelope::ErrorCode;
use crate::control::cluster::calvin::refusal::{StageRefusal, decode_refusal};
use crate::control::planner::calvin::refused_sequences;

/// Pick the error for an ABORT verdict from the cause the verdict recorded.
///
/// A participant error never validated a read-set, so it must not be reported
/// as a serialization conflict. A participant error that carries a refusal is
/// the Data-Plane error the stage refused with. The client sees the SQLSTATE
/// a direct write of the same slice renders.
///
/// A refused `RETURNING` evaluation's sequence results stand, so this gives
/// the writer those of every refusing participant before it returns the
/// error: the reported refusal's first, then the others' in vShard order
/// (see [`refused_sequences::record`]).
pub fn calvin_abort_error(cause: AbortCause) -> Error {
    record_refused_sequences(&cause);
    verdict_error(&cause)
}

/// Give the writer the sequence results of every refusal `cause` carries:
/// the reported refusal's first, then the others' in vShard order. A
/// coordinator that retries an aborted attempt records them too: the
/// participants drew them.
pub fn record_refused_sequences(cause: &AbortCause) {
    for refusal in cause.refusal.iter().chain(&cause.other_refusals) {
        match decode_refusal(refusal) {
            Ok(StageRefusal {
                sequences: Some(sequences),
                ..
            }) => refused_sequences::record(sequences),
            Ok(_) => {}
            Err(error) => tracing::warn!(
                %error,
                "calvin: a participant's refusal does not decode; its sequence results are lost"
            ),
        }
    }
}

/// The error of `cause`.
fn verdict_error(cause: &AbortCause) -> Error {
    match cause.reason {
        AbortReason::ParticipantError => match &cause.refusal {
            Some(refusal) => match decode_refusal(refusal) {
                Ok(StageRefusal { code, .. }) => refusal_error(code),
                Err(error) => error,
            },
            None => Error::CalvinParticipantError,
        },
        // A participant rejected the plans: they do not decode or route, or
        // hold no work for it. A resubmit of the same plans fails the same
        // way, so this is an internal error (`XX000`), never a retry class.
        AbortReason::PlanRejected => Error::Internal {
            detail: "cross-shard transaction aborted: a participant vShard rejected the \
                     transaction's plans"
                .to_owned(),
        },
        // Planned against a collection a purge and a same-name create replaced.
        AbortReason::CollectionSuperseded => Error::RetryableSchemaChanged {
            descriptor: "a collection the transaction writes was dropped and recreated".into(),
        },
        // The state a participant checked moved since the coordinator read
        // it. A retrying coordinator reads again; any other caller reports a
        // conflict the client retries. A multi-part transaction whose parts a
        // leader change lost wrote nothing, and a retry succeeds the same way.
        AbortReason::SerializationConflict
        | AbortReason::PredictionDrift
        | AbortReason::PartsLost => Error::CalvinSerializationConflict,
    }
}

/// The error of a stage refusal's `code`.
fn refusal_error(code: ErrorCode) -> Error {
    match code {
        // A limit refusal is the Control Plane's own error, so the client
        // sees what a direct statement past it reports.
        ErrorCode::ExecutionLimitExceeded { detail } => Error::ExecutionLimitExceeded { detail },
        code => Error::DataPlane(code),
    }
}

#[cfg(test)]
#[path = "abort_error_tests.rs"]
mod tests;
