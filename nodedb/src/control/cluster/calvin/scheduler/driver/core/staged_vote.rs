// SPDX-License-Identifier: BUSL-1.1

//! This participant's local commit vote on a staged Calvin transaction,
//! read from the stage vote its executor response carries.

use nodedb_cluster::calvin::{AbortCause, AbortReason};

use crate::bridge::envelope::{ErrorCode, Response, StageVote, Status};
use crate::control::cluster::calvin::refusal::encode_refusal;

/// A participant's local verdict on its staged slice.
#[derive(Clone, Debug, PartialEq, Eq)]
pub(super) enum StagedVote {
    /// The read-set was still current, or the path carries none.
    Commit,
    /// Validated and stale: a genuine serialization conflict.
    SerializationConflict,
    /// The slice holds no staged state, so no read-set was ever validated.
    ///
    /// `refusal` is the encoded error a stage path refused the slice with.
    /// Every replica stages the same slice and raises the same refusal. It
    /// is `None` for a slice that never reached a stage path.
    ParticipantError { refusal: Option<Vec<u8>> },
    /// A collection the transaction names no longer holds its planned
    /// incarnation in this replica's catalog.
    CollectionSuperseded,
    /// The stage refused because the state the coordinator predicted moved.
    /// The coordinator reads again and retries.
    PredictionDrift,
}

impl StagedVote {
    /// `None` for a commit, the abort cause otherwise.
    pub(super) fn abort_cause(&self) -> Option<AbortCause> {
        match self {
            Self::Commit => None,
            Self::SerializationConflict => Some(AbortReason::SerializationConflict.into()),
            Self::ParticipantError { refusal } => Some(AbortCause {
                reason: AbortReason::ParticipantError,
                refusal: refusal.clone(),
                other_refusals: Vec::new(),
            }),
            Self::CollectionSuperseded => Some(AbortReason::CollectionSuperseded.into()),
            Self::PredictionDrift => Some(AbortReason::PredictionDrift.into()),
        }
    }
}

/// A stage response the scheduler cannot read a vote from.
#[derive(Clone, Debug, PartialEq, Eq, thiserror::Error)]
pub(super) enum StageVoteError {
    /// A stage response that did not fail carries no stage vote.
    #[error("stage returned {status:?} without a stage vote")]
    Missing { status: Status },
    /// A stage response that did not succeed carries a commit vote.
    #[error("stage returned {status:?} with a commit stage vote")]
    CommitWithoutSuccess { status: Status },
    /// The vShard's core fail-stopped and refused the stage. It refuses
    /// every later request too, the committed install included, so no vote
    /// this replica casts can be kept.
    #[error("stage refused by fail-stopped core {core_id}")]
    CoreFailStopped { core_id: usize },
    /// The stage's refusal has no wire form, so no vote can carry it.
    #[error("stage refusal cannot be encoded for the abort vote: {detail}")]
    RefusalUnencodable { detail: String },
}

/// Read the local vote of a staged slice from its stage response.
///
/// The response's stage vote maps 1:1. A `ParticipantError` vote carries the
/// response's error code as its refusal. An error response with no vote never
/// reached a stage path: the request expired, or its core is gone or
/// drained. That slice never staged, so it votes `ParticipantError` with no
/// refusal. A fail-stopped core's refusal is the exception: it is refused.
///
/// A response that did not fail and carries no vote is refused, and so is a
/// commit vote on a response that did not succeed. Neither counts as a commit.
pub(super) fn staged_commit_vote(response: &Response) -> Result<StagedVote, StageVoteError> {
    let status = response.status;
    if let Some(ErrorCode::CoreFailStopped { core_id, .. }) = response.error_code.as_deref() {
        return Err(StageVoteError::CoreFailStopped { core_id: *core_id });
    }
    match (response.stage_vote, status) {
        (Some(StageVote::Commit), Status::Ok) => Ok(StagedVote::Commit),
        (Some(StageVote::Commit), Status::Partial | Status::NotFound | Status::Error) => {
            Err(StageVoteError::CommitWithoutSuccess { status })
        }
        (Some(StageVote::SerializationConflict), _) => Ok(StagedVote::SerializationConflict),
        (Some(StageVote::PredictionDrift), _) => Ok(StagedVote::PredictionDrift),
        (Some(StageVote::ParticipantError), _) => {
            let refusal = response
                .error_code
                .as_deref()
                .map(encode_refusal)
                .transpose()
                .map_err(|e| StageVoteError::RefusalUnencodable {
                    detail: e.to_string(),
                })?;
            Ok(StagedVote::ParticipantError { refusal })
        }
        (None, Status::Error) => Ok(StagedVote::ParticipantError { refusal: None }),
        (None, Status::Ok | Status::Partial | Status::NotFound) => {
            Err(StageVoteError::Missing { status })
        }
    }
}

#[cfg(test)]
#[path = "staged_vote_tests.rs"]
mod tests;
