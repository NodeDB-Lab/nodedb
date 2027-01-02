use super::*;
use crate::bridge::envelope::Payload;
use crate::types::{Lsn, RequestId};

fn staged_response(status: Status, stage_vote: Option<StageVote>) -> Response {
    Response {
        request_id: RequestId::new(1),
        status,
        attempt: 1,
        partial: false,
        payload: Payload::empty(),
        watermark_lsn: Lsn::ZERO,
        error_code: None,
        stage_vote,
        read_vshards: crate::types::ReadShards::new(),
        write_set: Vec::new(),
        read_surrogates: None,
    }
}

#[test]
fn every_stage_vote_maps_one_to_one() {
    let cases = [
        (Status::Ok, StageVote::Commit, StagedVote::Commit),
        (
            Status::Ok,
            StageVote::SerializationConflict,
            StagedVote::SerializationConflict,
        ),
        (
            Status::Error,
            StageVote::PredictionDrift,
            StagedVote::PredictionDrift,
        ),
        (
            Status::Error,
            StageVote::ParticipantError,
            StagedVote::ParticipantError { refusal: None },
        ),
    ];
    for (status, vote, expected) in cases {
        assert_eq!(
            staged_commit_vote(&staged_response(status, Some(vote))),
            Ok(expected),
            "{vote:?} on {status:?}"
        );
    }
}

#[test]
fn a_prediction_drift_vote_aborts_with_prediction_drift() {
    let mut response = staged_response(Status::Error, Some(StageVote::PredictionDrift));
    response.error_code = Some(Box::new(ErrorCode::OllpRetryRequired));
    let vote = staged_commit_vote(&response);
    assert_eq!(vote, Ok(StagedVote::PredictionDrift));
    assert_eq!(
        vote.map(|vote| vote.abort_cause()),
        Ok(Some(AbortReason::PredictionDrift.into()))
    );
}

/// A stage that refused with a constraint keeps the refusal on its vote,
/// so the coordinator answers that refusal instead of a bare abort.
#[test]
fn a_refused_stage_vote_keeps_its_error_code() {
    let code = ErrorCode::RejectedConstraint {
        constraint: "primary_key_immutable".into(),
        detail: "UPDATE cannot change primary key 'id'".into(),
    };
    let mut response = staged_response(Status::Error, Some(StageVote::ParticipantError));
    response.error_code = Some(Box::new(code.clone()));

    let vote = staged_commit_vote(&response).expect("a readable vote");
    let cause = vote.abort_cause().expect("an abort vote");
    assert_eq!(cause.reason, AbortReason::ParticipantError);
    let refusal = cause.refusal.expect("the vote carries the refusal");
    assert_eq!(
        crate::control::cluster::calvin::refusal::decode_refusal(&refusal)
            .expect("the refusal decodes")
            .code,
        code
    );
}

#[test]
fn a_successful_stage_response_without_a_vote_is_refused() {
    assert_eq!(
        staged_commit_vote(&staged_response(Status::Ok, None)),
        Err(StageVoteError::Missing { status: Status::Ok })
    );
    assert_eq!(
        staged_commit_vote(&staged_response(Status::Partial, None)),
        Err(StageVoteError::Missing {
            status: Status::Partial
        })
    );
}

#[test]
fn a_commit_vote_on_an_unsuccessful_response_is_refused() {
    assert_eq!(
        staged_commit_vote(&staged_response(Status::Error, Some(StageVote::Commit))),
        Err(StageVoteError::CommitWithoutSuccess {
            status: Status::Error
        })
    );
}

#[test]
fn an_error_that_never_reached_a_stage_path_votes_participant_error() {
    // An expired request answers before any stage handler runs.
    let mut response = staged_response(Status::Error, None);
    response.error_code = Some(Box::new(ErrorCode::ExpiredBeforeExecution));
    assert_eq!(
        staged_commit_vote(&response),
        Ok(StagedVote::ParticipantError { refusal: None })
    );
}

/// A fail-stopped core's refusal is no vote: the core refuses the
/// committed install too.
#[test]
fn a_fail_stopped_core_refusal_is_refused() {
    let mut response = staged_response(Status::Error, None);
    response.error_code = Some(Box::new(ErrorCode::CoreFailStopped {
        core_id: 2,
        detail: "rollback failed".into(),
    }));
    assert_eq!(
        staged_commit_vote(&response),
        Err(StageVoteError::CoreFailStopped { core_id: 2 })
    );
}

#[test]
fn only_an_abort_carries_a_cause() {
    assert_eq!(StagedVote::Commit.abort_cause(), None);
    assert_eq!(
        StagedVote::SerializationConflict.abort_cause(),
        Some(AbortReason::SerializationConflict.into())
    );
    assert_eq!(
        StagedVote::ParticipantError { refusal: None }.abort_cause(),
        Some(AbortReason::ParticipantError.into())
    );
    assert_eq!(
        StagedVote::ParticipantError {
            refusal: Some(vec![3])
        }
        .abort_cause(),
        Some(AbortCause::refused(vec![3]))
    );
    assert_eq!(
        StagedVote::CollectionSuperseded.abort_cause(),
        Some(AbortReason::CollectionSuperseded.into())
    );
    assert_eq!(
        StagedVote::PredictionDrift.abort_cause(),
        Some(AbortReason::PredictionDrift.into())
    );
}
