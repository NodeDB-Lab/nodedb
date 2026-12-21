use super::*;

#[test]
fn ollp_retry_refusal_votes_prediction_drift() {
    assert_eq!(
        StageVote::of_stage_error(&ErrorCode::OllpRetryRequired),
        StageVote::PredictionDrift
    );
}

#[test]
fn any_other_refusal_votes_participant_error() {
    assert_eq!(
        StageVote::of_stage_error(&ErrorCode::DeadlineExceeded),
        StageVote::ParticipantError
    );
    assert_eq!(
        StageVote::of_stage_error(&ErrorCode::Internal {
            detail: "stage".into()
        }),
        StageVote::ParticipantError
    );
}

#[test]
fn read_set_check_maps_to_commit_or_serialization_conflict() {
    assert_eq!(StageVote::of_read_set(true), StageVote::Commit);
    assert_eq!(
        StageVote::of_read_set(false),
        StageVote::SerializationConflict
    );
}
