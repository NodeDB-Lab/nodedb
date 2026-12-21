use nodedb_types::error::sqlstate;

use super::*;
use crate::control::cluster::calvin::refusal::encode_refusal;

fn refused(code: &ErrorCode) -> AbortCause {
    AbortCause::refused(encode_refusal(code).expect("encode"))
}

#[test]
fn participant_error_is_not_reported_as_a_serialization_conflict() {
    assert!(matches!(
        calvin_abort_error(AbortReason::ParticipantError.into()),
        Error::CalvinParticipantError
    ));
}

/// A refused stage answers its Data-Plane code, which renders the
/// SQLSTATE of the constraint it names.
#[test]
fn a_refused_participant_answers_its_refusal() {
    let cases = [
        (
            "primary_key_immutable",
            sqlstate::INTEGRITY_CONSTRAINT_VIOLATION,
        ),
        ("not_null", sqlstate::NOT_NULL_VIOLATION),
    ];
    for (constraint, expected) in cases {
        let code = ErrorCode::RejectedConstraint {
            constraint: constraint.into(),
            detail: format!("{constraint} refused the row"),
        };
        let error = calvin_abort_error(refused(&code));
        assert!(
            matches!(&error, Error::DataPlane(found) if *found == code),
            "{constraint}: {error:?}"
        );
        let (_, state, _) = crate::control::server::pgwire::types::error_to_sqlstate(&error);
        assert_eq!(state, expected, "{constraint}");
    }
}

/// A refused evaluation's sequence results reach the writer with the
/// refusal's own error.
#[tokio::test]
async fn a_refusal_gives_its_sequence_results_to_the_writer() {
    use crate::control::cluster::calvin::refusal::{
        RefusedSequences, encode_refusal_with_sequences,
    };
    use crate::control::planner::calvin::refused_sequences::collecting;
    use crate::control::wal_replication::types::FrozenSequenceEffect;
    let sequences = RefusedSequences {
        database_id: nodedb_types::DatabaseId::new(1),
        tenant_id: nodedb_types::TenantId::new(7),
        effects: vec![FrozenSequenceEffect::Nextval {
            name: "s".into(),
            value: 1,
        }],
    };
    let refusal = encode_refusal_with_sequences(&ErrorCode::DivisionByZero, Some(&sequences))
        .expect("encode");
    let (error, collected) =
        collecting(async { calvin_abort_error(AbortCause::refused(refusal)) }).await;
    assert!(
        matches!(&error, Error::DataPlane(ErrorCode::DivisionByZero)),
        "{error:?}"
    );
    assert_eq!(collected, Some(sequences));
}

/// Two participants draw and refuse. The verdict reports one refusal,
/// and the writer takes the results of both.
#[tokio::test]
async fn every_refusing_participant_gives_its_results_to_the_writer() {
    use crate::control::cluster::calvin::refusal::{
        RefusedSequences, encode_refusal_with_sequences,
    };
    use crate::control::planner::calvin::refused_sequences::collecting;
    use crate::control::wal_replication::types::FrozenSequenceEffect;
    let drew = |value: i64| RefusedSequences {
        database_id: nodedb_types::DatabaseId::new(1),
        tenant_id: nodedb_types::TenantId::new(7),
        effects: vec![FrozenSequenceEffect::Nextval {
            name: "s".into(),
            value,
        }],
    };
    let refusal = |value: i64| {
        encode_refusal_with_sequences(&ErrorCode::DivisionByZero, Some(&drew(value)))
            .expect("encode")
    };
    let cause = AbortCause {
        other_refusals: vec![refusal(2)],
        ..AbortCause::refused(refusal(1))
    };
    let (error, collected) = collecting(async { calvin_abort_error(cause) }).await;
    assert!(
        matches!(&error, Error::DataPlane(ErrorCode::DivisionByZero)),
        "{error:?}"
    );
    let collected = collected.expect("both refusals drew");
    assert_eq!(
        collected.effects,
        [drew(1).effects, drew(2).effects].concat(),
        "the reported refusal first, then the other"
    );
}

#[test]
fn an_undecodable_refusal_is_an_internal_error() {
    assert!(matches!(
        calvin_abort_error(AbortCause::refused(vec![0xde, 0xad])),
        Error::Internal { .. }
    ));
}

#[test]
fn a_rejected_plan_is_an_internal_error() {
    assert!(matches!(
        calvin_abort_error(AbortReason::PlanRejected.into()),
        Error::Internal { .. }
    ));
}

#[test]
fn a_superseded_collection_asks_for_a_retry() {
    assert!(matches!(
        calvin_abort_error(AbortReason::CollectionSuperseded.into()),
        Error::RetryableSchemaChanged { .. }
    ));
}

#[test]
fn a_stale_read_set_is_a_serialization_conflict() {
    assert!(matches!(
        calvin_abort_error(AbortReason::SerializationConflict.into()),
        Error::CalvinSerializationConflict
    ));
}

#[test]
fn a_limit_refusal_is_the_control_plane_limit_error() {
    let detail = "RETURNING rows 1 exceeds limit 0".to_owned();
    let error = calvin_abort_error(refused(&ErrorCode::ExecutionLimitExceeded {
        detail: detail.clone(),
    }));
    assert!(
        matches!(&error, Error::ExecutionLimitExceeded { detail: got } if *got == detail),
        "{error:?}"
    );
}
