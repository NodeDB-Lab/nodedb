use super::*;

#[test]
fn a_missing_leader_is_retryable() {
    let error = ClusterError::Raft(RaftError::NotLeader {
        leader_hint: None,
        term: 1,
    });
    assert!(matches!(
        async_propose_error(3, error),
        crate::Error::NoLeader { .. }
    ));
}

/// A moving vShard has no owner to take the proposal until the
/// cut-over, so the statement answers the retryable no-leader class.
#[test]
fn a_moving_vshard_is_retryable() {
    let error = ClusterError::WrongOwner {
        vshard_id: 3,
        expected_owner_node: None,
    };
    assert!(matches!(
        async_propose_error(3, error),
        crate::Error::NoLeader { .. }
    ));
}

/// An admission timeout proposed nothing: a definite refusal, never an
/// unknown outcome.
#[test]
fn an_admission_timeout_is_a_definite_refusal() {
    let error = async_propose_error(3, ClusterError::Calvin(CalvinError::AdmissionTimedOut));
    let crate::Error::DataPlane(code) = &error else {
        panic!("expected a Data-Plane verdict, got {error:?}");
    };
    assert_eq!(code, &ErrorCode::ExpiredBeforeExecution);
    assert!(crate::control::server::dispatch_utils::write_definitely_not_applied(code));
}

/// A forward with no reply can have been proposed. Its timeout stays an
/// unknown outcome, never a definite refusal.
#[test]
fn a_forward_timeout_is_an_unknown_outcome() {
    let error = async_propose_error(
        3,
        ClusterError::ShardTimeout {
            vshard_id: 3,
            elapsed_ms: 50,
        },
    );
    assert!(matches!(error, crate::Error::DeadlineExceeded { .. }));
    assert!(
        !crate::control::server::dispatch_utils::write_definitely_not_applied(&ErrorCode::from(
            error
        ))
    );
}

/// A forward whose stream failed after the request was written can have
/// been proposed. It is an unknown outcome, never an internal error.
#[test]
fn a_sent_forward_with_no_answer_is_an_unknown_outcome() {
    let error = async_propose_error(
        3,
        ClusterError::Unanswered {
            node_id: 2,
            detail: "connection lost".into(),
        },
    );
    assert!(matches!(error, crate::Error::DeadlineExceeded { .. }));
    assert!(
        !crate::control::server::dispatch_utils::write_definitely_not_applied(&ErrorCode::from(
            error
        ))
    );
}

/// A forward that never went out proposed nothing. The proposal is
/// retried, never reported as an unknown outcome.
#[test]
fn an_unsent_forward_is_retried() {
    let error = async_propose_error(
        3,
        ClusterError::Transport {
            detail: "connect to node 2 refused".into(),
        },
    );
    assert!(matches!(error, crate::Error::NoLeader { .. }));
}
