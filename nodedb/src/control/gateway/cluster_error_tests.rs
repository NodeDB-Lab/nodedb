use super::*;

/// A send to node 2 for vShard 7 whose statement has time left.
fn send(resend_safe: bool) -> RemoteSend {
    RemoteSend {
        node_id: 2,
        vshard_id: 7,
        resend_safe,
        deadline: tokio::time::Instant::now() + std::time::Duration::from_secs(30),
    }
}

/// The same send once its statement deadline passed.
fn spent(resend_safe: bool) -> RemoteSend {
    RemoteSend {
        deadline: tokio::time::Instant::now(),
        ..send(resend_safe)
    }
}

fn unanswered() -> ClusterError {
    ClusterError::Unanswered {
        node_id: 2,
        detail: "stream reset".into(),
    }
}

/// A write whose answer was lost can have applied: it is never sent again.
#[test]
fn a_lost_answer_to_a_write_is_an_unknown_outcome() {
    assert!(matches!(
        send_error(unanswered(), &send(false)),
        Error::DeadlineExceeded { .. }
    ));
}

/// A read whose answer was lost retries through the leader lookup.
#[test]
fn a_lost_answer_to_a_read_retries() {
    assert!(matches!(
        send_error(unanswered(), &send(true)),
        Error::NotLeader { leader_node: 0, .. }
    ));
}

/// A send that timed out used the statement's whole budget: a read and a
/// write both end as `DeadlineExceeded`, with no retry.
#[test]
fn a_timed_out_read_ends_the_statement() {
    let timed_out = || ClusterError::ShardTimeout {
        vshard_id: 7,
        elapsed_ms: 1_000,
    };
    assert!(matches!(
        send_error(timed_out(), &send(true)),
        Error::DeadlineExceeded { .. }
    ));
    assert!(matches!(
        send_error(timed_out(), &send(false)),
        Error::DeadlineExceeded { .. }
    ));
}

/// A live node holds a read past its budget: the transport's read timeout
/// ends the wait as a lost answer once the deadline passed. No retry has
/// time left, so the read ends as `DeadlineExceeded`, never `NotLeader`.
#[test]
fn a_lost_answer_to_a_read_past_its_deadline_ends_the_statement() {
    assert!(matches!(
        send_error(unanswered(), &spent(true)),
        Error::DeadlineExceeded { .. }
    ));
}

/// A request that never went out leaves nothing to wait for, so it
/// retries even at the deadline. The retry loop decides whether time is left.
#[test]
fn an_unsent_read_past_its_deadline_stays_retryable() {
    let unsent = ClusterError::Transport {
        detail: "connect refused".into(),
    };
    assert!(matches!(
        send_error(unsent, &spent(true)),
        Error::NotLeader { leader_node: 0, .. }
    ));
}

/// An expired reply wait ends the statement, never a retry.
#[test]
fn an_expired_reply_wait_is_deadline_exceeded() {
    assert!(matches!(
        reply_wait_expired(&send(true), std::time::Duration::from_secs(14)),
        Error::DeadlineExceeded { .. }
    ));
}

/// A transport error is unsent: a read and a write both retry.
#[test]
fn an_unsent_read_retries() {
    let unsent = ClusterError::Transport {
        detail: "handshake timeout".into(),
    };
    assert!(matches!(
        send_error(unsent, &send(true)),
        Error::NotLeader { leader_node: 0, .. }
    ));
}

/// A request that never reached the target retries, read or write.
#[test]
fn an_unsent_request_retries() {
    let unsent = ClusterError::Transport {
        detail: "connect refused".into(),
    };
    assert!(matches!(
        send_error(unsent, &send(false)),
        Error::NotLeader { leader_node: 0, .. }
    ));
}

#[test]
fn map_not_leader() {
    let err = TypedClusterError::NotLeader {
        group_id: 0,
        leader_node_id: Some(5),
        leader_addr: Some("10.0.0.5:9400".into()),
        term: 3,
    };
    match map_typed_cluster_error(err, 7) {
        Error::NotLeader {
            leader_node,
            leader_term,
            ..
        } => assert_eq!((leader_node, leader_term), (5, 3)),
        other => panic!("expected NotLeader, got {other:?}"),
    }
}

#[test]
fn map_descriptor_mismatch() {
    let err = TypedClusterError::DescriptorMismatch {
        collection: "orders".into(),
        expected_version: 1,
        actual_version: 2,
    };
    match map_typed_cluster_error(err, 0) {
        Error::RetryableSchemaChanged { descriptor } => assert_eq!(descriptor, "orders"),
        other => panic!("expected RetryableSchemaChanged, got {other:?}"),
    }
}

/// A remote error with a numeric class keeps it, never `Internal`.
#[test]
fn map_internal_keeps_its_numeric_class() {
    let err = TypedClusterError::Internal {
        code: u32::from(nodedb_types::error::ErrorCode::AUTHORIZATION_DENIED.0),
        message: "permission denied on orders".into(),
    };
    match map_typed_cluster_error(err, 0) {
        Error::RemoteTyped { code, .. } => {
            assert_eq!(code, nodedb_types::error::ErrorCode::AUTHORIZATION_DENIED);
        }
        other => panic!("expected RemoteTyped, got {other:?}"),
    }
}

#[test]
fn map_deadline_exceeded() {
    let err = TypedClusterError::DeadlineExceeded { elapsed_ms: 100 };
    assert!(matches!(
        map_typed_cluster_error(err, 0),
        Error::DeadlineExceeded { .. }
    ));
}
