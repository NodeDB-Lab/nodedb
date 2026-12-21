use super::*;

fn send(resend_safe: bool) -> RemoteSend {
    RemoteSend {
        node_id: 2,
        vshard_id: 7,
        resend_safe,
        deadline: tokio::time::Instant::now() + std::time::Duration::from_secs(30),
    }
}

fn unanswered() -> ClusterError {
    ClusterError::Unanswered {
        node_id: 2,
        detail: "stream reset".into(),
    }
}

/// A read whose stream answer was lost retries through the leader lookup.
#[test]
fn a_lost_stream_answer_to_a_read_retries() {
    assert!(matches!(
        map_stream_cluster_error(unanswered(), &send(true)),
        Error::NotLeader { leader_node: 0, .. }
    ));
}

/// Any other plan can have run when its stream answer was lost, so it
/// is never sent again.
#[test]
fn a_lost_stream_answer_to_a_non_read_is_an_unknown_outcome() {
    assert!(matches!(
        map_stream_cluster_error(unanswered(), &send(false)),
        Error::DeadlineExceeded { .. }
    ));
    let timed_out = ClusterError::ShardTimeout {
        vshard_id: 7,
        elapsed_ms: 1_000,
    };
    assert!(matches!(
        map_stream_cluster_error(timed_out, &send(false)),
        Error::DeadlineExceeded { .. }
    ));
}

/// A transport error before any row retries, read or not.
#[test]
fn a_pre_row_transport_error_retries() {
    let unsent = ClusterError::Transport {
        detail: "connect refused".into(),
    };
    assert!(matches!(
        map_stream_cluster_error(unsent, &send(false)),
        Error::NotLeader { leader_node: 0, .. }
    ));
}
