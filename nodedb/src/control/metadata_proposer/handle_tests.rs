use super::*;

/// A forward with no answer can have appended the entry. It is an
/// unknown outcome, never a config error and never retried.
#[test]
fn a_lost_metadata_answer_is_an_unknown_outcome() {
    let unanswered = metadata_propose_error(ClusterError::Unanswered {
        node_id: 2,
        detail: "connection lost".into(),
    });
    assert!(matches!(unanswered, Error::DeadlineExceeded { .. }));

    let timed_out = metadata_propose_error(ClusterError::ShardTimeout {
        vshard_id: 0,
        elapsed_ms: 50,
    });
    assert!(matches!(timed_out, Error::DeadlineExceeded { .. }));
}

/// A forward that never went out proposed nothing. The caller waits for
/// a leader and re-proposes.
#[test]
fn an_unsent_metadata_forward_waits_for_a_leader() {
    let unsent = metadata_propose_error(ClusterError::Transport {
        detail: "connect to node 2 refused".into(),
    });
    assert!(matches!(unsent, Error::MetadataLeaderUnavailable));

    let stale = metadata_propose_error(ClusterError::Raft(RaftError::NotLeader {
        leader_hint: Some(2),
        term: 3,
    }));
    assert!(matches!(stale, Error::MetadataLeaderUnavailable));

    let moving =
        metadata_propose_error(ClusterError::Raft(RaftError::LeadershipTransferInProgress));
    assert!(matches!(moving, Error::MetadataLeaderUnavailable));
}
