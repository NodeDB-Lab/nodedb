use super::*;

fn timed_out() -> ClusterError {
    ClusterError::ShardTimeout {
        vshard_id: 3,
        elapsed_ms: 1_000,
    }
}

/// A slice, an aggregate, an elementwise op and a surrogate bitmap only
/// read the shard. A repeated flush or compaction finds nothing to do.
#[test]
fn only_array_reads_and_maintenance_are_resend_safe() {
    assert!(is_resend_safe(VShardMessageType::ArrayShardMaintReq));
    assert!(is_resend_safe(VShardMessageType::ArrayShardSliceReq));
    assert!(is_resend_safe(VShardMessageType::ArrayShardAggReq));
    assert!(is_resend_safe(VShardMessageType::ArrayShardElementwiseReq));
    assert!(is_resend_safe(
        VShardMessageType::ArrayShardSurrogateBitmapReq
    ));
}

/// A read whose answer was lost goes again.
#[test]
fn a_timed_out_read_resends() {
    assert!(may_resend(&timed_out(), true));
    let unanswered = ClusterError::Unanswered {
        node_id: 2,
        detail: "stream reset".into(),
    };
    assert!(may_resend(&unanswered, true));
}

/// A put or a delete whose answer was lost reports its unknown outcome.
#[test]
fn a_timed_out_write_is_never_resent() {
    assert!(!may_resend(&timed_out(), false));
}

/// A request that never reached the shard goes again, read or write.
#[test]
fn an_unsent_request_resends() {
    let unsent = ClusterError::Transport {
        detail: "connect refused".into(),
    };
    assert!(may_resend(&unsent, false));
    assert!(may_resend(&unsent, true));
}

/// An answer the shard gave never goes again.
#[test]
fn an_answer_is_never_resent() {
    let unreadable = ClusterError::Codec {
        detail: "array shard response: failed to decode VShardEnvelope".into(),
    };
    assert!(!may_resend(&unreadable, true));
}
