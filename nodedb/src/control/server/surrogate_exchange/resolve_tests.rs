use super::classify_rpc_error;
use nodedb_cluster::ClusterError;
use nodedb_types::error::ErrorCode;

#[test]
fn disconnected_and_timeout_rpcs_classify_as_retryable_40001() {
    for err in [
        ClusterError::Transport {
            detail: "connection closed".to_string(),
        },
        ClusterError::NodeUnreachable { node_id: 2 },
        ClusterError::CircuitOpen {
            node_id: 2,
            failures: 3,
        },
        ClusterError::Unanswered {
            node_id: 2,
            detail: "stream lost".to_string(),
        },
        ClusterError::ShardTimeout {
            vshard_id: 4,
            elapsed_ms: 500,
        },
    ] {
        let mapped = classify_rpc_error(2, err);
        assert!(
            matches!(mapped, crate::Error::RetryableRefusal { .. }),
            "expected RetryableRefusal, got {mapped:?}"
        );
        let public = crate::error_classify::classify(&mapped);
        assert_eq!(public.code(), ErrorCode::WRITE_CONFLICT);
    }

    let internal = classify_rpc_error(
        2,
        ClusterError::Codec {
            detail: "corrupt frame".to_string(),
        },
    );
    assert!(matches!(internal, crate::Error::Internal { .. }));
}
