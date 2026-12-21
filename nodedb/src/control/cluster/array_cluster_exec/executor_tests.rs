use async_trait::async_trait;
use nodedb_array::types::ArrayId;
use nodedb_cluster::wire::VShardEnvelope;
use nodedb_types::TenantId;

use super::*;

struct RejectDispatch;

#[async_trait]
impl ShardRpcDispatch for RejectDispatch {
    async fn call(
        &self,
        _req: VShardEnvelope,
        _timeout_ms: u64,
    ) -> nodedb_cluster::error::Result<VShardEnvelope> {
        unreachable!("ClusterArrayExecutor must refuse Put and Delete before any shard RPC")
    }
}

fn test_executor() -> ClusterArrayExecutor {
    ClusterArrayExecutor {
        dispatch: Arc::new(RejectDispatch),
        circuit_breaker: Arc::new(CircuitBreaker::new(CircuitBreakerConfig::default())),
        source_node: 1,
        total_shards: VSHARD_COUNT,
    }
}

#[tokio::test]
async fn execute_refuses_put_and_delete() {
    let exec = test_executor();
    let array_id = ArrayId::new(TenantId::new(1), "grid");

    let put = ClusterArrayOp::Put {
        array_id: array_id.clone(),
        array_id_msgpack: Vec::new(),
        cells: Vec::new(),
        wal_lsn: 0,
        prefix_bits: 8,
    };
    let put_err = exec
        .execute(&put, None)
        .await
        .expect_err("executor must refuse ClusterArrayOp::Put");
    assert!(matches!(put_err, crate::Error::Internal { .. }));

    let delete = ClusterArrayOp::Delete {
        array_id,
        array_id_msgpack: Vec::new(),
        coords: Vec::new(),
        wal_lsn: 0,
        prefix_bits: 8,
    };
    let del_err = exec
        .execute(&delete, None)
        .await
        .expect_err("executor must refuse ClusterArrayOp::Delete");
    assert!(matches!(del_err, crate::Error::Internal { .. }));
}
