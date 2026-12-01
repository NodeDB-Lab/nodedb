// SPDX-License-Identifier: BUSL-1.1

use std::sync::Arc;
use std::sync::atomic::{AtomicU32, Ordering};

use async_trait::async_trait;

use crate::circuit_breaker::{CircuitBreaker, CircuitBreakerConfig};
use crate::error::{ClusterError, Result};
use crate::wire::VShardEnvelope;

use super::super::rpc::ShardRpcDispatch;
use super::{FanOutParams, FanOutPartitionedParams, fan_out, fan_out_partitioned};

/// Mock that echoes the request payload back as the response payload,
/// stamped with the shard's id in the response envelope.
struct EchoDispatch;

#[async_trait]
impl ShardRpcDispatch for EchoDispatch {
    async fn call(&self, req: VShardEnvelope, _timeout_ms: u64) -> Result<VShardEnvelope> {
        // Echo back a response envelope of the corresponding resp opcode.
        let resp_opcode = req.msg_type as u32 + 1;
        let resp_type = super::msg_type_from_opcode(resp_opcode)?;
        Ok(VShardEnvelope::new(
            resp_type,
            req.target_node,
            req.source_node,
            req.vshard_id,
            req.payload,
        ))
    }
}

/// Mock that always returns a transport error.
struct FailDispatch;

#[async_trait]
impl ShardRpcDispatch for FailDispatch {
    async fn call(&self, _req: VShardEnvelope, _timeout_ms: u64) -> Result<VShardEnvelope> {
        Err(ClusterError::Transport {
            detail: "injected failure".into(),
        })
    }
}

/// Mock that never resolves, exercising the real `tokio::time::timeout`
/// expiry path (as opposed to `FailDispatch`, which errors immediately).
struct HangDispatch;

#[async_trait]
impl ShardRpcDispatch for HangDispatch {
    async fn call(&self, _req: VShardEnvelope, _timeout_ms: u64) -> Result<VShardEnvelope> {
        std::future::pending().await
    }
}

fn cb() -> CircuitBreaker {
    CircuitBreaker::new(CircuitBreakerConfig::default())
}

#[tokio::test]
async fn fan_out_broadcasts_to_all_shards() {
    let dispatch: Arc<dyn ShardRpcDispatch> = Arc::new(EchoDispatch);
    let params = FanOutParams {
        shard_ids: vec![0, 1, 2],
        timeout_ms: 1000,
        source_node: 42,
    };
    let req_bytes = b"test-payload";
    let results = fan_out(
        &params,
        super::super::opcodes::ARRAY_SHARD_SLICE_REQ,
        req_bytes,
        &dispatch,
        &cb(),
    )
    .await
    .expect("fan_out should succeed");

    assert_eq!(results.len(), 3);
    // All shards should echo back the same payload.
    for (_, payload) in &results {
        assert_eq!(payload.as_slice(), req_bytes);
    }
    // All three shard IDs should be present.
    let mut ids: Vec<u32> = results.iter().map(|(id, _)| *id).collect();
    ids.sort_unstable();
    assert_eq!(ids, vec![0, 1, 2]);
}

#[tokio::test]
async fn fan_out_empty_shards_returns_empty() {
    let dispatch: Arc<dyn ShardRpcDispatch> = Arc::new(EchoDispatch);
    let params = FanOutParams {
        shard_ids: vec![],
        timeout_ms: 1000,
        source_node: 1,
    };
    let results = fan_out(
        &params,
        super::super::opcodes::ARRAY_SHARD_SLICE_REQ,
        b"",
        &dispatch,
        &cb(),
    )
    .await
    .expect("empty fan_out should succeed");
    assert!(results.is_empty());
}

#[tokio::test]
async fn fan_out_propagates_shard_error() {
    let dispatch: Arc<dyn ShardRpcDispatch> = Arc::new(FailDispatch);
    let params = FanOutParams {
        shard_ids: vec![0, 1],
        timeout_ms: 1000,
        source_node: 1,
    };
    let err = fan_out(
        &params,
        super::super::opcodes::ARRAY_SHARD_SLICE_REQ,
        b"",
        &dispatch,
        &cb(),
    )
    .await
    .expect_err("fan_out should propagate shard failure");
    assert!(
        matches!(err.error, ClusterError::Transport { .. }),
        "expected Transport error, got {err:?}"
    );
}

/// A failing shard's id rides with its error, so the caller can name
/// the vShard that refused.
#[tokio::test]
async fn a_failure_names_the_failing_shard() {
    let dispatch: Arc<dyn ShardRpcDispatch> = Arc::new(FailDispatch);
    let params = FanOutParams {
        shard_ids: vec![17],
        timeout_ms: 1000,
        source_node: 1,
    };
    let err = fan_out(
        &params,
        super::super::opcodes::ARRAY_SHARD_SLICE_REQ,
        b"",
        &dispatch,
        &cb(),
    )
    .await
    .expect_err("a failing shard fails the fan-out");
    assert_eq!(err.vshard_id, 17);
    assert!(err.error.is_unsent(), "got {err:?}");

    let per_shard = vec![(23u32, b"part".to_vec())];
    let err = fan_out_partitioned(
        &FanOutPartitionedParams {
            timeout_ms: 1000,
            source_node: 1,
        },
        super::super::opcodes::ARRAY_SHARD_AGG_REQ,
        &per_shard,
        &dispatch,
        &cb(),
    )
    .await
    .expect_err("a failing shard fails the partitioned fan-out");
    assert_eq!(err.vshard_id, 23);
}

#[tokio::test]
async fn fan_out_partitioned_dispatches_distinct_payloads() {
    let dispatch: Arc<dyn ShardRpcDispatch> = Arc::new(EchoDispatch);
    let params = FanOutPartitionedParams {
        timeout_ms: 1000,
        source_node: 1,
    };
    let per_shard = vec![
        (0u32, b"shard0-data".to_vec()),
        (1u32, b"shard1-data".to_vec()),
    ];
    let results = fan_out_partitioned(
        &params,
        super::super::opcodes::ARRAY_SHARD_AGG_REQ,
        &per_shard,
        &dispatch,
        &cb(),
    )
    .await
    .expect("fan_out_partitioned should succeed");

    assert_eq!(results.len(), 2);
    let mut sorted = results.clone();
    sorted.sort_unstable_by_key(|(id, _)| *id);
    assert_eq!(sorted[0].1, b"shard0-data");
    assert_eq!(sorted[1].1, b"shard1-data");
}

#[tokio::test]
async fn circuit_breaker_open_blocks_fan_out() {
    use crate::circuit_breaker::CircuitBreakerConfig;
    use std::time::Duration;

    let dispatch: Arc<dyn ShardRpcDispatch> = Arc::new(EchoDispatch);
    let cb = CircuitBreaker::new(CircuitBreakerConfig {
        failure_threshold: 1,
        cooldown: Duration::from_secs(60),
    });
    // Trip the breaker for shard 0.
    cb.record_failure(0, crate::circuit_breaker::Admission::Normal);

    let params = FanOutParams {
        shard_ids: vec![0],
        timeout_ms: 1000,
        source_node: 1,
    };
    let err = fan_out(
        &params,
        super::super::opcodes::ARRAY_SHARD_SLICE_REQ,
        b"",
        &dispatch,
        &cb,
    )
    .await
    .expect_err("open circuit should block fan_out");
    assert!(
        matches!(err.error, ClusterError::CircuitOpen { .. }),
        "expected CircuitOpen, got {err:?}"
    );
}

// ── WrongOwner retry tests ────────────────────────────────────────────

/// Dispatch that returns `WrongOwner` exactly `fail_count` times, then
/// echoes the request payload back as a success.
struct WrongOwnerThenEchoDispatch {
    call_count: Arc<AtomicU32>,
    fail_count: u32,
}

#[async_trait]
impl ShardRpcDispatch for WrongOwnerThenEchoDispatch {
    async fn call(&self, req: VShardEnvelope, _timeout_ms: u64) -> Result<VShardEnvelope> {
        let n = self.call_count.fetch_add(1, Ordering::SeqCst);
        if n < self.fail_count {
            return Err(ClusterError::WrongOwner {
                vshard_id: req.vshard_id,
                expected_owner_node: None,
            });
        }
        let resp_opcode = req.msg_type as u32 + 1;
        let resp_type = super::msg_type_from_opcode(resp_opcode)?;
        Ok(VShardEnvelope::new(
            resp_type,
            req.target_node,
            req.source_node,
            req.vshard_id,
            req.payload,
        ))
    }
}

#[tokio::test]
async fn wrong_owner_triggers_retry_once() {
    // First call returns WrongOwner; retry (second call) succeeds.
    let call_count = Arc::new(AtomicU32::new(0));
    let dispatch: Arc<dyn ShardRpcDispatch> = Arc::new(WrongOwnerThenEchoDispatch {
        call_count: call_count.clone(),
        fail_count: 1,
    });
    let params = FanOutParams {
        shard_ids: vec![0],
        timeout_ms: 1000,
        source_node: 1,
    };
    let result = fan_out(
        &params,
        super::super::opcodes::ARRAY_SHARD_SLICE_REQ,
        b"payload",
        &dispatch,
        &cb(),
    )
    .await
    .expect("fan_out should succeed after one WrongOwner retry");

    assert_eq!(result.len(), 1);
    assert_eq!(
        call_count.load(Ordering::SeqCst),
        2,
        "must have called dispatch twice"
    );
}

#[tokio::test]
async fn wrong_owner_twice_propagates() {
    // Both attempts return WrongOwner → fan_out surfaces the error.
    let call_count = Arc::new(AtomicU32::new(0));
    let dispatch: Arc<dyn ShardRpcDispatch> = Arc::new(WrongOwnerThenEchoDispatch {
        call_count: call_count.clone(),
        fail_count: 2,
    });
    let params = FanOutParams {
        shard_ids: vec![0],
        timeout_ms: 1000,
        source_node: 1,
    };
    let err = fan_out(
        &params,
        super::super::opcodes::ARRAY_SHARD_SLICE_REQ,
        b"payload",
        &dispatch,
        &cb(),
    )
    .await
    .expect_err("fan_out should propagate WrongOwner when both attempts fail");

    assert!(
        matches!(err.error, ClusterError::WrongOwner { .. }),
        "expected WrongOwner, got {err:?}"
    );
    assert_eq!(
        call_count.load(Ordering::SeqCst),
        2,
        "must have called dispatch twice"
    );
}

#[tokio::test]
async fn wrong_owner_does_not_trip_breaker() {
    use crate::circuit_breaker::CircuitState;

    // Both attempts return WrongOwner so the fan-out propagates the error,
    // exercising the failure arm that would otherwise call record_failure.
    let call_count = Arc::new(AtomicU32::new(0));
    let dispatch: Arc<dyn ShardRpcDispatch> = Arc::new(WrongOwnerThenEchoDispatch {
        call_count: call_count.clone(),
        fail_count: 5, // more than the single retry can clear
    });
    let cb = cb();
    let params = FanOutParams {
        shard_ids: vec![0],
        timeout_ms: 1000,
        source_node: 1,
    };
    let err = fan_out(
        &params,
        super::super::opcodes::ARRAY_SHARD_SLICE_REQ,
        b"payload",
        &dispatch,
        &cb,
    )
    .await
    .expect_err("fan_out should propagate WrongOwner");

    assert!(
        matches!(err.error, ClusterError::WrongOwner { .. }),
        "expected WrongOwner, got {err:?}"
    );
    // WrongOwner is a routing signal, not a health failure: the breaker
    // must not have recorded a failure for the shard.
    assert_eq!(
        cb.failure_count(0),
        0,
        "WrongOwner must not increment the breaker failure count"
    );
    assert_eq!(
        cb.state(0),
        CircuitState::Closed,
        "WrongOwner must leave the breaker Closed"
    );
}

#[tokio::test]
async fn shard_call_expiry_produces_shard_timeout() {
    let dispatch: Arc<dyn ShardRpcDispatch> = Arc::new(HangDispatch);
    let cb = cb();
    let params = FanOutParams {
        shard_ids: vec![0],
        timeout_ms: 20,
        source_node: 1,
    };
    let err = fan_out(
        &params,
        super::super::opcodes::ARRAY_SHARD_SLICE_REQ,
        b"payload",
        &dispatch,
        &cb,
    )
    .await
    .expect_err("fan_out should surface a timeout once the shard call never resolves");

    match err.error {
        ClusterError::ShardTimeout {
            vshard_id,
            elapsed_ms,
        } => {
            assert_eq!(vshard_id, 0);
            assert_eq!(elapsed_ms, 20);
        }
        other => panic!("expected ShardTimeout, got {other:?}"),
    }
    // A timeout is a liveness failure and must count against the breaker.
    assert_eq!(
        cb.failure_count(0),
        1,
        "shard timeout must increment the breaker failure count"
    );
}
