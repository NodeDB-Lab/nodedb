// SPDX-License-Identifier: BUSL-1.1

use std::sync::Arc;

use async_trait::async_trait;

use crate::distributed_array::group_key::ArrayAggGroupKey;
use crate::distributed_array::merge::ArrayAggPartial;
use crate::distributed_array::wire::ArrayShardAggReq;
use crate::error::Result;

use super::super::local_executor::{ArrayAggExec, ArrayLocalExecutor, ArraySliceExec};
use super::super::opcodes::{
    ARRAY_SHARD_AGG_REQ, ARRAY_SHARD_SLICE_REQ, ARRAY_SHARD_SURROGATE_BITMAP_REQ,
};
use super::super::wire::{ArrayShardAggResp, ArrayShardSliceResp, ArrayShardSurrogateBitmapResp};
use super::handle_array_shard_rpc;

/// The vShards a stub shard read reports: its own.
fn stub_vshards(vshard: u32) -> Vec<u32> {
    vec![vshard]
}

/// Mock executor that returns a fixed set of row bytes for slice,
/// a fixed bitmap for surrogate scan, fixed partials for agg, and
/// a fixed count for maintenance.
struct StubExecutor {
    rows: Vec<Vec<u8>>,
    bitmap: Vec<u8>,
    partials: Vec<ArrayAggPartial>,
    truncated_before_horizon: bool,
    affected: u64,
}

#[async_trait]
impl ArrayLocalExecutor for StubExecutor {
    async fn exec_slice(
        &self,
        local_vshard_id: u32,
        _req: &super::super::wire::ArrayShardSliceReq,
    ) -> Result<ArraySliceExec> {
        Ok(ArraySliceExec {
            rows: self.rows.clone(),
            truncated_before_horizon: self.truncated_before_horizon,
            read_vshards: stub_vshards(local_vshard_id),
        })
    }

    async fn exec_surrogate_bitmap_scan(
        &self,
        _local_vshard_id: u32,
        _req: &super::super::wire::ArrayShardSurrogateBitmapReq,
    ) -> Result<Vec<u8>> {
        Ok(self.bitmap.clone())
    }

    async fn exec_agg(
        &self,
        local_vshard_id: u32,
        _req: &ArrayShardAggReq,
    ) -> Result<ArrayAggExec> {
        Ok(ArrayAggExec {
            partials: self.partials.clone(),
            truncated_before_horizon: self.truncated_before_horizon,
            read_vshards: stub_vshards(local_vshard_id),
        })
    }

    async fn exec_elementwise(
        &self,
        local_vshard_id: u32,
        _req: &super::super::wire::ArrayShardElementwiseReq,
    ) -> Result<super::super::local_executor::ArrayElementwiseExec> {
        Ok(super::super::local_executor::ArrayElementwiseExec {
            rows: self.rows.clone(),
            truncated_before_horizon: self.truncated_before_horizon,
            read_vshards: stub_vshards(local_vshard_id),
        })
    }

    async fn exec_maint(
        &self,
        _local_vshard_id: u32,
        _req: &super::super::wire::ArrayShardMaintReq,
    ) -> Result<u64> {
        Ok(self.affected)
    }
}

fn make_slice_req_bytes() -> Vec<u8> {
    let req = super::super::wire::ArrayShardSliceReq {
        array_id_msgpack: vec![],
        slice_msgpack: vec![],
        attr_projection: vec![],
        limit: Some(10),
        cell_filter_msgpack: vec![],
        // prefix_bits=0 skips routing validation in the handler.
        prefix_bits: 0,
        slice_tile_keys: vec![],
        shard_bucket: None,
        system_time: nodedb_types::SystemTimeScope::Current,
        valid_at_ms: None,
        txn_id: None,
        zone_msgpack: vec![],
        physical: false,
    };
    zerompk::to_msgpack_vec(&req).unwrap()
}

fn make_agg_req_bytes() -> Vec<u8> {
    // StubExecutor never decodes the reducer, so any msgpack value
    // serves as its payload.
    let reducer_bytes = vec![0x00u8];
    let req = super::super::wire::ArrayShardAggReq {
        array_id_msgpack: vec![],
        attr_idx: 0,
        reducer_msgpack: reducer_bytes,
        group_by_dim: -1,
        cell_filter_msgpack: vec![],
        shard_bucket: None,
        system_time: nodedb_types::SystemTimeScope::Current,
        valid_at_ms: None,
        txn_id: None,
        region_msgpack: vec![],
        physical: false,
    };
    zerompk::to_msgpack_vec(&req).unwrap()
}

fn make_bitmap_req_bytes() -> Vec<u8> {
    let req = super::super::wire::ArrayShardSurrogateBitmapReq {
        array_id_msgpack: vec![],
        slice_msgpack: vec![],
        system_time: nodedb_types::SystemTimeScope::Current,
        txn_id: None,
    };
    zerompk::to_msgpack_vec(&req).unwrap()
}

#[tokio::test]
async fn handle_elementwise_returns_executor_rows_and_versions() {
    let row = b"pair".to_vec();
    let executor: Arc<dyn ArrayLocalExecutor> = Arc::new(StubExecutor {
        rows: vec![row.clone()],
        bitmap: vec![],
        partials: vec![],
        truncated_before_horizon: true,
        affected: 0,
    });
    let req = super::super::wire::ArrayShardElementwiseReq {
        left_id_msgpack: vec![],
        right_id_msgpack: vec![],
        op_msgpack: vec![0x00],
        attr_idx: 0,
        shard_bucket: None,
        system_time: nodedb_types::SystemTimeScope::Current,
        valid_at_ms: None,
        txn_id: None,
    };
    let payload = zerompk::to_msgpack_vec(&req).unwrap();
    let resp_bytes = handle_array_shard_rpc(
        super::super::opcodes::ARRAY_SHARD_ELEMENTWISE_REQ,
        3,
        &payload,
        &executor,
    )
    .await
    .expect("elementwise handler should succeed");

    let resp: super::super::wire::ArrayShardElementwiseResp =
        zerompk::from_msgpack(&resp_bytes).expect("response should deserialise");
    assert_eq!(resp.shard_id, 3);
    assert_eq!(resp.rows_msgpack, vec![row]);
    assert!(resp.truncated_before_horizon);
    assert_eq!(resp.read_vshards, stub_vshards(3));
}

#[tokio::test]
async fn handle_maint_returns_the_executor_count() {
    let executor: Arc<dyn ArrayLocalExecutor> = Arc::new(StubExecutor {
        rows: vec![],
        bitmap: vec![],
        partials: vec![],
        truncated_before_horizon: false,
        affected: 1,
    });
    let req = super::super::wire::ArrayShardMaintReq {
        array_id_msgpack: vec![],
        op: super::super::wire::ArrayShardMaintOp::Compact {
            audit_retain_ms: Some(60_000),
        },
    };
    let payload = zerompk::to_msgpack_vec(&req).unwrap();
    let resp_bytes = handle_array_shard_rpc(
        super::super::opcodes::ARRAY_SHARD_MAINT_REQ,
        5,
        &payload,
        &executor,
    )
    .await
    .expect("maint handler should succeed");
    let resp: super::super::wire::ArrayShardMaintResp =
        zerompk::from_msgpack(&resp_bytes).expect("response should deserialise");
    assert_eq!((resp.shard_id, resp.affected), (5, 1));
}

#[tokio::test]
async fn handle_slice_returns_executor_rows() {
    let row = b"row-data".to_vec();
    let executor: Arc<dyn ArrayLocalExecutor> = Arc::new(StubExecutor {
        rows: vec![row.clone(), row.clone()],
        bitmap: vec![],
        partials: vec![],
        truncated_before_horizon: false,
        affected: 0,
    });
    let payload = make_slice_req_bytes();
    let resp_bytes = handle_array_shard_rpc(ARRAY_SHARD_SLICE_REQ, 0, &payload, &executor)
        .await
        .expect("slice handler should succeed");

    let resp: ArrayShardSliceResp =
        zerompk::from_msgpack(&resp_bytes).expect("response should deserialise");
    assert_eq!(resp.rows_msgpack.len(), 2);
    assert_eq!(resp.rows_msgpack[0], row);
}

#[tokio::test]
async fn handle_slice_propagates_truncated_before_horizon() {
    // The Data Plane computes `truncated_before_horizon`; the handler must
    // forward it from the executor, not hardcode `false` — otherwise the
    // coordinator's OR-reduce always sees `false` and below-horizon
    // bitemporal reads silently report complete results.
    let executor: Arc<dyn ArrayLocalExecutor> = Arc::new(StubExecutor {
        rows: vec![],
        bitmap: vec![],
        partials: vec![],
        truncated_before_horizon: true,
        affected: 0,
    });
    let payload = make_slice_req_bytes();
    let resp_bytes = handle_array_shard_rpc(ARRAY_SHARD_SLICE_REQ, 0, &payload, &executor)
        .await
        .expect("slice handler should succeed");
    let resp: ArrayShardSliceResp =
        zerompk::from_msgpack(&resp_bytes).expect("response should deserialise");
    assert!(
        resp.truncated_before_horizon,
        "handler must forward the executor's below-horizon flag"
    );
}

/// A shard leg that matched no row still reports its vShard's version,
/// and the version survives the response's wire encoding.
#[tokio::test]
async fn an_empty_shard_read_reports_its_version_over_the_wire() {
    let executor: Arc<dyn ArrayLocalExecutor> = Arc::new(StubExecutor {
        rows: vec![],
        bitmap: vec![],
        partials: vec![],
        truncated_before_horizon: false,
        affected: 0,
    });
    let slice =
        handle_array_shard_rpc(ARRAY_SHARD_SLICE_REQ, 5, &make_slice_req_bytes(), &executor)
            .await
            .expect("slice handler should succeed");
    let slice: ArrayShardSliceResp =
        zerompk::from_msgpack(&slice).expect("response should deserialise");
    assert!(slice.rows_msgpack.is_empty());
    assert_eq!(slice.read_vshards, stub_vshards(5));

    let agg = handle_array_shard_rpc(ARRAY_SHARD_AGG_REQ, 5, &make_agg_req_bytes(), &executor)
        .await
        .expect("agg handler should succeed");
    let agg: ArrayShardAggResp = zerompk::from_msgpack(&agg).expect("response should deserialise");
    assert_eq!(agg.read_vshards, stub_vshards(5));
}

#[tokio::test]
async fn handle_agg_propagates_truncated_before_horizon() {
    let executor: Arc<dyn ArrayLocalExecutor> = Arc::new(StubExecutor {
        rows: vec![],
        bitmap: vec![],
        partials: vec![],
        truncated_before_horizon: true,
        affected: 0,
    });
    let payload = make_agg_req_bytes();
    let resp_bytes = handle_array_shard_rpc(ARRAY_SHARD_AGG_REQ, 0, &payload, &executor)
        .await
        .expect("agg handler should succeed");
    let resp: ArrayShardAggResp =
        zerompk::from_msgpack(&resp_bytes).expect("response should deserialise");
    assert!(
        resp.truncated_before_horizon,
        "handler must forward the executor's below-horizon flag"
    );
}

#[tokio::test]
async fn handle_surrogate_bitmap_returns_executor_bitmap() {
    let bitmap = vec![0xDE, 0xAD, 0xBE, 0xEF];
    let executor: Arc<dyn ArrayLocalExecutor> = Arc::new(StubExecutor {
        rows: vec![],
        bitmap: bitmap.clone(),
        partials: vec![],
        truncated_before_horizon: false,
        affected: 0,
    });
    let payload = make_bitmap_req_bytes();
    let resp_bytes =
        handle_array_shard_rpc(ARRAY_SHARD_SURROGATE_BITMAP_REQ, 1, &payload, &executor)
            .await
            .expect("bitmap handler should succeed");

    let resp: ArrayShardSurrogateBitmapResp =
        zerompk::from_msgpack(&resp_bytes).expect("response should deserialise");
    assert_eq!(resp.shard_id, 1);
    assert_eq!(resp.bitmap_msgpack, bitmap);
}

#[tokio::test]
async fn handle_agg_returns_executor_partials() {
    let partial = ArrayAggPartial::from_single(ArrayAggGroupKey::Scalar, 42.0);
    let executor: Arc<dyn ArrayLocalExecutor> = Arc::new(StubExecutor {
        rows: vec![],
        bitmap: vec![],
        partials: vec![partial.clone()],
        truncated_before_horizon: false,
        affected: 0,
    });
    let payload = make_agg_req_bytes();
    let resp_bytes = handle_array_shard_rpc(ARRAY_SHARD_AGG_REQ, 3, &payload, &executor)
        .await
        .expect("agg handler should succeed");

    let resp: ArrayShardAggResp =
        zerompk::from_msgpack(&resp_bytes).expect("response should deserialise");
    assert_eq!(resp.shard_id, 3);
    assert_eq!(resp.partials.len(), 1);
    assert_eq!(resp.partials[0].count, 1);
    assert!((resp.partials[0].sum.as_f64() - 42.0).abs() < f64::EPSILON);
}

fn slice_req_with_keys(slice_tile_keys: Vec<u64>) -> super::super::wire::ArrayShardSliceReq {
    super::super::wire::ArrayShardSliceReq {
        array_id_msgpack: vec![],
        slice_msgpack: vec![],
        attr_projection: vec![],
        limit: Some(10),
        cell_filter_msgpack: vec![],
        prefix_bits: 10,
        slice_tile_keys,
        shard_bucket: None,
        system_time: nodedb_types::SystemTimeScope::Current,
        valid_at_ms: None,
        txn_id: None,
        zone_msgpack: vec![],
        physical: false,
    }
}

#[test]
fn validate_slice_routing_rejects_a_shard_no_key_routes_to() {
    let key = 0x0040_0000_0000_0000u64;
    let owner = crate::distributed_array::array_vshard_for_tile(key, 10).unwrap();
    let other = (owner + 1) % crate::routing::VSHARD_COUNT;
    let err = super::validate_slice_routing(&slice_req_with_keys(vec![key]), other)
        .expect_err("a shard no key routes to should reject");
    assert!(
        matches!(
            err,
            crate::error::ClusterError::WrongOwner { vshard_id, .. } if vshard_id == other
        ),
        "expected WrongOwner for vshard {other}, got {err:?}"
    );
}

#[test]
fn validate_slice_routing_accepts_the_owner_of_a_key() {
    let key = 0x0040_0000_0000_0000u64;
    let owner = crate::distributed_array::array_vshard_for_tile(key, 10).unwrap();
    super::validate_slice_routing(&slice_req_with_keys(vec![key]), owner)
        .expect("the owning shard should accept");
}

#[tokio::test]
async fn handle_slice_with_a_zero_limit_is_not_truncated() {
    let executor: Arc<dyn ArrayLocalExecutor> = Arc::new(StubExecutor {
        rows: vec![],
        bitmap: vec![],
        partials: vec![],
        truncated_before_horizon: false,
        affected: 0,
    });
    let mut req = slice_req_with_keys(vec![]);
    req.prefix_bits = 0;
    req.limit = Some(0);
    let payload = zerompk::to_msgpack_vec(&req).unwrap();
    let resp_bytes = handle_array_shard_rpc(ARRAY_SHARD_SLICE_REQ, 0, &payload, &executor)
        .await
        .expect("slice handler should succeed");

    let resp: ArrayShardSliceResp =
        zerompk::from_msgpack(&resp_bytes).expect("response should deserialise");
    assert!(!resp.truncated);
}

#[tokio::test]
async fn handle_unknown_opcode_returns_codec_error() {
    let executor: Arc<dyn ArrayLocalExecutor> = Arc::new(StubExecutor {
        rows: vec![],
        bitmap: vec![],
        partials: vec![],
        truncated_before_horizon: false,
        affected: 0,
    });
    let err = handle_array_shard_rpc(0xFF, 0, &[], &executor)
        .await
        .expect_err("unknown opcode should fail");
    assert!(
        matches!(err, crate::error::ClusterError::Codec { .. }),
        "{err:?}"
    );
}
