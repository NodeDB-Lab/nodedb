// SPDX-License-Identifier: BUSL-1.1

//! Read-path coordinator for distributed array operations.
//!
//! [`ArrayCoordinator`] drives fan-out reads (`coord_slice`, `coord_agg`,
//! `coord_surrogate_bitmap_scan`) to the vShards that own a tile the slice
//! predicate covers.

use std::sync::Arc;

use crate::circuit_breaker::CircuitBreaker;
use crate::error::{ClusterError, Result};

use super::super::merge::{
    ArrayAggPartial, any_truncated_before_horizon_agg, merge_read_vshards, merge_slice_rows,
    merge_slice_rows_sorted, reduce_agg_partials,
};
use super::super::routing::shard_bucket_for_vshard;
use super::super::rpc::ShardRpcDispatch;
use super::super::scatter::{
    ArrayCoordError, FanOutParams, FanOutPartitionedParams, fan_out, fan_out_partitioned,
};
use super::super::wire::{
    ArrayShardAggReq, ArrayShardAggResp, ArrayShardSliceReq, ArrayShardSliceResp,
    ArrayShardSurrogateBitmapReq, ArrayShardSurrogateBitmapResp,
};

/// Parameters common to read-path coordinator entry points (broadcast fan-out).
pub struct ArrayCoordParams {
    pub source_node: u64,
    /// Pre-computed target shard IDs (overlapping shards for reads).
    pub shard_ids: Vec<u32>,
    /// Per-shard RPC timeout in milliseconds.
    pub timeout_ms: u64,
    /// Routing granularity (1–16). 0 skips shard-side routing validation
    /// and the per-shard bucket filter.
    pub prefix_bits: u8,
    /// Tile keys this read covers, at least one per bucket. Forwarded to
    /// each shard so it checks that it still owns one. Empty means
    /// unbounded, and the shard skips routing validation.
    pub slice_tile_keys: Vec<u64>,
}

/// Result of a coordinated slice fan-out.
///
/// Carries the merged shard rows together with the OR-reduced
/// `truncated_before_horizon` flag so the upstream caller can surface a
/// below-horizon warning to the client. Mirrors the single-node
/// `ArraySliceResponse` shape so downstream encoding is symmetric.
#[derive(Debug, Clone, Default)]
pub struct CoordSliceResult {
    pub rows: Vec<Vec<u8>>,
    pub truncated_before_horizon: bool,
    /// The vShards every shard leg read.
    pub read_vshards: Vec<u32>,
}

/// Result of a coordinated aggregate fan-out.
///
/// Carries the merged per-group partials together with the OR-reduced
/// `truncated_before_horizon` flag, mirroring [`CoordSliceResult`]. Dropping
/// the flag here would let a below-horizon bitemporal aggregate report
/// complete results — the same silent-partial-success bug the slice path
/// avoids.
#[derive(Debug, Clone, Default)]
pub struct CoordAggResult {
    pub partials: Vec<ArrayAggPartial>,
    pub truncated_before_horizon: bool,
    /// The vShards every shard leg read.
    pub read_vshards: Vec<u32>,
}

/// The bucket filter for a read sent to vShard `shard_id`. `None` when
/// `prefix_bits` is 0, which reads every tile.
pub(super) fn shard_bucket(
    shard_id: u32,
    prefix_bits: u8,
) -> Result<Option<nodedb_types::ShardBucket>> {
    if prefix_bits == 0 {
        return Ok(None);
    }
    shard_bucket_for_vshard(shard_id, prefix_bits).map(Some)
}

/// Coordinator for distributed array read operations.
pub struct ArrayCoordinator {
    pub(super) params: ArrayCoordParams,
    pub(super) dispatch: Arc<dyn ShardRpcDispatch>,
    pub(super) circuit_breaker: Arc<CircuitBreaker>,
}

impl ArrayCoordinator {
    pub fn new(
        params: ArrayCoordParams,
        dispatch: Arc<dyn ShardRpcDispatch>,
        circuit_breaker: Arc<CircuitBreaker>,
    ) -> Self {
        Self {
            params,
            dispatch,
            circuit_breaker,
        }
    }

    /// Construct an `ArrayCoordinator` whose target shards own the tiles a
    /// slice predicate covers.
    ///
    /// `slice_tile_keys` — tile keys computed by the planner from the
    /// `Slice` predicate. Pass an empty slice for an unbounded scan.
    /// `prefix_bits` — the array's routing granularity from the catalog entry.
    /// `total_shards` — the number of active vShards in the cluster.
    pub fn for_slice(
        source_node: u64,
        timeout_ms: u64,
        slice_tile_keys: &[u64],
        prefix_bits: u8,
        total_shards: u32,
        dispatch: Arc<dyn ShardRpcDispatch>,
        circuit_breaker: Arc<CircuitBreaker>,
    ) -> crate::error::Result<Self> {
        let shard_ids = super::super::routing::array_vshards_for_slice(
            slice_tile_keys,
            prefix_bits,
            total_shards,
        )?;
        Ok(Self {
            params: ArrayCoordParams {
                source_node,
                shard_ids,
                timeout_ms,
                prefix_bits,
                slice_tile_keys: slice_tile_keys.to_vec(),
            },
            dispatch,
            circuit_breaker,
        })
    }

    /// Fan out a coord-range slice to all target shards and merge the rows.
    ///
    /// Each shard receives the full slice request with the caller-supplied
    /// `limit` pushed down so shards can stop scanning early. The coordinator
    /// stamps a per-shard `shard_bucket`, so each shard returns only cells
    /// whose tile key routes to it. vShards that share one Data Plane then
    /// return no duplicate rows. The coordinator applies the same `limit` as a final
    /// cut-off on the merged result.
    ///
    /// When `system_time` is `AllVersions`, the coordinator merge-sorts rows
    /// from all shards by `ArrayCell::system_time` ascending (k-way merge via
    /// `merge_slice_rows_sorted`) before applying the limit, to preserve global
    /// audit ordering. For `Current`/`AsOf`, rows are concatenated in arrival
    /// order (existing behavior).
    ///
    /// Returns merged rows plus the OR-reduced `truncated_before_horizon`
    /// flag across all shards. If any shard fails the entire operation
    /// returns `Err` — partial results are not silently dropped.
    pub async fn coord_slice(
        &self,
        req: ArrayShardSliceReq,
        coordinator_limit: Option<u32>,
        system_time: nodedb_types::SystemTimeScope,
    ) -> std::result::Result<CoordSliceResult, ArrayCoordError> {
        let prefix_bits = self.params.prefix_bits;
        let per_shard: Vec<(u32, Vec<u8>)> = self
            .params
            .shard_ids
            .iter()
            .map(|&shard_id| {
                let per_shard_req = ArrayShardSliceReq {
                    prefix_bits,
                    slice_tile_keys: self.params.slice_tile_keys.clone(),
                    shard_bucket: shard_bucket(shard_id, prefix_bits)?,
                    ..req.clone()
                };
                let bytes =
                    zerompk::to_msgpack_vec(&per_shard_req).map_err(|e| ClusterError::Codec {
                        detail: format!("ArrayShardSliceReq serialise: {e}"),
                    })?;
                Ok((shard_id, bytes))
            })
            .collect::<Result<Vec<_>>>()?;

        let fo_params = FanOutPartitionedParams {
            source_node: self.params.source_node,
            timeout_ms: self.params.timeout_ms,
        };
        let raw = fan_out_partitioned(
            &fo_params,
            super::super::opcodes::ARRAY_SHARD_SLICE_REQ,
            &per_shard,
            &self.dispatch,
            &self.circuit_breaker,
        )
        .await?;
        let resps = decode_resps::<ArrayShardSliceResp>(&raw)?;
        let truncated_before_horizon =
            super::super::merge::any_truncated_before_horizon_slice(&resps);
        let rows = if system_time.is_all_versions() {
            // Audit-log: merge-sort by ArrayCell::system_time ascending across
            // shards to preserve global ordering, then truncate to limit.
            merge_slice_rows_sorted(&resps, coordinator_limit)?
        } else {
            merge_slice_rows(&resps, coordinator_limit)
        };
        Ok(CoordSliceResult {
            rows,
            truncated_before_horizon,
            read_vshards: merge_read_vshards(resps.iter().map(|r| r.read_vshards.as_slice())),
        })
    }

    /// Fan out an aggregate request and reduce partial aggregates from all shards.
    ///
    /// Each shard receives its own `shard_bucket` and counts only cells whose
    /// tile key routes to it. vShards that share one Data Plane executor then
    /// count no cell twice.
    pub async fn coord_agg(
        &self,
        req: ArrayShardAggReq,
    ) -> std::result::Result<CoordAggResult, ArrayCoordError> {
        let prefix_bits = self.params.prefix_bits;
        let per_shard: Vec<(u32, Vec<u8>)> = self
            .params
            .shard_ids
            .iter()
            .map(|&shard_id| {
                let per_shard_req = ArrayShardAggReq {
                    shard_bucket: shard_bucket(shard_id, prefix_bits)?,
                    ..req.clone()
                };
                let bytes =
                    zerompk::to_msgpack_vec(&per_shard_req).map_err(|e| ClusterError::Codec {
                        detail: format!("ArrayShardAggReq serialise: {e}"),
                    })?;
                Ok((shard_id, bytes))
            })
            .collect::<Result<Vec<_>>>()?;

        let fo_params = FanOutPartitionedParams {
            source_node: self.params.source_node,
            timeout_ms: self.params.timeout_ms,
        };
        let raw = fan_out_partitioned(
            &fo_params,
            super::super::opcodes::ARRAY_SHARD_AGG_REQ,
            &per_shard,
            &self.dispatch,
            &self.circuit_breaker,
        )
        .await?;
        let resps = decode_resps::<ArrayShardAggResp>(&raw)?;
        Ok(CoordAggResult {
            partials: reduce_agg_partials(&resps),
            truncated_before_horizon: any_truncated_before_horizon_agg(&resps),
            read_vshards: merge_read_vshards(resps.iter().map(|r| r.read_vshards.as_slice())),
        })
    }

    /// Fan out a surrogate bitmap scan, collect per-shard bitmap bytes, and
    /// union all bitmaps on the coordinator.
    ///
    /// Returns the zerompk-encoded union `SurrogateBitmap` covering all shards.
    pub async fn coord_surrogate_bitmap_scan(
        &self,
        req: ArrayShardSurrogateBitmapReq,
    ) -> std::result::Result<Vec<ArrayShardSurrogateBitmapResp>, ArrayCoordError> {
        let req_bytes = zerompk::to_msgpack_vec(&req).map_err(|e| ClusterError::Codec {
            detail: format!("ArrayShardSurrogateBitmapReq serialise: {e}"),
        })?;
        let raw = fan_out(
            &self.fan_out_params(),
            super::super::opcodes::ARRAY_SHARD_SURROGATE_BITMAP_REQ,
            &req_bytes,
            &self.dispatch,
            &self.circuit_breaker,
        )
        .await?;
        Ok(decode_resps::<ArrayShardSurrogateBitmapResp>(&raw)?)
    }

    pub(super) fn fan_out_params(&self) -> FanOutParams {
        FanOutParams {
            shard_ids: self.params.shard_ids.clone(),
            timeout_ms: self.params.timeout_ms,
            source_node: self.params.source_node,
        }
    }
}

/// Deserialise a slice of raw `(shard_id, bytes)` pairs into typed responses.
pub(super) fn decode_resps<T>(raw: &[(u32, Vec<u8>)]) -> Result<Vec<T>>
where
    T: for<'a> zerompk::FromMessagePack<'a>,
{
    raw.iter()
        .map(|(_, bytes)| {
            zerompk::from_msgpack(bytes).map_err(|e| ClusterError::Codec {
                detail: format!("array response deserialise: {e}"),
            })
        })
        .collect()
}

#[cfg(test)]
#[path = "read_tests.rs"]
mod tests;
