// SPDX-License-Identifier: BUSL-1.1

pub mod agg_number;
pub mod coordinator;
pub mod group_key;
pub mod handler;
pub mod local_executor;
pub mod merge;
pub mod opcodes;
pub mod partition;
pub mod routing;
pub mod rpc;
pub mod scatter;
pub mod wire;

pub use agg_number::ArrayAggNumber;
pub use coordinator::{ArrayCoordinator, CoordAggResult, CoordElementwiseResult, CoordSliceResult};
pub use group_key::ArrayAggGroupKey;
pub use handler::handle_array_shard_rpc;
pub use local_executor::{ArrayAggExec, ArrayElementwiseExec, ArrayLocalExecutor, ArraySliceExec};
pub use merge::{
    ArrayAggPartial, any_truncated_before_horizon_agg, any_truncated_before_horizon_slice,
    merge_slice_rows, reduce_agg_partials,
};
pub use routing::{array_vshard_for_tile, array_vshards_for_slice};
pub use rpc::ShardRpcDispatch;
pub use wire::{
    ArrayShardAggReq, ArrayShardAggResp, ArrayShardElementwiseReq, ArrayShardElementwiseResp,
    ArrayShardMaintOp, ArrayShardMaintReq, ArrayShardMaintResp, ArrayShardSliceReq,
    ArrayShardSliceResp, ArrayShardSurrogateBitmapReq, ArrayShardSurrogateBitmapResp,
};
