// SPDX-License-Identifier: BUSL-1.1

//! The single `ArrayLocalExecutor` trait impl for [`DataPlaneArrayExecutor`].
//!
//! Rust requires every method of a trait impl to live in one block, so this
//! block delegates each method to its concern-split inherent handler.

use async_trait::async_trait;
use nodedb_cluster::distributed_array::wire::{
    ArrayShardAggReq, ArrayShardElementwiseReq, ArrayShardMaintReq, ArrayShardSurrogateBitmapReq,
};
use nodedb_cluster::distributed_array::{
    ArrayAggExec, ArrayElementwiseExec, ArrayLocalExecutor, ArraySliceExec,
};
use nodedb_cluster::error::Result;

use super::executor::DataPlaneArrayExecutor;

#[async_trait]
impl ArrayLocalExecutor for DataPlaneArrayExecutor {
    async fn exec_slice(
        &self,
        local_vshard_id: u32,
        req: &nodedb_cluster::distributed_array::wire::ArrayShardSliceReq,
    ) -> Result<ArraySliceExec> {
        self.slice(local_vshard_id, req).await
    }

    async fn exec_agg(&self, local_vshard_id: u32, req: &ArrayShardAggReq) -> Result<ArrayAggExec> {
        self.agg(local_vshard_id, req).await
    }

    async fn exec_elementwise(
        &self,
        local_vshard_id: u32,
        req: &ArrayShardElementwiseReq,
    ) -> Result<ArrayElementwiseExec> {
        self.elementwise(local_vshard_id, req).await
    }

    async fn exec_maint(&self, local_vshard_id: u32, req: &ArrayShardMaintReq) -> Result<u64> {
        self.maint(local_vshard_id, req).await
    }

    async fn exec_surrogate_bitmap_scan(
        &self,
        local_vshard_id: u32,
        req: &ArrayShardSurrogateBitmapReq,
    ) -> Result<Vec<u8>> {
        self.surrogate_bitmap_scan(local_vshard_id, req).await
    }
}
