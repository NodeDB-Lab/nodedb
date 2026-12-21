// SPDX-License-Identifier: BUSL-1.1

//! The newest stored tile version of an array on one vShard.
//!
//! Every stored tile version carries its placement: the vShard whose write
//! stored it (`ArrayOp::Put::vshard_id`). A cell write and a read leg both
//! use the vShard the tile's key routes to. A core can host other vShards
//! too, and which ones depends on its core count. The placement keeps them
//! out, so every replica of the vShard answers alike.
//!
//! The placement is the record of the write, not a recomputed route. It
//! stays exact if an array's routing granularity changes.
//!
//! The placement travels in the replicated write and in its WAL record, so
//! every replica and every replay stores the same placement.

use nodedb_array::types::ArrayId;

use crate::types::VShardId;

use super::super::CoreLoop;

impl CoreLoop {
    /// The newest stored tile version, over the arrays `matches` accepts,
    /// of the tiles placed on `vshard`. An array with no catalog entry is
    /// mid-drop and counts nothing. `Err` when the array catalog does not
    /// read.
    pub(super) fn stored_array_tiles_newest(
        &self,
        vshard: VShardId,
        matches: impl Fn(&ArrayId) -> bool,
    ) -> crate::Result<Option<i64>> {
        let catalog = self
            .array_catalog
            .read()
            .map_err(|_| crate::Error::Internal {
                detail: "newest ordinal: array catalog lock poisoned".into(),
            })?;
        let placement = vshard.as_u32();
        let mut newest: Option<i64> = None;
        for id in self.array_engine.array_ids().filter(|id| matches(id)) {
            let Ok(store) = self.array_engine.store(id) else {
                continue;
            };
            // An array with no catalog entry is mid-drop: no read names it.
            if catalog.lookup_by_id(id).is_none() {
                continue;
            }
            newest = newest.max(store.newest_stored_tile_stamp_placed(placement));
        }
        Ok(newest)
    }
}

#[cfg(test)]
#[path = "array_tests.rs"]
mod tests;
