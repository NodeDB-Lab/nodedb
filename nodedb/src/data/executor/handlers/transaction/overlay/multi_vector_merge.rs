// SPDX-License-Identifier: BUSL-1.1

//! The multi-vector documents a transaction's staged writes hide from a
//! multi-vector score search inside the block.
//!
//! A committed delete, update or truncate of a row ends the multi-vector
//! document bound to the row's surrogate. Inside the block those writes are
//! staged, so the search hides the documents they will end: a staged
//! delete's, a staged put's over a stored row, and every document after a
//! staged truncate. A staged put of a new row ends nothing.

use std::collections::HashSet;

use nodedb_types::{StorageKey, Surrogate};

use crate::data::executor::core_loop::CoreLoop;
use crate::data::executor::handlers::transaction::overlay::Staged;
use crate::types::{DatabaseId, TenantId, TxnId};

/// The documents a transaction's staged writes hide.
#[derive(Debug, Default, PartialEq, Eq)]
pub(in crate::data::executor) struct MultiVectorHides {
    /// A staged truncate hides every document.
    pub all: bool,
    /// The row surrogates whose documents a staged row write hides.
    pub rows: HashSet<Surrogate>,
}

impl MultiVectorHides {
    /// Whether the document of `surrogate` stays visible.
    pub(in crate::data::executor) fn keeps(&self, surrogate: Surrogate) -> bool {
        !self.all && !self.rows.contains(&surrogate)
    }
}

impl CoreLoop {
    /// The multi-vector documents of `collection` that `txn_id`'s staged
    /// writes hide. A staged put hides its row's document when the row is
    /// stored: the put replaces it at COMMIT.
    pub(in crate::data::executor) fn staged_multi_vector_hides(
        &self,
        txn_id: TxnId,
        database_id: DatabaseId,
        tid: TenantId,
        collection: &str,
    ) -> crate::Result<MultiVectorHides> {
        let coll_key = (database_id, tid, collection.to_string());
        // Read-your-own-writes refreshes the lease (see the reaper).
        self.touch_overlay(txn_id);
        let mut hides = MultiVectorHides::default();
        let Some(overlay) = self.txn_overlays.get(&txn_id) else {
            return Ok(hides);
        };
        hides.all = overlay.is_truncated(&coll_key);
        for item in overlay.iter_for_collection(&coll_key) {
            let (surrogate, staged) = item?;
            let surrogate = Surrogate::new(surrogate);
            let hidden = match &*staged {
                Staged::Tombstone => true,
                Staged::Put(_) => self
                    .sparse
                    .versioned_get_current(
                        database_id.as_u64(),
                        tid.as_u64(),
                        collection,
                        &StorageKey::for_surrogate(surrogate),
                    )?
                    .is_some(),
            };
            if hidden {
                hides.rows.insert(surrogate);
            }
        }
        Ok(hides)
    }
}

#[cfg(test)]
#[path = "multi_vector_merge_tests.rs"]
mod tests;
