// SPDX-License-Identifier: BUSL-1.1

//! Where a materialized-sum TARGET collection lives relative to its SOURCE.
//!
//! A collection homes to one vShard, so a binding's source and target are
//! generally served by DIFFERENT cores — co-residency is the exception, not the
//! rule. Two decisions hang off that fact and they must never disagree:
//!
//! * the **Control Plane** decides, at plan time, whether the balance write can
//!   ride the source write's own task or needs a task of its own homed on the
//!   target's vShard;
//! * the **Data Plane** decides, inside the source write's transaction, whether
//!   to apply the delta itself or leave it to that separate task.
//!
//! If those two answered differently the balance would be applied twice or not
//! at all, so the answer is one pure function of `(database, source, target)`
//! that both planes call. It reads no catalog and touches no storage, which is
//! also what lets the Data Plane use it without holding Control-Plane state.

use nodedb_types::CollectionKey;

use crate::types::{DatabaseId, VShardId};

/// The vShard a materialized-sum target collection homes to.
///
/// `target_collection` is the bare CATALOG name carried on the binding. It
/// forms the same [`CollectionKey`] the target's own writes route by.
pub fn sum_target_vshard(database_id: DatabaseId, target_collection: &str) -> VShardId {
    CollectionKey::from_bare(database_id, target_collection).vshard()
}

/// Whether the balance write may ride the source write's transaction.
///
/// `source` is the source collection's key, de-qualified from the name on the
/// plan by the caller. The target shares the source's database. `true` means
/// one core owns both rows and the derived write is atomic for free. `false`
/// means the balance needs its own task on the target's vShard, dual-homed
/// with the source through Calvin.
pub fn sum_target_is_co_resident(source: CollectionKey<'_>, target_collection: &str) -> bool {
    source.vshard() == sum_target_vshard(source.database_id(), target_collection)
}

#[cfg(test)]
#[path = "materialized_sum_homing_tests.rs"]
mod tests;
