// SPDX-License-Identifier: BUSL-1.1

//! The user-data write predicate: the writes a tenant's write marks count.
//!
//! RESTORE's staleness guard refuses an envelope older than the tenant's
//! newest user-data write. A write-class plan that installs schema state on a
//! replica changes no row. The node proposes it on its own, for example the
//! constraint reconcile loop on every boot. Counting it will refuse a restore
//! of a backup that already holds every row the tenant wrote.

use crate::bridge::envelope::PhysicalPlan;
use nodedb_physical::physical_plan::{CrdtOp, KvOp, KvResolvedMutation, MetaOp};

use super::plan_is_write::plan_is_write;

/// Whether `plan` writes a tenant's rows: a write-class plan that is not a
/// schema install.
pub fn plan_writes_user_data(plan: &PhysicalPlan) -> bool {
    plan_is_write(plan)
        && !installs_schema(plan)
        && !calvin_install_without_user_write(plan)
        && !reaps_only(plan)
}

/// A KV write that only reaps expired keys. The node proposes it on its own
/// when a TTL passes, and a backup that holds the key also holds its TTL, so
/// it changes nothing a restore of that backup will not change too.
fn reaps_only(plan: &PhysicalPlan) -> bool {
    matches!(
        plan,
        PhysicalPlan::Kv(KvOp::ResolvedWrite { mutations, .. })
            if !mutations.is_empty()
                && mutations
                    .iter()
                    .all(|mutation| matches!(mutation, KvResolvedMutation::Reap { .. }))
    )
}

/// The install of a Calvin slice that raises no write mark: a slice that
/// writes only derived rows or schema.
fn calvin_install_without_user_write(plan: &PhysicalPlan) -> bool {
    matches!(
        plan,
        PhysicalPlan::Meta(MetaOp::ApplyTransactionRedo {
            calvin: Some(install),
            ..
        }) if !install.user_write
    )
}

/// A write-class plan that installs or removes schema state on a replica and
/// changes no row.
fn installs_schema(plan: &PhysicalPlan) -> bool {
    matches!(
        plan,
        PhysicalPlan::Crdt(CrdtOp::SetConstraints { .. } | CrdtOp::DropConstraints { .. })
            | PhysicalPlan::Kv(
                KvOp::RegisterIndex { .. }
                    | KvOp::DropIndex { .. }
                    | KvOp::RegisterSortedIndex { .. }
                    | KvOp::DropSortedIndex { .. }
            )
    )
}

#[cfg(test)]
#[path = "user_data_write_tests.rs"]
mod tests;
