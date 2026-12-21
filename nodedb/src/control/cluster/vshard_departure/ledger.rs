// SPDX-License-Identifier: BUSL-1.1

//! Bring the residency rows in line with the vShards resident here.
//!
//! - A resident vShard with no row gets a hosted row.
//! - A resident vShard with a departed row is hosted again: its pending
//!   purge is cancelled. Its group owes a snapshot install here since it
//!   left, so the data it lost comes back from that install.
//! - A hosted row whose vShard is not resident departs: its purge is owed.

use std::collections::BTreeMap;

use crate::control::security::catalog::vshard_residency::{ResidencyChange, VShardResidency};

use super::resident::ResidencyView;

/// The row changes one reconcile makes.
#[derive(Debug, Default, Clone, PartialEq, Eq)]
pub struct LedgerPlan {
    pub changes: Vec<ResidencyChange>,
    /// vShards whose hosted row departs.
    pub departed: Vec<u32>,
    /// vShards whose departed row is hosted again.
    pub rehosted: Vec<u32>,
}

/// The changes that bring `rows` in line with `residency`.
pub fn reconcile(rows: &BTreeMap<u32, VShardResidency>, residency: &ResidencyView) -> LedgerPlan {
    let mut plan = LedgerPlan::default();
    for &vshard_id in &residency.resident {
        match rows.get(&vshard_id) {
            None => plan
                .changes
                .push((vshard_id, Some(VShardResidency::HOSTED))),
            Some(row) if row.departed => {
                plan.changes
                    .push((vshard_id, Some(VShardResidency::HOSTED)));
                plan.rehosted.push(vshard_id);
            }
            Some(_) => {}
        }
    }
    for (&vshard_id, row) in rows {
        if !row.departed && !residency.holds(vshard_id) {
            plan.changes
                .push((vshard_id, Some(VShardResidency::DEPARTED)));
            plan.departed.push(vshard_id);
        }
    }
    plan
}

#[cfg(test)]
#[path = "ledger_tests.rs"]
mod tests;
