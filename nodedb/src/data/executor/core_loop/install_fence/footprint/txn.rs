// SPDX-License-Identifier: BUSL-1.1

//! Footprints of a transaction's staging, resolve and overlay drop.
//!
//! A staged write and a resolve read the base state of every collection
//! their plans write, and the transaction's overlay. Each also reads what
//! its plans read: a staged label set reads the tenant's graph. The
//! overlay drop releases the overlay, drops the empty columnar engines the
//! transaction created, and releases its timeseries resolve holds.
//!
//! None of these emits an event, so each orders by its keys alone. The
//! overlay key orders an overlay drop behind a waiting staged write of its
//! own transaction.

use nodedb_physical::physical_plan::{PhysicalPlan, written_collections};

use crate::types::TxnId;

use super::class::{Footprint, Scope};
use super::keys::KeySet;
use super::plan::plan_footprint;

/// The footprint of staging `plan` into the overlay of the request's
/// transaction.
pub(super) fn stage_write_footprint(plan: &PhysicalPlan, scope: &Scope) -> Footprint {
    staged(std::slice::from_ref(plan), scope.txn, scope)
}

/// The footprint of resolving transaction `txn`, whose buffered writes
/// are `plans`.
pub(super) fn resolve_footprint(txn: TxnId, plans: &[PhysicalPlan], scope: &Scope) -> Footprint {
    staged(plans, Some(txn), scope)
}

/// The footprint of dropping the overlay of transaction `txn`.
pub(super) fn drop_overlay_footprint(txn: TxnId, scope: &Scope) -> Footprint {
    scope
        .registry
        .overlay_collections(txn)
        .iter()
        .fold(KeySet::new(scope).txn_overlay(txn), |keys, (db, name)| {
            keys.named_in(*db, name)
        })
        .read()
}

/// A read of the collections `plans` write, of the overlay of `txn`, and
/// of everything each plan reads.
fn staged(plans: &[PhysicalPlan], txn: Option<TxnId>, scope: &Scope) -> Footprint {
    let base = written_collections(plans)
        .iter()
        .fold(KeySet::new(scope), |keys, collection| {
            keys.stored(collection)
        });
    let keys = match txn {
        Some(txn) => base.txn_overlay(txn),
        None => base,
    };
    plans.iter().fold(keys.read(), |footprint, plan| {
        footprint.join(as_read(plan_footprint(plan, scope)))
    })
}

/// `footprint` with its writes read: a staged plan emits no event.
fn as_read(footprint: Footprint) -> Footprint {
    match footprint {
        Footprint::Write { keys, .. } | Footprint::WriteAfterPark { keys, .. } => {
            Footprint::Keys(keys)
        }
        Footprint::Keys(_)
        | Footprint::WholeDatabase { .. }
        | Footprint::Core
        | Footprint::Ordered
        | Footprint::Background => footprint,
    }
}

#[cfg(test)]
#[path = "txn_tests.rs"]
mod tests;
