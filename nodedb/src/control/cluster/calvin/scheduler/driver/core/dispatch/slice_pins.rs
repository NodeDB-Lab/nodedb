// SPDX-License-Identifier: BUSL-1.1

//! The config pins one vShard's slice of a Calvin transaction carries.
//!
//! The submitter pins the whole transaction's configs on its class. A slice
//! keeps the pins of the collections its local plans write or fold into,
//! and the CRS set. A balance delta's target is among them: its resolve
//! writes the target row. The filter reads only the class and the slice's
//! plans, so every replica derives the same pins.

use std::collections::{BTreeMap, BTreeSet};
use std::sync::Arc;

use nodedb_cluster::calvin::types::TxClass;
use nodedb_physical::physical_plan::{
    PhysicalPlan, RedoPins, RedoSumTargets, pin_required_collections, written_collections,
};
use nodedb_types::QualifiedCollection;

use crate::control::planner::calvin::submit::config_pins::decode_config_pins;
use crate::control::wal_replication::transaction_redo::sum_targets::extend_redo_sum_targets;

/// Incremental pin collector used by both inline slices and streamed multi-part
/// slices without buffering the full `Vec<PhysicalPlan>`.
#[derive(Default)]
pub(in crate::control::cluster::calvin::scheduler::driver) struct PinAccumulator {
    has_plans: bool,
    required: BTreeSet<String>,
    named: BTreeSet<String>,
    sum_by_collection: BTreeMap<String, RedoSumTargets>,
}

impl PinAccumulator {
    /// Observe one local plan (or slice batch) into the accumulated pin needs.
    pub(in crate::control::cluster::calvin::scheduler::driver) fn observe_batch(
        &mut self,
        plans: &[PhysicalPlan],
    ) {
        if !plans.is_empty() {
            self.has_plans = true;
        }
        self.required.extend(pin_required_collections(plans));
        self.named.extend(written_collections(plans));
        extend_redo_sum_targets(&mut self.sum_by_collection, plans);
    }

    /// Filter `tx_class`'s pins to the observed collections and verify every
    /// required pin is present.
    pub(in crate::control::cluster::calvin::scheduler::driver) fn finish(
        mut self,
        tx_class: &TxClass,
    ) -> crate::Result<Arc<RedoPins>> {
        let class_pins = decode_config_pins(tx_class)?;
        if !self.has_plans {
            return Ok(Arc::new(RedoPins {
                configs: Vec::new(),
                crs: class_pins.crs,
            }));
        }
        if !class_pins.pinned() {
            return Err(crate::Error::Internal {
                detail: "a Calvin write slice belongs to a class that carries no config pins; \
                         every submit pins its class, so the slice is refused"
                    .into(),
            });
        }
        for target in self
            .sum_by_collection
            .values()
            .flat_map(|targets| &targets.resolved)
        {
            self.required.insert(
                QualifiedCollection::new(tx_class.database_id, &target.target_collection)
                    .as_str()
                    .to_owned(),
            );
        }
        if let Some(missing) = self.required.iter().find(|name| {
            class_pins
                .config_named(tx_class.database_id, tx_class.tenant_id, name)
                .is_none()
        }) {
            return Err(crate::Error::Internal {
                detail: format!(
                    "a Calvin write slice writes {missing}, but its class carries no config pin \
                     of it; the slice is refused"
                ),
            });
        }
        let mut named = self.required;
        named.extend(self.named);
        let configs = class_pins
            .configs
            .into_iter()
            .filter(|pin| named.contains(&pin.key.collection))
            .collect();
        Ok(Arc::new(RedoPins {
            configs,
            crs: class_pins.crs,
        }))
    }
}

/// The pins of the slice whose local plans are `plans`, from `tx_class`.
///
/// A slice with no local plan writes nothing, so it keeps only the CRS pin.
/// A write slice is malformed when its class carries no pins, or lacks a
/// pin the slice's install requires: every submit pins every one. `Err`
/// refuses it, and every replica refuses it alike.
pub(in crate::control::cluster::calvin::scheduler::driver) fn slice_pins(
    tx_class: &TxClass,
    plans: &[PhysicalPlan],
) -> crate::Result<Arc<RedoPins>> {
    let mut acc = PinAccumulator::default();
    acc.observe_batch(plans);
    acc.finish(tx_class)
}

#[cfg(test)]
#[path = "slice_pins_tests.rs"]
mod tests;
