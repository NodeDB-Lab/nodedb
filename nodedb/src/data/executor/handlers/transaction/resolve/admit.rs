// SPDX-License-Identifier: BUSL-1.1

//! The plan check a Calvin stage runs before it stages a plan: refuse every
//! plan that transaction resolve refuses from the plan alone.
//!
//! A Calvin resolve runs after the global COMMIT verdict. A resolve that
//! refuses a plan then cannot abort the txn, so the scheduler halts its
//! vShard. The stage runs first and can refuse: its refusal is an abort vote,
//! and the verdict aborts the txn on every participant.
//!
//! The check calls the resolve's own refusal arms, so the two never
//! disagree. It reads only the plan. Every replica holds the same sequenced
//! plan bytes, so every replica reaches the same verdict.

use std::collections::{BTreeMap, BTreeSet};

use nodedb_physical::physical_plan::PhysicalPlan;

use super::classify::{classify_columnar_op, classify_document_op, classify_kv_op};
use super::{array, crdt, graph, timeseries, vector};

/// Refuse `plan` when transaction resolve refuses it from the plan alone.
///
/// Every refusal arm of the resolve plan walk (`resolve_txn_ops`) is checked
/// here. A refusal that depends on the staged overlay is an invariant break
/// of the stage, never a property of the plan, and is not checked.
pub(in crate::data::executor) fn check_calvin_resolvable(plan: &PhysicalPlan) -> crate::Result<()> {
    match plan {
        PhysicalPlan::Kv(op) => classify_kv_op(op, &mut BTreeSet::new()),
        PhysicalPlan::Document(op) => classify_document_op(op, &mut BTreeSet::new()),
        PhysicalPlan::Graph(op) => {
            graph::classify_graph_op(op, &mut BTreeSet::new(), &mut BTreeMap::new())
        }
        PhysicalPlan::Columnar(op) => classify_columnar_op(op, &mut BTreeMap::new()),
        PhysicalPlan::Crdt(op) => crdt::refuse_crdt_op(op),
        PhysicalPlan::Vector(op) => vector::refuse_vector_op(op),
        PhysicalPlan::Array(op) => array::refuse_array_op(op),
        PhysicalPlan::Timeseries(op) => timeseries::refuse_timeseries_op(op),
        // Plan-driven families with no refusal arm, and the read-only ones.
        PhysicalPlan::Text(_)
        | PhysicalPlan::Spatial(_)
        | PhysicalPlan::Query(_)
        | PhysicalPlan::Meta(_) => Ok(()),
        PhysicalPlan::ClusterArray(_) | PhysicalPlan::ClusterEvent(_) => {
            Err(control_plane_only_op())
        }
    }
}

/// The refusal of a coordinator-only op, which is never legal on the Data
/// Plane.
pub(super) fn control_plane_only_op() -> crate::Error {
    crate::Error::Internal {
        detail: "Control-Plane-only op reached Data Plane transaction resolve".to_string(),
    }
}

#[cfg(test)]
#[path = "admit_tests.rs"]
mod tests;
