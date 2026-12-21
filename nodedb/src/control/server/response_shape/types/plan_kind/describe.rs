// SPDX-License-Identifier: BUSL-1.1

//! `describe_plan`: the one entry point that maps a `PhysicalPlan` to the
//! response shape it produces. Each engine's `*Op` enum is classified in its
//! own file, exhaustively, so a new op is a compile error until it decides.

use crate::bridge::envelope::PhysicalPlan;

use super::array::{describe_array, describe_cluster_array};
use super::columnar_family::{
    describe_columnar, describe_spatial, describe_timeseries, returning_verb_columnar,
    returning_verb_timeseries,
};
use super::crdt::{describe_crdt, returning_verb_crdt};
use super::document::{describe_document, returning_verb_document};
use super::graph::describe_graph;
use super::kind::PlanKind;
use super::kv::{describe_kv, returning_verb_kv};
use super::query::{describe_query, returning_verb_query};
use super::search::{describe_text, describe_vector, returning_verb_vector};

pub fn describe_plan(plan: &PhysicalPlan) -> PlanKind {
    match plan {
        PhysicalPlan::Document(op) => describe_document(op),
        PhysicalPlan::Kv(op) => describe_kv(op),
        PhysicalPlan::Crdt(op) => describe_crdt(op),
        PhysicalPlan::Graph(op) => describe_graph(op),
        PhysicalPlan::Vector(op) => describe_vector(op),
        PhysicalPlan::Text(op) => describe_text(op),
        PhysicalPlan::Columnar(op) => describe_columnar(op),
        PhysicalPlan::Timeseries(op) => describe_timeseries(op),
        PhysicalPlan::Spatial(op) => describe_spatial(op),
        PhysicalPlan::Array(op) => describe_array(op),
        PhysicalPlan::ClusterArray(op) => describe_cluster_array(op),
        PhysicalPlan::Query(op) => describe_query(op),

        // Control-plane catalog, session and cluster ops. No `MetaOp` is a
        // client DML: none reports a row count, each answers its own caller.
        PhysicalPlan::Meta(_)
        // Event-plane forwarding, answered by its own dispatcher.
        | PhysicalPlan::ClusterEvent(_) => PlanKind::Execution,
    }
}

/// Return the DML command verb for a `RETURNING` plan (`"INSERT"`, `"UPDATE"`,
/// `"DELETE"`, `"MERGE"`, or `"UPSERT"`), or `None` for non-returning plans.
pub fn returning_command_verb(plan: &PhysicalPlan) -> Option<&'static str> {
    match plan {
        PhysicalPlan::Document(op) => returning_verb_document(op),
        PhysicalPlan::Kv(op) => returning_verb_kv(op),
        PhysicalPlan::Crdt(op) => returning_verb_crdt(op),
        PhysicalPlan::Columnar(op) => returning_verb_columnar(op),
        PhysicalPlan::Timeseries(op) => returning_verb_timeseries(op),
        PhysicalPlan::Vector(op) => returning_verb_vector(op),
        PhysicalPlan::Query(op) => returning_verb_query(op),
        PhysicalPlan::Graph(_)
        | PhysicalPlan::Text(_)
        | PhysicalPlan::Spatial(_)
        | PhysicalPlan::Array(_)
        | PhysicalPlan::ClusterArray(_)
        | PhysicalPlan::Meta(_)
        | PhysicalPlan::ClusterEvent(_) => None,
    }
}

/// Return the DML command verb across a statement's plans if any plan carries
/// `RETURNING`.
pub fn returning_command_verb_for_plans<'a>(
    plans: impl IntoIterator<Item = &'a PhysicalPlan>,
) -> Option<&'static str> {
    plans.into_iter().find_map(returning_command_verb)
}

#[cfg(test)]
#[path = "describe_tests.rs"]
mod tests;
