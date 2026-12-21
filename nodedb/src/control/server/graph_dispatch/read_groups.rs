// SPDX-License-Identifier: BUSL-1.1

//! The data groups a graph plan reads on this node's cores.
//!
//! A graph edge lives on the key vShard of each endpoint, and a node document
//! lives on its collection's home vShard (`types/record_home.rs`). A plan's
//! read set follows from what it expands:
//!
//! - A one-hop lookup (`Neighbors`, `NeighborsMulti`, `TemporalNeighbors`)
//!   reads the edges of the nodes it names. Its set is the key vShard of each
//!   named node, plus the collection home for node documents and RLS checks.
//! - Every other graph read walks the local CSR from node to node. A MATCH
//!   continuation keeps expanding locally until a node has no local edges
//!   (`engine/graph/pattern/executor/overlay_expand.rs`). Hop, Path and
//!   Subgraph traverse to any depth. Algorithms, BSP supersteps and stats scan
//!   the whole partition. Such a plan can read any key vShard held here, so its
//!   set is every group this node replicates.
//! - A gathered algorithm (`AlgoStage::Gathered`) runs over the edges its plan
//!   carries and reads no group.
//!
//! Only groups this node replicates count. The local cores hold no rows of any
//! other group.

use nodedb_physical::physical_plan::{AlgoStage, GraphOp};
use nodedb_types::{CollectionKey, QualifiedCollection};

use crate::bridge::envelope::PhysicalPlan;
use crate::control::cluster::linearizable_read::{
    StatementDeadline, confirm_linearizable_read, groups_hosted_here, hosted_groups_of_vshards,
};
use crate::control::state::SharedState;
use crate::types::{DatabaseId, VShardId};

/// The groups `plan` reads when it runs on this node's cores.
pub fn graph_read_groups(
    state: &SharedState,
    database_id: DatabaseId,
    plan: &PhysicalPlan,
) -> crate::Result<Vec<u64>> {
    let PhysicalPlan::Graph(op) = plan else {
        return Ok(groups_hosted_here(state));
    };
    match op {
        GraphOp::Neighbors {
            collection,
            node_id,
            ..
        } => keyed_groups(
            state,
            database_id,
            collection.as_ref(),
            std::iter::once(node_id.as_str()),
        ),
        GraphOp::TemporalNeighbors {
            collection,
            node_id,
            ..
        } => keyed_groups(
            state,
            database_id,
            Some(collection),
            std::iter::once(node_id.as_str()),
        ),
        GraphOp::NeighborsMulti {
            collection,
            node_ids,
            ..
        } => keyed_groups(
            state,
            database_id,
            collection.as_ref(),
            node_ids.iter().map(String::as_str),
        ),
        // A presence read reads the documents on the vShard it names.
        GraphOp::NodePresenceRead { vshard, .. } => {
            hosted_groups_of_vshards(state, std::iter::once(*vshard))
        }
        // A gathered algorithm runs over edges the plan carries and reads no
        // group of this node.
        GraphOp::Algo {
            stage: AlgoStage::Gathered { .. },
            ..
        } => Ok(Vec::new()),
        _ => Ok(groups_hosted_here(state)),
    }
}

/// Confirm the groups `plan` reads on this node's cores, within the running
/// statement's budget.
pub async fn confirm_graph_read(
    state: &SharedState,
    database_id: DatabaseId,
    plan: &PhysicalPlan,
) -> crate::Result<()> {
    let groups = graph_read_groups(state, database_id, plan)?;
    confirm_linearizable_read(state, &groups, StatementDeadline::of_statement(state)).await
}

fn keyed_groups<'a>(
    state: &SharedState,
    database_id: DatabaseId,
    collection: Option<&QualifiedCollection>,
    node_keys: impl Iterator<Item = &'a str>,
) -> crate::Result<Vec<u64>> {
    let home = match collection {
        Some(collection) => Some(
            CollectionKey::from_qualified(database_id, collection)?
                .vshard()
                .as_u32(),
        ),
        None => None,
    };
    let key_vshards = node_keys.map(|key| VShardId::from_key(key.as_bytes()).as_u32());
    hosted_groups_of_vshards(state, home.into_iter().chain(key_vshards))
}

#[cfg(test)]
#[path = "read_groups_tests.rs"]
mod tests;
