// SPDX-License-Identifier: BUSL-1.1

//! RLS resolution for graph-overlay operations.
//!
//! No graph read carries a row-filter slot: traversal returns topology,
//! algorithms return per-node scalars, pattern match returns bindings, RAG
//! fusion returns fused rows. Each refuses while a read policy restricts
//! the collection, rather than return rows the policy hides — including
//! algorithm/stats/RAG-fusion shapes the redaction pass permits, since RLS
//! restricts the row set itself, not only column values.

use nodedb_physical::physical_plan::GraphOp;

use super::context::RlsCtx;

const TRAVERSAL_REASON: &str =
    "a traversal returns graph topology, which the row filter cannot be evaluated against";

const EDGE_BATCH_REASON: &str = "a batched edge write carries no per-edge write check, so the policy cannot be decided for \
     each edge; write the edges with GRAPH INSERT EDGE or GRAPH DELETE EDGE, which decide it \
     per edge";

const ALGORITHM_REASON: &str = "an algorithm returns per-node scalars computed over every edge, which the row filter cannot \
     be evaluated against";

/// Exhaustive over [`GraphOp`] so a new graph operation forces a decision
/// between injecting, refusing, and no-op.
pub(super) fn inject_graph(ctx: &RlsCtx<'_>, op: &mut GraphOp) -> crate::Result<()> {
    match op {
        // Refuse: discloses topology, not row bodies. `None` is a
        // tree-index walk with no collection mapping — no policy to consult.
        GraphOp::Hop { collection, .. }
        | GraphOp::Neighbors { collection, .. }
        | GraphOp::NeighborsMulti { collection, .. }
        | GraphOp::Path { collection, .. }
        | GraphOp::Subgraph { collection, .. } => match collection.as_ref() {
            Some(collection) => ctx.refuse_if_policy(collection, TRAVERSAL_REASON),
            None => Ok(()),
        },

        // Refuse: same shape as `Neighbors`; always names its collection.
        GraphOp::TemporalNeighbors { collection, .. } => {
            ctx.refuse_if_policy(collection, TRAVERSAL_REASON)
        }

        // Refuse: returns bindings with no filter slot; its own `WHERE`
        // can probe a hidden row's field one predicate at a time.
        GraphOp::Match { query, .. }
        | GraphOp::MatchContinuation { query, .. }
        | GraphOp::MatchVarLenResume { query, .. } => refuse_match(ctx, query),

        // Refuse: runs over the whole CSR, returns scalars derived from
        // every row (including hidden ones), no row to filter. `params.collection`
        // is bare (from `nodedb-graph`) — qualify before the lookup.
        GraphOp::Algo { params, .. } => ctx.refuse_if_policy(
            &nodedb_types::QualifiedCollection::new(ctx.database_id, &params.collection),
            ALGORITHM_REASON,
        ),

        // Refuse: same algorithm, one round at a time.
        GraphOp::BspSuperstep(plan) => ctx.refuse_if_policy(
            &nodedb_types::QualifiedCollection::new(ctx.database_id, &plan.params.collection),
            ALGORITHM_REASON,
        ),
        GraphOp::WccSuperstep(plan) => ctx.refuse_if_policy(
            &nodedb_types::QualifiedCollection::new(ctx.database_id, &plan.params.collection),
            ALGORITHM_REASON,
        ),

        // Refuse: the fusion envelope has no filter slot and no sub-plan
        // to recurse into — hidden rows will be ranked and returned.
        GraphOp::RagFusion { collection, .. } => ctx.refuse_if_policy(
            collection,
            "fusion returns ranked document rows through a fused response shape that carries no \
             row filter",
        ),

        // Refuse: counters over the collection's edges, no row to filter.
        // `None` spans every collection, so no narrow question can be asked.
        GraphOp::Stats { collection, .. } => match collection.as_ref() {
            Some(collection) => ctx.refuse_if_policy(
                collection,
                "graph statistics are counters over the collection's edges, which the row filter \
                 cannot be evaluated against",
            ),
            None => ctx.refuse_if_any_policy(
                "graph statistics report counters for every collection holding edges, which the \
                 row filter cannot be evaluated against",
            ),
        },

        // Admit: `PROPERTIES` is the post-image, decided at plan time like a
        // document insert. No `PROPERTIES` = no field to test = denied.
        //
        // The mirrored `_from`/`_to` edge is NOT decided here: appended
        // after this pass, its source document write already admitted it.
        GraphOp::EdgePut {
            collection,
            properties,
            ..
        } => ctx.admit_write_property_image(collection, properties),

        // Ship the predicate: a delete carries no image; the stored property
        // object is readable only where the tombstone is written.
        GraphOp::EdgeDelete {
            collection,
            rls_write_check,
            ..
        } => ctx.set_write_check(collection, rls_write_check),

        // Recurse: the wrapped delete's own slot is the one the policy fills.
        GraphOp::ResolveEdgeDelete(inner) => inject_graph(ctx, inner),

        // Refuse: a batch carries no per-edge check slot. The edge-list
        // statements and native edge batches decide the policy per edge on
        // `EdgePut` / `EdgeDelete` before they build a batch.
        GraphOp::EdgePutBatch { .. } | GraphOp::EdgeDeleteBatch { .. } => {
            ctx.refuse_if_any_write_policy(EDGE_BATCH_REASON)
        }
        GraphOp::SetNodeLabels { .. } | GraphOp::RemoveNodeLabels { .. } => ctx
            .refuse_if_any_write_policy(
                "a node-label write is keyed on a node id that names no collection, and it carries \
                 no row body for the policy to be evaluated against",
            ),

        // Admit: these derive from a document delete or TRUNCATE the policy
        // on the same collection already decided. The guards write nothing,
        // and each edge a TRUNCATE removes goes with the rows it removes.
        // A delete's planner reads which ids are stored, for that delete.
        GraphOp::NodeEdgeGuard { .. }
        | GraphOp::NodePresenceGuard { .. }
        | GraphOp::TruncateEdges { .. }
        | GraphOp::NodePresenceRead { .. } => Ok(()),
    }
}

/// Refuse a pattern match whose target collection carries a read policy.
/// A query naming no collection, or one that fails to decode, falls back
/// to the tenant-wide question.
fn refuse_match(ctx: &RlsCtx<'_>, query: &[u8]) -> crate::Result<()> {
    let decoded: Result<crate::engine::graph::pattern::ast::MatchQuery, _> =
        zerompk::from_msgpack(query);
    match decoded.ok().and_then(|query| query.collection) {
        Some(collection) => ctx.refuse_if_policy(
            &nodedb_types::QualifiedCollection::new(ctx.database_id, &collection),
            "a pattern match returns bindings over graph topology, which the row filter cannot be \
             evaluated against",
        ),
        None => ctx.refuse_if_any_policy(
            "a pattern match returns bindings over graph topology, which the row filter cannot be \
             evaluated against, and the pattern's scope cannot be narrowed to an unrestricted \
             collection",
        ),
    }
}

#[cfg(test)]
#[path = "graph_tests.rs"]
mod tests;
