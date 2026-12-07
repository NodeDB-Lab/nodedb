// SPDX-License-Identifier: BUSL-1.1

//! Refusal of graph reads that column redaction cannot cover.
//!
//! A traversal or pattern match returns graph topology, not row bodies —
//! no columns to rewrite, but it can disclose data shape or probe a
//! redacted value via `WHERE`. Both are refused while a rule exists,
//! mirroring `rls_injection::plan`.

use nodedb_physical::physical_plan::GraphOp;

use super::lookup::RefusalCtx;

pub(super) fn refuse_graph_op(op: &GraphOp, ctx: &RefusalCtx<'_>) -> crate::Result<()> {
    match op {
        // `None` is a tree-index walk scoped by edge label, no collection
        // mapping — no policy to consult, same as RLS.
        GraphOp::Hop { collection, .. }
        | GraphOp::Neighbors { collection, .. }
        | GraphOp::NeighborsMulti { collection, .. }
        | GraphOp::Path { collection, .. }
        | GraphOp::Subgraph { collection, .. } => match collection.as_ref() {
            Some(collection) => refuse_traversal(ctx, collection),
            None => Ok(()),
        },

        // The bitemporal neighbor lookup always names its collection: the
        // versioned edge key layout is collection-scoped.
        GraphOp::TemporalNeighbors { collection, .. } => refuse_traversal(ctx, collection),

        // A pattern match names its collection inside the serialized query
        // (the `IN '<collection>'` clause), not on the plan node.
        GraphOp::Match { query, .. }
        | GraphOp::MatchContinuation { query, .. }
        | GraphOp::MatchVarLenResume { query, .. } => refuse_match(ctx, query),

        // RAG fusion ranks rows over vector, BM25, and graph state without
        // applying column redaction, so any redaction policy on `collection`
        // must refuse rather than leaking rank ordering from hidden columns.
        GraphOp::RagFusion { collection, .. } => refuse_rag_fusion(ctx, collection),

        // Writes carry no read result; algorithm/superstep/stats ops return
        // whole-graph scalars, not columns.
        GraphOp::EdgePut { .. }
        | GraphOp::EdgePutBatch { .. }
        | GraphOp::EdgeDelete { .. }
        | GraphOp::EdgeDeleteBatch { .. }
        | GraphOp::ResolveEdgeDelete(_)
        | GraphOp::Algo { .. }
        | GraphOp::BspSuperstep(_)
        | GraphOp::WccSuperstep(_)
        | GraphOp::SetNodeLabels { .. }
        | GraphOp::RemoveNodeLabels { .. }
        | GraphOp::NodeEdgeGuard { .. }
        | GraphOp::NodePresenceGuard { .. }
        | GraphOp::TruncateEdges { .. }
        // A delete's planner reads which ids are stored. It returns no
        // column to the client.
        | GraphOp::NodePresenceRead { .. }
        | GraphOp::Stats { .. } => Ok(()),
    }
}

pub(super) fn refuse_traversal(
    ctx: &RefusalCtx<'_>,
    collection: &nodedb_types::QualifiedCollection,
) -> crate::Result<()> {
    if collection.as_str().is_empty() || !ctx.collection_is_redacted(collection.as_str()) {
        return Ok(());
    }
    Err(ctx.refusal(format!(
        "redaction policies on '{collection}' are not supported with graph traversal: a \
         traversal returns graph topology, which column redaction cannot be applied to"
    )))
}

/// Refuse a pattern match whose target collection carries a rule. The
/// collection lives in the serialized `MatchQuery`, decoded here to keep
/// the refusal narrow. A query naming no collection, or one that fails to
/// decode, falls back to the tenant-wide question: refused only when this
/// identity holds a redaction rule somewhere.
pub(super) fn refuse_match(ctx: &RefusalCtx<'_>, query: &[u8]) -> crate::Result<()> {
    let decoded: Result<crate::engine::graph::pattern::ast::MatchQuery, _> =
        zerompk::from_msgpack(query);
    refuse_match_scoped(
        ctx,
        decoded.ok().and_then(|query| query.collection).as_deref(),
    )
}

/// Refuse a pattern match already known to be scoped (or not) to `collection`.
///
/// Shares the fail-closed fallback with [`refuse_match`] for a caller that
/// already holds the decoded `MatchQuery` and will otherwise have to
/// re-serialize it only to decode it back here.
pub(super) fn refuse_match_scoped(
    ctx: &RefusalCtx<'_>,
    collection: Option<&str>,
) -> crate::Result<()> {
    match collection {
        Some(collection) => refuse_traversal(
            ctx,
            &nodedb_types::QualifiedCollection::new(ctx.database_id, collection),
        ),
        None => refuse_unscoped_match(ctx),
    }
}

fn refuse_unscoped_match(ctx: &RefusalCtx<'_>) -> crate::Result<()> {
    if !ctx.identity_has_any_rule() {
        return Ok(());
    }
    Err(ctx.refusal(
        "graph pattern matching is not supported while a redaction policy applies to \
         this role and the pattern names no collection: the match returns graph \
         topology, which column redaction cannot be applied to, and its scope cannot be \
         narrowed to an unprotected collection"
            .to_string(),
    ))
}

fn refuse_rag_fusion(
    ctx: &RefusalCtx<'_>,
    collection: &nodedb_types::QualifiedCollection,
) -> crate::Result<()> {
    if collection.as_str().is_empty() || !ctx.collection_is_redacted(collection.as_str()) {
        return Ok(());
    }
    Err(ctx.refusal(format!(
        "redaction policies on '{collection}' are not supported with RAG fusion: fusion \
         ranks rows using stored vector, text, and graph state without applying column \
         redaction"
    )))
}

#[cfg(test)]
mod tests {
    use nodedb_physical::physical_plan::{PhysicalPlan, RagStage};
    use nodedb_types::{DatabaseId, QualifiedCollection, TenantId};

    use super::*;
    use crate::control::planner::redaction_refusal::refuse_unredactable_plan;
    use crate::control::security::auth_context::AuthContext;
    use crate::control::security::identity::{
        AuthMethod, AuthenticatedIdentity, DatabaseSet, Role,
    };
    use crate::control::security::redaction::{
        RedactionMode, RedactionPolicy, RedactionRule, RedactionStore,
    };
    use crate::engine::graph::edge_store::Direction;
    use crate::engine::graph::traversal_options::GraphTraversalOptions;

    #[test]
    fn rag_fusion_refuses_redacted_collection_for_ruled_role() {
        let store = RedactionStore::new();
        let db = DatabaseId::new(2);
        let qualified = QualifiedCollection::new(db, "articles");
        store.create_policy(RedactionPolicy {
            name: "mask_secret".into(),
            tenant_id: 1,
            collection: qualified.as_str().to_owned(),
            display_collection: "articles".into(),
            for_role: "readwrite".into(),
            rules: vec![RedactionRule {
                field: "secret".into(),
                mode: RedactionMode::Mask("***".into()),
            }],
        });

        let ident = AuthenticatedIdentity::new_regular(
            1,
            "reader",
            TenantId::new(1),
            AuthMethod::Trust,
            vec![Role::ReadWrite],
            None,
            DatabaseSet::All,
        );
        let auth = AuthContext::from_identity(&ident, "test".into());
        let plan = PhysicalPlan::Graph(GraphOp::RagFusion {
            collection: qualified,
            query_vector: vec![1.0, 0.0],
            vector_top_k: 5,
            edge_label: None,
            direction: Direction::Out,
            expansion_depth: 1,
            final_top_k: 5,
            rrf_k: (60.0, 60.0),
            rrf_k_triple: None,
            vector_field: "emb".into(),
            options: GraphTraversalOptions::default(),
            bm25_query: None,
            bm25_field: None,
            stage: RagStage::Local,
            scope: nodedb_physical::physical_plan::GraphReadScope::default(),
        });
        assert!(matches!(
            refuse_unredactable_plan(&plan, TenantId::new(1), db, &auth, &store),
            Err(crate::Error::RejectedAuthz { .. })
        ));

        let other_ident = AuthenticatedIdentity::new_regular(
            2,
            "viewer",
            TenantId::new(1),
            AuthMethod::Trust,
            vec![Role::ReadOnly],
            None,
            DatabaseSet::All,
        );
        let other_auth = AuthContext::from_identity(&other_ident, "test".into());
        assert!(refuse_unredactable_plan(&plan, TenantId::new(1), db, &other_auth, &store).is_ok());
    }
}
