use nodedb_physical::physical_plan::{PhysicalPlan, RagStage};
use nodedb_types::{DatabaseId, QualifiedCollection, TenantId};

use super::*;
use crate::control::planner::redaction_refusal::refuse_unredactable_plan;
use crate::control::security::auth_context::AuthContext;
use crate::control::security::identity::{AuthMethod, AuthenticatedIdentity, DatabaseSet, Role};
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
