use super::*;
use std::sync::Arc;

use crate::control::security::catalog::StoredCollection;
use crate::control::security::credential::CredentialStore;

/// Build a `ConvertContext` whose credential store carries a catalog with
/// three collections under tenant 0 / DEFAULT database: `edges`
/// (`has_implicit_edges = true`), `plain` (all flags false), and `crdt_coll`
/// (`crdt = true`). The returned `TempDir` must be kept alive for the lifetime
/// of the context (it backs the catalog's redb file).
fn ctx_with_catalog() -> (ConvertContext, tempfile::TempDir) {
    let dir = tempfile::tempdir().expect("tempdir");
    let store =
        CredentialStore::open(&dir.path().join("system.redb")).expect("open credential store");
    {
        let catalog = store.catalog();
        let mut edges = StoredCollection::stamped_for_test(0, "edges", "owner");
        edges.has_implicit_edges = true;
        catalog
            .put_collection(crate::types::DatabaseId::DEFAULT, &edges)
            .expect("put edges collection");
        let plain = StoredCollection::stamped_for_test(0, "plain", "owner");
        catalog
            .put_collection(crate::types::DatabaseId::DEFAULT, &plain)
            .expect("put plain collection");
        let mut crdt_coll = StoredCollection::stamped_for_test(0, "crdt_coll", "owner");
        crdt_coll.crdt = true;
        catalog
            .put_collection(crate::types::DatabaseId::DEFAULT, &crdt_coll)
            .expect("put crdt collection");
    }

    let ctx = ConvertContext {
        purpose: crate::control::planner::sql_plan_convert::PlanningPurpose::Execute,
        retention_registry: None,
        array_catalog: None,
        credentials: Some(Arc::new(store)),
        surrogate_assigner: crate::control::planner::sql_plan_convert::test_support::test_assigner(
        ),
        bitemporal_retention_registry: None,
        max_vector_dim: 0,
        force_shuffle_join: false,
        shuffle_num_parts: 0,
        force_shuffle_agg: false,
        shuffle_agg_num_parts: 0,
        broadcast_threshold_bytes: 8 * 1024 * 1024,
        shuffle_agg_threshold: 10_000,
        prefetched: Default::default(),
        reads_txn_snapshot: false,
        database_id: crate::types::DatabaseId::DEFAULT,
        tenant_id: crate::types::TenantId::new(0),
    };
    (ctx, dir)
}

#[test]
fn pk_delete_on_edge_bearing_collection_routes_bulk_delete() {
    let (ctx, _dir) = ctx_with_catalog();
    let keys = vec![SqlValue::String("edge_3".to_string())];
    let tasks = convert_delete(
        "edges",
        &EngineType::DocumentSchemaless,
        &[],
        &keys,
        None,
        TenantId::new(0),
        &ctx,
    )
    .expect("convert_delete");
    assert_eq!(tasks.len(), 1);
    match &tasks[0].plan {
        PhysicalPlan::Document(DocumentOp::BulkDelete { filters, .. }) => {
            // Synthesized PK filter is never empty for a non-empty target_keys.
            assert!(
                !filters.is_empty(),
                "edge-bearing PK delete must carry a non-empty filter"
            );
        }
        other => panic!("expected BulkDelete, got {other:?}"),
    }
}

#[test]
fn pk_delete_on_non_edge_collection_routes_point_delete() {
    let (ctx, _dir) = ctx_with_catalog();
    let keys = vec![SqlValue::String("row_1".to_string())];
    let tasks = convert_delete(
        "plain",
        &EngineType::DocumentSchemaless,
        &[],
        &keys,
        None,
        TenantId::new(0),
        &ctx,
    )
    .expect("convert_delete");
    assert_eq!(tasks.len(), 1);
    assert!(
        matches!(
            &tasks[0].plan,
            PhysicalPlan::Document(DocumentOp::PointDelete { .. })
        ),
        "non-edge-bearing PK delete must remain a PointDelete"
    );
}

#[test]
fn several_key_delete_routes_one_bulk_delete() {
    let (ctx, _dir) = ctx_with_catalog();
    let keys = vec![
        SqlValue::String("a".to_string()),
        SqlValue::String("b".to_string()),
    ];
    let tasks = convert_delete(
        "plain",
        &EngineType::DocumentSchemaless,
        &[],
        &keys,
        None,
        TenantId::new(0),
        &ctx,
    )
    .expect("convert_delete");
    assert_eq!(tasks.len(), 1, "one task carries the whole key set");
    match &tasks[0].plan {
        PhysicalPlan::Document(DocumentOp::BulkDelete { filters, .. }) => {
            assert!(!filters.is_empty(), "the key set rides in the filter");
        }
        other => panic!("expected BulkDelete, got {other:?}"),
    }
}

#[tokio::test]
async fn several_key_delete_on_crdt_routes_one_doc_delete_many() {
    let (ctx, _dir) = ctx_with_catalog();
    let bound_a = ctx
        .surrogate_assigner
        .assign(ctx.collection_key("crdt_coll"), ctx.tenant_id, b"a")
        .await
        .expect("bind a");
    let keys = vec![
        SqlValue::String("a".to_string()),
        SqlValue::String("b".to_string()),
    ];
    let tasks = convert_delete(
        "crdt_coll",
        &EngineType::DocumentSchemaless,
        &[],
        &keys,
        None,
        TenantId::new(0),
        &ctx,
    )
    .expect("convert_delete");
    assert_eq!(tasks.len(), 1, "multi-key CRDT delete emits one batch task");
    match &tasks[0].plan {
        PhysicalPlan::Crdt(CrdtOp::DocDeleteMany {
            collection,
            targets,
            returning,
            rls_filters,
        }) => {
            assert_eq!(collection.as_str(), "crdt_coll");
            assert_eq!(
                targets,
                &vec![
                    CrdtDeleteTarget {
                        document_id: "a".to_string(),
                        surrogate: Some(bound_a),
                    },
                    CrdtDeleteTarget {
                        document_id: "b".to_string(),
                        surrogate: None,
                    },
                ]
            );
            assert_eq!(*returning, None);
            assert!(rls_filters.is_empty());
        }
        other => panic!("expected CrdtOp::DocDeleteMany, got {other:?}"),
    }
}

#[tokio::test]
async fn delete_by_pk_on_crdt_routes_doc_delete() {
    let (ctx, _dir) = ctx_with_catalog();
    // The row exists: its key is bound, as the insert that created it
    // bound it.
    let bound = ctx
        .surrogate_assigner
        .assign(ctx.collection_key("crdt_coll"), ctx.tenant_id, b"k1")
        .await
        .expect("bind k1");
    let keys = vec![SqlValue::String("k1".to_string())];
    let tasks = convert_delete(
        "crdt_coll",
        &EngineType::DocumentSchemaless,
        &[],
        &keys,
        None,
        TenantId::new(0),
        &ctx,
    )
    .expect("convert_delete");
    assert_eq!(tasks.len(), 1);
    match &tasks[0].plan {
        PhysicalPlan::Crdt(CrdtOp::DocDelete {
            document_id,
            surrogate,
            ..
        }) => {
            assert_eq!(document_id, "k1");
            assert_eq!(*surrogate, Some(bound));
        }
        other => panic!("expected CrdtOp::DocDelete, got {other:?}"),
    }
}

/// A key no row holds still plans its delete, so the statement answers
/// `DELETE 0`. The delete carries no surrogate and mints no binding.
#[test]
fn delete_of_an_unbound_crdt_key_plans_a_delete_matching_nothing() {
    let (ctx, _dir) = ctx_with_catalog();
    let keys = vec![SqlValue::String("ghost".to_string())];
    let tasks = convert_delete(
        "crdt_coll",
        &EngineType::DocumentSchemaless,
        &[],
        &keys,
        None,
        TenantId::new(0),
        &ctx,
    )
    .expect("convert_delete");
    assert_eq!(tasks.len(), 1);
    match &tasks[0].plan {
        PhysicalPlan::Crdt(CrdtOp::DocDelete {
            document_id,
            surrogate,
            ..
        }) => {
            assert_eq!(document_id, "ghost");
            assert_eq!(*surrogate, None);
        }
        other => panic!("expected CrdtOp::DocDelete, got {other:?}"),
    }
    assert_eq!(
        ctx.surrogate_for_existing_pk(ctx.collection_key("crdt_coll"), b"ghost")
            .expect("lookup"),
        None,
        "planning the delete bound no key"
    );
}

#[test]
fn predicate_delete_on_crdt_rejects() {
    let (ctx, _dir) = ctx_with_catalog();
    let err = convert_delete(
        "crdt_coll",
        &EngineType::DocumentSchemaless,
        &[],
        &[],
        None,
        TenantId::new(0),
        &ctx,
    )
    .expect_err("predicate DELETE on crdt must reject");
    assert!(matches!(err, crate::Error::BadRequest { .. }));
}

#[test]
fn delete_limit_truncates_target_keys_and_threads_into_bulk_delete() {
    let (ctx, _dir) = ctx_with_catalog();
    let keys = vec![
        SqlValue::String("a".to_string()),
        SqlValue::String("b".to_string()),
        SqlValue::String("c".to_string()),
    ];
    let tasks = convert_delete(
        "plain",
        &EngineType::DocumentSchemaless,
        &[],
        &keys,
        Some(1),
        TenantId::new(0),
        &ctx,
    )
    .expect("convert_delete with limit 1");
    assert_eq!(tasks.len(), 1);
    assert!(matches!(
        &tasks[0].plan,
        PhysicalPlan::Document(DocumentOp::PointDelete { document_id, .. })
            if document_id == "a"
    ));

    let pred_tasks = convert_delete(
        "plain",
        &EngineType::DocumentSchemaless,
        &[],
        &[],
        Some(2),
        TenantId::new(0),
        &ctx,
    )
    .expect("convert_delete predicate with limit 2");
    assert_eq!(pred_tasks.len(), 1);
    assert!(matches!(
        &pred_tasks[0].plan,
        PhysicalPlan::Document(DocumentOp::BulkDelete { limit: Some(2), .. })
    ));
}
