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
        let mut balanced_crdt = StoredCollection::stamped_for_test(0, "balanced_crdt", "owner");
        balanced_crdt.crdt = true;
        balanced_crdt.balanced = Some(crate::control::security::catalog::BalancedConstraintDef {
            group_key_column: "txn_id".into(),
            debit_value: "DEBIT".into(),
            credit_value: "CREDIT".into(),
            amount_column: "amount".into(),
            entry_type_column: "side".into(),
        });
        catalog
            .put_collection(crate::types::DatabaseId::DEFAULT, &balanced_crdt)
            .expect("put balanced crdt collection");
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

fn crdt_row(id: &str) -> Vec<(String, SqlValue)> {
    vec![
        ("id".to_string(), SqlValue::String(id.to_string())),
        ("name".to_string(), SqlValue::String("alice".to_string())),
    ]
}

#[test]
fn insert_into_crdt_collection_routes_doc_upsert() {
    let (ctx, _dir) = ctx_with_catalog();
    let rows = vec![crdt_row("k1")];
    let tasks = convert_insert(ConvertInsertArgs {
        collection: "crdt_coll",
        route: WriteRoute::Document,
        rows: &rows,
        valid_time: &[None],
        column_schema: &[],
        if_absent: false,
        primary_key: "id",
        tenant_id: TenantId::new(0),
        ctx: &ctx,
    })
    .expect("convert_insert");
    assert_eq!(tasks.len(), 1);
    match &tasks[0].plan {
        PhysicalPlan::Crdt(CrdtOp::DocUpsert {
            document_id,
            fields,
            partial,
            ..
        }) => {
            assert_eq!(document_id, "k1");
            assert!(!partial, "INSERT must be a full-replace DocUpsert");
            let fields = nodedb_physical::physical_plan::decode_fields_body(fields)
                .expect("typed fields body");
            assert_eq!(
                fields.get("name"),
                Some(&nodedb_types::Value::String("alice".into()))
            );
        }
        other => panic!("expected CrdtOp::DocUpsert, got {other:?}"),
    }
}

#[test]
fn insert_into_non_crdt_collection_routes_point_insert() {
    let (ctx, _dir) = ctx_with_catalog();
    let rows = vec![crdt_row("k1")];
    let tasks = convert_insert(ConvertInsertArgs {
        collection: "plain",
        route: WriteRoute::Document,
        rows: &rows,
        valid_time: &[Some(ValidInterval {
            from_ms: 10,
            until_ms: Some(20),
        })],
        column_schema: &[],
        if_absent: false,
        primary_key: "id",
        tenant_id: TenantId::new(0),
        ctx: &ctx,
    })
    .expect("convert_insert");
    assert_eq!(tasks.len(), 1);
    match &tasks[0].plan {
        PhysicalPlan::Document(DocumentOp::PointInsert {
            value, valid_time, ..
        }) => {
            assert_eq!(
                *valid_time,
                ValidTimeBounds {
                    from_ms: 10,
                    until_ms: 20
                },
                "the op carries the row's interval"
            );
            let body = nodedb_types::value_from_msgpack(value).expect("msgpack body");
            let nodedb_types::Value::Object(fields) = body else {
                panic!("the body is an object");
            };
            assert!(
                !fields.contains_key("_ts_valid_from") && !fields.contains_key("_ts_valid_until"),
                "the body never holds the valid-time columns"
            );
        }
        other => panic!("non-crdt INSERT must remain a PointInsert, got {other:?}"),
    }
}

/// A CRDT row carries the interval it names on its op, never in its
/// fields. A row that names none keeps the stored interval.
#[test]
fn a_crdt_insert_carries_each_row_interval_on_its_op() {
    let (ctx, _dir) = ctx_with_catalog();
    let rows = vec![crdt_row("k1"), crdt_row("k2")];
    let tasks = convert_insert(ConvertInsertArgs {
        collection: "crdt_coll",
        route: WriteRoute::Document,
        rows: &rows,
        valid_time: &[
            Some(ValidInterval {
                from_ms: 10,
                until_ms: None,
            }),
            None,
        ],
        column_schema: &[],
        if_absent: false,
        primary_key: "id",
        tenant_id: TenantId::new(0),
        ctx: &ctx,
    })
    .expect("convert_insert");
    let carried: Vec<ValidTimeChange> = tasks
        .iter()
        .map(|task| match &task.plan {
            PhysicalPlan::Crdt(CrdtOp::DocUpsert {
                fields, valid_time, ..
            }) => {
                let fields = nodedb_physical::physical_plan::decode_fields_body(fields)
                    .expect("typed fields body");
                assert!(
                    !fields.contains_key("_ts_valid_from")
                        && !fields.contains_key("_ts_valid_until"),
                    "the fields never hold the valid-time columns"
                );
                *valid_time
            }
            other => panic!("expected CrdtOp::DocUpsert, got {other:?}"),
        })
        .collect();
    assert_eq!(
        carried,
        vec![
            ValidTimeChange {
                from_ms: Some(10),
                until_ms: Some(i64::MAX),
            },
            ValidTimeChange::default(),
        ]
    );
}

/// A multi-row document INSERT lowers to one page that keeps the
/// statement's conflict behaviour; a CRDT collection stays row by row.
#[test]
fn a_multi_row_insert_lowers_to_one_page() {
    let (ctx, _dir) = ctx_with_catalog();
    let rows = vec![crdt_row("k1"), crdt_row("k2"), crdt_row("k3")];
    let valid_time = [
        None,
        Some(ValidInterval {
            from_ms: 5,
            until_ms: None,
        }),
        None,
    ];
    for if_absent in [false, true] {
        let tasks = convert_insert(ConvertInsertArgs {
            collection: "plain",
            route: WriteRoute::Document,
            rows: &rows,
            valid_time: &valid_time,
            column_schema: &[],
            if_absent,
            primary_key: "id",
            tenant_id: TenantId::new(0),
            ctx: &ctx,
        })
        .expect("convert_insert");
        assert_eq!(tasks.len(), 1, "one task for the statement");
        match &tasks[0].plan {
            PhysicalPlan::Document(DocumentOp::BatchInsert {
                documents,
                surrogates,
                if_absent: page_if_absent,
                valid_times,
                ..
            }) => {
                assert_eq!(documents.len(), 3);
                assert_eq!(surrogates.len(), 3);
                assert_eq!(*page_if_absent, if_absent);
                assert_eq!(
                    valid_times,
                    &vec![
                        ValidTimeBounds::ALL_TIME,
                        ValidTimeBounds {
                            from_ms: 5,
                            until_ms: i64::MAX
                        },
                        ValidTimeBounds::ALL_TIME,
                    ],
                    "each row keeps its own interval"
                );
            }
            other => panic!("expected one BatchInsert page, got {other:?}"),
        }
    }

    let crdt = convert_insert(ConvertInsertArgs {
        collection: "crdt_coll",
        route: WriteRoute::Document,
        rows: &rows,
        valid_time: &[None, None, None],
        column_schema: &[],
        if_absent: false,
        primary_key: "id",
        tenant_id: TenantId::new(0),
        ctx: &ctx,
    })
    .expect("convert_insert");
    assert_eq!(crdt.len(), 3, "a CRDT collection converges row by row");
}

/// A page outside `default` names its target qualified once, as a
/// `PointInsert` does. Qualifying the qualified name again named no
/// collection, so the rows landed nowhere the collection reads.
#[test]
fn a_page_outside_default_names_its_target_qualified_once() {
    let (mut ctx, _dir) = ctx_with_catalog();
    let db = crate::types::DatabaseId::new(5);
    ctx.database_id = db;
    let rows = vec![crdt_row("k1"), crdt_row("k2")];
    let tasks = convert_insert(ConvertInsertArgs {
        collection: "plain",
        route: WriteRoute::Document,
        rows: &rows,
        valid_time: &[None, None],
        column_schema: &[],
        if_absent: false,
        primary_key: "id",
        tenant_id: TenantId::new(0),
        ctx: &ctx,
    })
    .expect("convert_insert");
    match &tasks[0].plan {
        PhysicalPlan::Document(DocumentOp::BatchInsert { collection, .. }) => {
            assert_eq!(
                collection,
                &nodedb_types::QualifiedCollection::new(db, "plain")
            );
        }
        other => panic!("expected one BatchInsert page, got {other:?}"),
    }
}

#[test]
fn insert_into_balanced_crdt_collection_returns_unsupported() {
    let (ctx, _dir) = ctx_with_catalog();
    let rows = vec![vec![
        ("id".to_string(), SqlValue::String("j1".into())),
        ("txn_id".to_string(), SqlValue::String("t1".into())),
        ("side".to_string(), SqlValue::String("DEBIT".into())),
        ("amount".to_string(), SqlValue::Int(100)),
    ]];
    let err = convert_insert(ConvertInsertArgs {
        collection: "balanced_crdt",
        route: WriteRoute::Document,
        rows: &rows,
        valid_time: &[None],
        column_schema: &[],
        if_absent: false,
        primary_key: "id",
        tenant_id: TenantId::new(0),
        ctx: &ctx,
    })
    .unwrap_err();
    assert!(
        matches!(err, crate::Error::FeatureNotSupported { .. }),
        "expected FeatureNotSupported for BALANCED + crdt=true, got {err:?}"
    );
}
