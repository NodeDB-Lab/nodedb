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

fn update_params<'a>(
    collection: &'a str,
    assignments: &'a [(String, SqlExpr)],
    target_keys: &'a [SqlValue],
    returning: bool,
    ctx: &'a ConvertContext,
) -> UpdateParams<'a> {
    UpdateParams {
        collection,
        engine: &EngineType::DocumentSchemaless,
        assignments,
        valid_time: ValidIntervalAssign::default(),
        filters: &[],
        target_keys,
        returning,
        tenant_id: TenantId::new(0),
        ctx,
    }
}

#[test]
fn update_set_literal_on_crdt_pk_routes_doc_upsert_partial() {
    let (ctx, _dir) = ctx_with_catalog();
    let assignments = vec![(
        "name".to_string(),
        SqlExpr::Literal(SqlValue::String("bob".to_string())),
    )];
    let keys = vec![SqlValue::String("k1".to_string())];
    let tasks = convert_update(update_params("crdt_coll", &assignments, &keys, false, &ctx))
        .expect("convert_update");
    assert_eq!(tasks.len(), 1);
    match &tasks[0].plan {
        PhysicalPlan::Crdt(CrdtOp::DocUpsert {
            document_id,
            fields,
            partial,
            ..
        }) => {
            assert_eq!(document_id, "k1");
            assert!(partial, "UPDATE SET must be a partial DocUpsert");
            let fields = nodedb_physical::physical_plan::decode_fields_body(fields)
                .expect("typed fields body");
            assert_eq!(
                fields.get("name"),
                Some(&nodedb_types::Value::String("bob".into()))
            );
            assert!(
                !fields.contains_key("id"),
                "partial payload must carry only SET fields, got {fields:?}"
            );
        }
        other => panic!("expected partial CrdtOp::DocUpsert, got {other:?}"),
    }
}

/// A CRDT UPDATE carries its valid-time change on the op. The change
/// names only the bound the statement sets, so the other bound stays.
#[test]
fn update_of_valid_until_on_crdt_carries_a_partial_change() {
    let (ctx, _dir) = ctx_with_catalog();
    let keys = vec![SqlValue::String("k1".to_string())];
    let mut params = update_params("crdt_coll", &[], &keys, false, &ctx);
    params.valid_time = ValidIntervalAssign {
        from_ms: None,
        until_ms: Some(300),
    };
    let tasks = convert_update(params).expect("convert_update");
    match &tasks[0].plan {
        PhysicalPlan::Crdt(CrdtOp::DocUpsert {
            partial,
            valid_time,
            ..
        }) => {
            assert!(partial, "UPDATE SET must be a partial DocUpsert");
            assert_eq!(
                *valid_time,
                ValidTimeChange {
                    from_ms: None,
                    until_ms: Some(300),
                }
            );
        }
        other => panic!("expected partial CrdtOp::DocUpsert, got {other:?}"),
    }
}

#[test]
fn predicate_update_on_crdt_rejects() {
    let (ctx, _dir) = ctx_with_catalog();
    let assignments = vec![(
        "name".to_string(),
        SqlExpr::Literal(SqlValue::String("bob".to_string())),
    )];
    let err = convert_update(update_params("crdt_coll", &assignments, &[], false, &ctx))
        .expect_err("predicate UPDATE on crdt must reject");
    assert!(matches!(err, crate::Error::BadRequest { .. }));
}

#[test]
fn non_literal_rhs_update_on_crdt_rejects() {
    let (ctx, _dir) = ctx_with_catalog();
    let assignments = vec![(
        "name".to_string(),
        SqlExpr::Column {
            table: None,
            name: "other".to_string(),
        },
    )];
    let keys = vec![SqlValue::String("k1".to_string())];
    let err = convert_update(update_params("crdt_coll", &assignments, &keys, false, &ctx))
        .expect_err("non-literal RHS UPDATE on crdt must reject");
    assert!(matches!(err, crate::Error::BadRequest { .. }));
}

#[test]
fn update_returning_on_crdt_routes_to_doc_upsert() {
    // RETURNING is stripped before planning and re-injected downstream
    // (pgwire `inject_returning_spec` attaches the spec to the CrdtOp, and the
    // DP handler emits the projected rows). So at the convert layer a RETURNING
    // UPDATE on a crdt collection routes to `DocUpsert` exactly like a plain
    // UPDATE — it is NOT rejected. `returning` on the op is `None` here; the
    // spec is attached later at the protocol boundary.
    let (ctx, _dir) = ctx_with_catalog();
    let assignments = vec![(
        "name".to_string(),
        SqlExpr::Literal(SqlValue::String("bob".to_string())),
    )];
    let keys = vec![SqlValue::String("k1".to_string())];
    let tasks = convert_update(update_params("crdt_coll", &assignments, &keys, true, &ctx))
        .expect("UPDATE ... RETURNING on crdt must route, not reject");
    assert_eq!(tasks.len(), 1);
    match &tasks[0].plan {
        PhysicalPlan::Crdt(CrdtOp::DocUpsert {
            partial, returning, ..
        }) => {
            assert!(partial, "UPDATE SET must be a partial DocUpsert");
            assert!(
                returning.is_none(),
                "RETURNING spec is attached downstream, not at convert"
            );
        }
        other => panic!("expected partial CrdtOp::DocUpsert, got {other:?}"),
    }
}
#[test]
fn a_null_assignment_to_any_composite_key_column_is_refused() {
    let declared = vec!["region".to_string(), "id".to_string()];
    let set = |field: &str, expr: SqlExpr| vec![(field.to_string(), expr)];
    let refused =
        refuse_null_key_assignment("c", &declared, &set("id", SqlExpr::Literal(SqlValue::Null)));
    assert!(matches!(
        refused,
        Err(crate::Error::RejectedConstraint { ref constraint, ref detail, .. })
            if constraint == "not_null" && detail.contains("'id'")
    ));
    assert!(
        refuse_null_key_assignment("c", &declared, &set("x", SqlExpr::Literal(SqlValue::Null)),)
            .is_ok()
    );
    assert!(
        refuse_null_key_assignment(
            "c",
            &declared,
            &set("id", SqlExpr::Literal(SqlValue::Int(2)))
        )
        .is_ok()
    );
}

#[test]
fn metadata_allows_null_pk_assignment_and_execute_refuses_23502() {
    let (mut ctx, _dir) = ctx_with_catalog();
    ctx.purpose = crate::control::planner::sql_plan_convert::PlanningPurpose::Metadata;
    let assignments = vec![("id".to_string(), SqlExpr::Literal(SqlValue::Null))];
    let keys = vec![SqlValue::String("k1".to_string())];
    convert_update(update_params("crdt_coll", &assignments, &keys, true, &ctx))
        .expect("Metadata allows NULL PK assignment placeholder on UPDATE");

    ctx.purpose = crate::control::planner::sql_plan_convert::PlanningPurpose::Execute;
    let err = convert_update(update_params("crdt_coll", &assignments, &keys, true, &ctx))
        .expect_err("Execute must refuse NULL PK assignment");
    assert!(
        matches!(
            err,
            crate::Error::RejectedConstraint { ref constraint, .. }
                if constraint == "not_null"
        ),
        "unexpected error: {err:?}"
    );
}

/// Rejects `false` for a key column, which leaves the moved row under its old
/// surrogate. Mutation: plan `assigns_key: false`.
#[test]
fn a_columnar_update_names_whether_it_assigns_a_key_column() {
    let (ctx, _dir) = ctx_with_catalog();
    for (column, expected) in [("id", true), ("note", false)] {
        let assignments = vec![(
            column.to_string(),
            SqlExpr::Literal(SqlValue::String("b".to_string())),
        )];
        let mut params = update_params("plain", &assignments, &[], false, &ctx);
        params.engine = &EngineType::Columnar;
        let tasks = convert_update(params).expect("plan the update");
        assert_eq!(tasks.len(), 1);
        let PhysicalPlan::Columnar(ColumnarOp::Update { assigns_key, .. }) = &tasks[0].plan else {
            panic!("expected a columnar update, got {:?}", tasks[0].plan);
        };
        assert_eq!(*assigns_key, expected, "column {column}");
    }
}
