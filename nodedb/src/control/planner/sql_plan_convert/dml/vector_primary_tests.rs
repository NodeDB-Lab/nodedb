use super::*;
use nodedb_sql::types::VectorPrimaryRow;
use nodedb_types::VectorQuantization;

fn make_ctx(max_vector_dim: u32) -> ConvertContext {
    ConvertContext {
        purpose: super::super::super::convert::PlanningPurpose::Execute,
        retention_registry: None,
        array_catalog: None,
        credentials: None,
        surrogate_assigner: crate::control::planner::sql_plan_convert::test_support::test_assigner(
        ),
        bitemporal_retention_registry: None,
        max_vector_dim,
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
    }
}

fn row(dim: usize, id: &str) -> VectorPrimaryRow {
    let mut payload_fields = std::collections::HashMap::new();
    payload_fields.insert("id".to_string(), SqlValue::String(id.to_string()));
    VectorPrimaryRow {
        vector: vec![0.0f32; dim],
        payload_fields,
    }
}

fn cfg() -> VectorPrimaryCfg<'static> {
    VectorPrimaryCfg {
        field: "emb",
        quantization: VectorQuantization::None,
        storage_dtype: nodedb_types::VectorStorageDtype::F32,
        payload_indexes: &[],
    }
}

fn convert(
    ctx: &ConvertContext,
    rows: &[VectorPrimaryRow],
    intent: VectorPrimaryInsertIntent,
) -> crate::Result<Vec<PhysicalTask>> {
    convert_vector_primary_insert(VectorPrimaryInsertArgs {
        collection: "vecs",
        cfg: &cfg(),
        rows,
        intent,
        on_conflict_updates: &[],
        primary_key: "id",
        tenant_id: crate::types::TenantId::new(1),
        ctx,
    })
}

#[test]
fn tenant_vector_dim_under_bound_succeeds() {
    let ctx = make_ctx(128);
    let rows = vec![row(64, "a"), row(128, "b")];
    let result = convert(&ctx, &rows, VectorPrimaryInsertIntent::Insert);
    assert!(result.is_ok(), "dimensions under/at cap must succeed");
}

#[test]
fn tenant_vector_dim_exceeded_rejected() {
    let ctx = make_ctx(64);
    let rows = vec![row(65, "a")];
    let result = convert(&ctx, &rows, VectorPrimaryInsertIntent::Insert);
    match result {
        Err(crate::Error::TenantVectorDimExceeded { dim, limit }) => {
            assert_eq!(dim, 65);
            assert_eq!(limit, 64);
        }
        other => panic!("expected TenantVectorDimExceeded, got {other:?}"),
    }
}

#[test]
fn tenant_vector_dim_zero_means_unlimited() {
    let ctx = make_ctx(0);
    let rows = vec![row(99999, "a")];
    let result = convert(&ctx, &rows, VectorPrimaryInsertIntent::Insert);
    assert!(result.is_ok(), "limit=0 means unlimited, must succeed");
}

/// The row's primary key, not its vector, is the identity carried to the
/// Data Plane: two rows with the same vector and different keys are two
/// rows, and the key bytes travel for followers to bind. Both rows ride
/// one page, so the statement is one task.
#[test]
fn identity_is_the_primary_key_not_the_vector() {
    let ctx = make_ctx(0);
    let rows = vec![row(3, "r1"), row(3, "r2")];
    let tasks = convert(&ctx, &rows, VectorPrimaryInsertIntent::Insert).expect("convert");
    assert_eq!(tasks.len(), 1, "one task for the statement");
    let keys: Vec<Vec<u8>> = match &tasks[0].plan {
        PhysicalPlan::Vector(VectorOp::DirectBatchWrite { intent, rows, .. }) => {
            assert_eq!(*intent, VectorDirectWriteIntent::Insert);
            rows.iter().map(|row| row.pk_bytes.clone()).collect()
        }
        other => panic!("expected DirectBatchWrite, got {other:?}"),
    };
    assert_eq!(keys, vec![b"r1".to_vec(), b"r2".to_vec()]);
}

#[test]
fn intent_selects_the_physical_op() {
    let ctx = make_ctx(0);
    let rows = vec![row(3, "r1")];
    let absent = convert(&ctx, &rows, VectorPrimaryInsertIntent::InsertIfAbsent).expect("convert");
    assert!(matches!(
        absent[0].plan,
        PhysicalPlan::Vector(VectorOp::DirectInsertIfAbsent { .. })
    ));
    let upsert = convert(&ctx, &rows, VectorPrimaryInsertIntent::Upsert).expect("convert");
    assert!(matches!(
        upsert[0].plan,
        PhysicalPlan::Vector(VectorOp::DirectUpsert { .. })
    ));
}

/// With no primary-key equality the WHERE clause travels as a predicate
/// for the Data Plane to resolve against the sidecar rows.
#[test]
fn delete_without_point_keys_carries_the_predicate() {
    let ctx = make_ctx(0);
    let tasks = convert_vector_primary_delete(
        "vecs",
        "emb",
        &[],
        &[],
        crate::types::TenantId::new(1),
        &ctx,
    )
    .expect("convert");
    assert!(matches!(
        &tasks[0].plan,
        PhysicalPlan::Vector(VectorOp::DirectDelete {
            targets: VectorWriteTargets::Predicate(bytes),
            ..
        }) if bytes.is_empty()
    ));
}

#[test]
fn metadata_allows_placeholder_conflict_assignment_to_key() {
    let mut ctx = make_ctx(0);
    ctx.purpose = crate::control::planner::sql_plan_convert::PlanningPurpose::Metadata;
    let rows = vec![VectorPrimaryRow {
        vector: Vec::new(),
        payload_fields: std::collections::HashMap::from([("id".to_string(), SqlValue::Null)]),
    }];
    let conflict = vec![("id".to_string(), SqlExpr::Literal(SqlValue::Null))];
    convert_vector_primary_insert(VectorPrimaryInsertArgs {
        collection: "vecs",
        cfg: &cfg(),
        rows: &rows,
        intent: VectorPrimaryInsertIntent::Upsert,
        on_conflict_updates: &conflict,
        primary_key: "id",
        tenant_id: crate::types::TenantId::new(1),
        ctx: &ctx,
    })
    .expect("Metadata skips conflict key assignment check for placeholders");

    ctx.purpose = crate::control::planner::sql_plan_convert::PlanningPurpose::Execute;
    let err = convert_vector_primary_insert(VectorPrimaryInsertArgs {
        collection: "vecs",
        cfg: &cfg(),
        rows: &rows,
        intent: VectorPrimaryInsertIntent::Upsert,
        on_conflict_updates: &conflict,
        primary_key: "id",
        tenant_id: crate::types::TenantId::new(1),
        ctx: &ctx,
    })
    .expect_err("Execute must still enforce NOT NULL on conflict key assignment");
    assert!(matches!(
        err,
        crate::Error::RejectedConstraint { ref constraint, .. } if constraint == "not_null"
    ));
}
