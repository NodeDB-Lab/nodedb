use super::*;
use crate::control::planner::sql_plan_convert::PlanningPurpose;

fn ctx(purpose: PlanningPurpose) -> ConvertContext {
    ConvertContext {
        purpose,
        retention_registry: None,
        array_catalog: None,
        credentials: None,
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
    }
}

#[test]
fn metadata_allows_null_key_and_conflict_assignment_while_execute_refuses() {
    let single = vec![(
        SqlValue::Null,
        vec![("value".to_string(), SqlValue::String("v1".into()))],
    )];
    let conflict = vec![("key".to_string(), SqlExpr::Literal(SqlValue::Null))];

    convert_kv_insert(
        "rk",
        &single,
        &[0],
        KvInsertIntent::Put,
        &conflict,
        TenantId::new(1),
        &ctx(PlanningPurpose::Metadata),
    )
    .expect("Metadata allows NULL placeholder KV key");

    let err = convert_kv_insert(
        "rk",
        &single,
        &[0],
        KvInsertIntent::Insert,
        &[],
        TenantId::new(1),
        &ctx(PlanningPurpose::Execute),
    )
    .expect_err("Execute must still refuse NULL KV key");
    assert!(
        matches!(
            err,
            crate::Error::RejectedConstraint { ref constraint, .. }
                if constraint == "not_null"
        ),
        "unexpected error: {err:?}"
    );

    let batch = vec![
        (SqlValue::Null, vec![("value".to_string(), SqlValue::Null)]),
        (
            SqlValue::String("k2".into()),
            vec![("value".to_string(), SqlValue::Null)],
        ),
    ];
    convert_kv_insert(
        "rk",
        &batch,
        &[0, 0],
        KvInsertIntent::Insert,
        &[],
        TenantId::new(1),
        &ctx(PlanningPurpose::Metadata),
    )
    .expect("Metadata allows batch NULL placeholder KV keys");
}

#[test]
fn batch_insert_converts_per_row_ttl_secs_to_entry_ttls_ms() {
    let batch = vec![
        (
            SqlValue::String("k1".into()),
            vec![("value".to_string(), SqlValue::String("v1".into()))],
        ),
        (
            SqlValue::String("k2".into()),
            vec![("value".to_string(), SqlValue::String("v2".into()))],
        ),
        (
            SqlValue::String("k3".into()),
            vec![("value".to_string(), SqlValue::String("v3".into()))],
        ),
    ];
    let tasks = convert_kv_insert(
        "cache",
        &batch,
        &[60, 0, 120],
        KvInsertIntent::Insert,
        &[],
        TenantId::new(1),
        &ctx(PlanningPurpose::Execute),
    )
    .expect("convert batch insert");
    assert_eq!(tasks.len(), 1);
    match &tasks[0].plan {
        PhysicalPlan::Kv(KvOp::BatchPut { entry_ttls_ms, .. }) => {
            assert_eq!(entry_ttls_ms, &[60_000, 0, 120_000]);
        }
        other => panic!("expected BatchPut, got {other:?}"),
    }
}
