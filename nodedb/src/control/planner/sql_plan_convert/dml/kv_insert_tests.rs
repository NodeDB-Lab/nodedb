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
        &[None],
        KvInsertIntent::Put,
        &conflict,
        TenantId::new(1),
        &ctx(PlanningPurpose::Metadata),
    )
    .expect("Metadata allows NULL placeholder KV key");

    let err = convert_kv_insert(
        "rk",
        &single,
        &[None],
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
        &[None, None],
        KvInsertIntent::Insert,
        &[],
        TenantId::new(1),
        &ctx(PlanningPurpose::Metadata),
    )
    .expect("Metadata allows batch NULL placeholder KV keys");
}

#[test]
fn effective_ttl_applies_fixed_and_field_based_collection_policies() {
    use nodedb_types::KvTtlPolicy;

    let fixed = KvTtlPolicy::FixedDuration { duration_ms: 2_000 };
    assert_eq!(
        effective_ttl_ms(None, Some(&fixed), None, &[], 10_000),
        2_000
    );
    assert_eq!(
        effective_ttl_ms(Some(5), Some(&fixed), None, &[], 10_000),
        5_000,
        "explicit per-row ttl must override collection policy"
    );

    let field_based = KvTtlPolicy::FieldBased {
        field: "last_active".into(),
        offset_ms: 2_000,
    };
    let future_cols = vec![("last_active".to_string(), SqlValue::Int(15_000))];
    assert_eq!(
        effective_ttl_ms(None, Some(&field_based), None, &future_cols, 10_000),
        7_000
    );
    let past_cols = vec![("last_active".to_string(), SqlValue::Int(1_000))];
    assert_eq!(
        effective_ttl_ms(None, Some(&field_based), None, &past_cols, 10_000),
        1,
        "already-expired field-based ttl must clamp to 1ms, never 0 (infinite)"
    );
    // FieldBased policy naming the PK column resolves from key_col.
    let pk_val = SqlValue::Int(14_000);
    assert_eq!(
        effective_ttl_ms(
            None,
            Some(&field_based),
            Some(("last_active", &pk_val)),
            &[],
            10_000
        ),
        6_000
    );
    // Missing FieldBased field returns 0 so zero_ttl_for preserves existing TTL.
    assert_eq!(
        effective_ttl_ms(None, Some(&field_based), None, &[], 10_000),
        0
    );
    assert_eq!(effective_ttl_ms(None, None, None, &[], 10_000), 0);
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
        &[Some(60), None, Some(120)],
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

#[test]
fn upsert_distinguishes_omitted_ttl_from_explicit_zero_ttl() {
    let single = vec![(
        SqlValue::String("k1".into()),
        vec![("value".to_string(), SqlValue::String("v1".into()))],
    )];
    let preserved = convert_kv_insert(
        "cache",
        &single,
        &[None],
        KvInsertIntent::Put,
        &[],
        TenantId::new(1),
        &ctx(PlanningPurpose::Execute),
    )
    .expect("single-row upsert without ttl");
    assert!(matches!(
        &preserved[0].plan,
        PhysicalPlan::Kv(KvOp::BatchPut {
            intent: KvBatchIntent::UpsertPreserve { zero_ttls },
            ..
        }) if zero_ttls == &[KvZeroTtl::Preserve]
    ));

    let cleared = convert_kv_insert(
        "cache",
        &single,
        &[Some(0)],
        KvInsertIntent::Put,
        &[],
        TenantId::new(1),
        &ctx(PlanningPurpose::Execute),
    )
    .expect("single-row upsert with explicit ttl 0");
    assert!(matches!(
        &cleared[0].plan,
        PhysicalPlan::Kv(KvOp::Put { ttl_ms: 0, .. })
    ));
}

#[test]
fn kv_entry_value_encodes_timestamps_as_typed_instants() {
    use nodedb_types::{NdbDateTime, Value};

    let ts = NdbDateTime::from_micros(1_704_067_200_000_000);
    let body = kv_entry_value(&[
        ("x".into(), SqlValue::Timestamp(ts)),
        ("z".into(), SqlValue::Timestamptz(ts)),
    ])
    .expect("encode kv row");
    let Value::Object(map) = nodedb_types::value_from_msgpack(&body).expect("decode kv row") else {
        panic!("expected msgpack object");
    };
    assert_eq!(map.get("x"), Some(&Value::NaiveDateTime(ts)));
    assert_eq!(map.get("z"), Some(&Value::DateTime(ts)));
}
