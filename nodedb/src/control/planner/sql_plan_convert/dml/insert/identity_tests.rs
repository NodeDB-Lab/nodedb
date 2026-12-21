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
fn metadata_allows_null_or_absent_declared_pk_and_execute_refuses_23502() {
    let key = CollectionKey::from_bare(crate::types::DatabaseId::DEFAULT, "r");
    let null_row = vec![
        ("id".to_string(), SqlValue::Null),
        ("n".to_string(), SqlValue::Int(1)),
    ];
    let absent_row = vec![("n".to_string(), SqlValue::Int(1))];

    for row in [&null_row, &absent_row] {
        let meta = resolve_doc_identity_with_declared(
            &ctx(PlanningPurpose::Metadata),
            key,
            "id",
            Some("id"),
            row,
        )
        .expect("Metadata skips declared-PK NOT NULL refusal for placeholders");
        assert_eq!(meta.1, Surrogate::ZERO);

        let err = resolve_doc_identity_with_declared(
            &ctx(PlanningPurpose::Execute),
            key,
            "id",
            Some("id"),
            row,
        )
        .expect_err("Execute must still enforce NOT NULL on declared PK");
        assert!(
            matches!(
                err,
                crate::Error::RejectedConstraint { ref constraint, .. }
                    if constraint == "not_null"
            ),
            "unexpected error: {err:?}"
        );
    }
}

#[test]
fn metadata_allows_missing_composite_pk_and_execute_refuses_23502() {
    let key = CollectionKey::from_bare(crate::types::DatabaseId::DEFAULT, "rc");
    let composite = vec!["region".to_string(), "id".to_string()];
    let null_row = vec![
        ("region".to_string(), SqlValue::String("eu".into())),
        ("id".to_string(), SqlValue::Null),
    ];
    let refs = [&null_row];

    let meta = columnar_row_surrogates(
        &ctx(PlanningPurpose::Metadata),
        key,
        &refs,
        "id",
        None,
        &composite,
    )
    .expect("Metadata allows missing composite key placeholder");
    assert_eq!(meta, vec![Surrogate::ZERO]);

    let err = columnar_row_surrogates(
        &ctx(PlanningPurpose::Execute),
        key,
        &refs,
        "id",
        None,
        &composite,
    )
    .expect_err("Execute must refuse missing composite key part");
    assert!(
        matches!(
            err,
            crate::Error::RejectedConstraint { ref constraint, .. }
                if constraint == "not_null"
        ),
        "unexpected error: {err:?}"
    );
}
