// SPDX-License-Identifier: Apache-2.0

//! Unit tests for session-function resolution and plan-cache eligibility.

use nodedb_crs::CrsContext;
use nodedb_query::functions::SessionEvalContext;
use nodedb_types::DatabaseId;

use super::*;
use crate::TemporalScope;
use crate::catalog::{SqlCatalog, SqlCatalogError};
use crate::types::{
    CollectionInfo, ColumnInfo, EngineType, Filter, FilterExpr, PlanCacheEligibility, SqlDataType,
    SqlExpr, SqlPlan, SqlValue,
};
use crate::{plan_sql_with_eligibility, plan_sql_with_params};

struct SessionCatalog {
    session: SessionEvalContext,
}

impl SessionCatalog {
    fn new(session: SessionEvalContext) -> Self {
        Self { session }
    }
}

fn col(
    name: &str,
    data_type: SqlDataType,
    is_primary_key: bool,
    default: Option<&str>,
) -> ColumnInfo {
    ColumnInfo {
        name: name.into(),
        data_type,
        nullable: !is_primary_key,
        is_primary_key,
        default: default.map(str::to_owned),
        raw_type: None,
        int_width: None,
        float_width: None,
    }
}

impl SqlCatalog for SessionCatalog {
    fn get_collection(
        &self,
        _: DatabaseId,
        name: &str,
    ) -> std::result::Result<Option<CollectionInfo>, SqlCatalogError> {
        let info = match name {
            "audit" => CollectionInfo {
                name: "audit".into(),
                engine: EngineType::DocumentStrict,
                columns: vec![
                    col("id", SqlDataType::String, true, None),
                    col("who", SqlDataType::String, false, Some("current_user")),
                    col("note", SqlDataType::String, false, None),
                ],
                primary_key: Some("id".into()),
                has_auto_tier: false,
                indexes: Vec::new(),
                bitemporal: false,
                primary: nodedb_types::PrimaryEngine::Document,
                vector_primary: None,
                partition_strategy: nodedb_types::PartitionStrategy::CollectionHomed,
                open_schema: false,
                text_indexes: None,
                vector_indexes: None,
            },
            "own_col" => CollectionInfo {
                name: "own_col".into(),
                engine: EngineType::Columnar,
                columns: vec![
                    col("id", SqlDataType::String, true, None),
                    col("owner", SqlDataType::String, false, Some("current_user")),
                    col("note", SqlDataType::String, false, None),
                ],
                primary_key: Some("id".into()),
                has_auto_tier: false,
                indexes: Vec::new(),
                bitemporal: false,
                primary: nodedb_types::PrimaryEngine::Document,
                vector_primary: None,
                partition_strategy: nodedb_types::PartitionStrategy::CollectionHomed,
                open_schema: false,
                text_indexes: None,
                vector_indexes: None,
            },
            "own_kv" => CollectionInfo {
                name: "own_kv".into(),
                engine: EngineType::KeyValue,
                columns: vec![
                    col("id", SqlDataType::String, true, None),
                    col("owner", SqlDataType::String, false, Some("current_user")),
                ],
                primary_key: Some("id".into()),
                has_auto_tier: false,
                indexes: Vec::new(),
                bitemporal: false,
                primary: nodedb_types::PrimaryEngine::Document,
                vector_primary: None,
                partition_strategy: nodedb_types::PartitionStrategy::CollectionHomed,
                open_schema: false,
                text_indexes: None,
                vector_indexes: None,
            },
            "shadowed" => CollectionInfo {
                name: "shadowed".into(),
                engine: EngineType::DocumentStrict,
                columns: vec![
                    col("id", SqlDataType::String, true, None),
                    col("user", SqlDataType::String, false, None),
                ],
                primary_key: Some("id".into()),
                has_auto_tier: false,
                indexes: Vec::new(),
                bitemporal: false,
                primary: nodedb_types::PrimaryEngine::Document,
                vector_primary: None,
                partition_strategy: nodedb_types::PartitionStrategy::CollectionHomed,
                open_schema: false,
                text_indexes: None,
                vector_indexes: None,
            },
            _ => return Ok(None),
        };
        Ok(Some(info))
    }

    fn session_context(&self) -> SessionEvalContext {
        self.session.clone()
    }
}

#[test]
fn resolves_all_session_functions_and_ignores_columns() {
    let session = SessionEvalContext::default()
        .with_current_user("u2")
        .with_session_user("login_u")
        .with_current_database("d2")
        .with_client_encoding("LATIN1");
    let crs = CrsContext::builtin_only();

    let cases = [
        ("current_user", "u2"),
        ("current_role", "u2"),
        ("user", "u2"),
        ("session_user", "login_u"),
        ("current_catalog", "d2"),
        ("current_database", "d2"),
        ("pg_client_encoding", "LATIN1"),
    ];
    for (name, expected) in cases {
        let mut expr = SqlExpr::Function {
            name: name.into(),
            args: Vec::new(),
            distinct: false,
        };
        assert!(resolve_session_expr(&mut expr, &session, &crs));
        assert!(
            matches!(&expr, SqlExpr::Literal(SqlValue::String(s)) if s == expected),
            "expected literal {expected}, got {expr:?}"
        );
    }

    let mut col_expr = SqlExpr::Column {
        table: None,
        name: "user".into(),
    };
    assert!(!resolve_session_expr(&mut col_expr, &session, &crs));
    assert!(matches!(col_expr, SqlExpr::Column { .. }));
}

#[test]
fn resolves_nested_binary_and_function_expressions_on_both_sides() {
    let session = SessionEvalContext::default()
        .with_current_user("u2")
        .with_current_database("d2");
    let crs = CrsContext::builtin_only();
    let mut expr = SqlExpr::BinaryOp {
        left: Box::new(SqlExpr::Function {
            name: "current_user".into(),
            args: Vec::new(),
            distinct: false,
        }),
        op: crate::types::BinaryOp::Concat,
        right: Box::new(SqlExpr::Function {
            name: "current_database".into(),
            args: Vec::new(),
            distinct: false,
        }),
    };
    assert!(resolve_session_expr(&mut expr, &session, &crs));
    let SqlExpr::BinaryOp { left, right, .. } = expr else {
        panic!("expected binary op");
    };
    assert!(matches!(left.as_ref(), SqlExpr::Literal(SqlValue::String(s)) if s == "u2"));
    assert!(matches!(right.as_ref(), SqlExpr::Literal(SqlValue::String(s)) if s == "d2"));
}

#[test]
fn resolves_session_in_scan_update_and_delete_plans() {
    let session = SessionEvalContext::default().with_current_user("u2");
    let crs = CrsContext::builtin_only();

    let mut scan = SqlPlan::Scan {
        collection: "own".into(),
        alias: None,
        engine: EngineType::Columnar,
        filters: vec![Filter {
            expr: FilterExpr::Expr(SqlExpr::BinaryOp {
                left: Box::new(SqlExpr::Column {
                    table: None,
                    name: "owner".into(),
                }),
                op: crate::types::BinaryOp::Eq,
                right: Box::new(SqlExpr::Function {
                    name: "current_user".into(),
                    args: Vec::new(),
                    distinct: false,
                }),
            }),
        }],
        projection: Vec::new(),
        sort_keys: Vec::new(),
        limit: None,
        offset: 0,
        distinct: false,
        window_functions: Vec::new(),
        temporal: TemporalScope::default(),
    };
    assert!(resolve_session_in_plan_mut(&mut scan, &session, &crs));
    assert!(!resolve_session_in_plan_mut(&mut scan, &session, &crs));
}

#[test]
fn plan_sql_with_eligibility_substitutes_session_and_disables_caching() {
    let cat_u2 = SessionCatalog::new(
        SessionEvalContext::default()
            .with_current_user("u2")
            .with_session_user("s_u2")
            .with_current_database("d2")
            .with_client_encoding("LATIN1"),
    );

    let batch = plan_sql_with_eligibility(
        "SELECT current_user, session_user, current_role, user, current_catalog, \
         current_database(), pg_client_encoding(), pg_encoding_to_char(6)",
        &cat_u2,
    )
    .expect("plans");
    assert_eq!(batch.cache_eligibility, PlanCacheEligibility::DataDependent);
    let SqlPlan::ConstantResult {
        values, volatile, ..
    } = &batch.plans[0]
    else {
        panic!("expected ConstantResult");
    };
    assert!(*volatile);
    assert_eq!(
        values,
        &[
            SqlValue::String("u2".into()),
            SqlValue::String("s_u2".into()),
            SqlValue::String("u2".into()),
            SqlValue::String("u2".into()),
            SqlValue::String("d2".into()),
            SqlValue::String("d2".into()),
            SqlValue::String("LATIN1".into()),
            SqlValue::String("UTF8".into()),
        ]
    );

    let imm = plan_sql_with_eligibility("SELECT pg_encoding_to_char(6)", &cat_u2).expect("plans");
    assert_eq!(imm.cache_eligibility, PlanCacheEligibility::Cacheable);

    let scan_batch =
        plan_sql_with_eligibility("SELECT id FROM own_col WHERE current_user = owner", &cat_u2)
            .expect("plans");
    assert_eq!(
        scan_batch.cache_eligibility,
        PlanCacheEligibility::DataDependent
    );
    let SqlPlan::Scan { filters, .. } = &scan_batch.plans[0] else {
        panic!("expected Scan");
    };
    assert_eq!(filters.len(), 1);

    let del_batch =
        plan_sql_with_eligibility("DELETE FROM own_kv WHERE id = current_user", &cat_u2)
            .expect("plans");
    assert_eq!(
        del_batch.cache_eligibility,
        PlanCacheEligibility::DataDependent
    );
    let SqlPlan::Delete { target_keys, .. } = &del_batch.plans[0] else {
        panic!("expected Delete");
    };
    assert_eq!(target_keys, &[SqlValue::String("u2".into())]);

    let ins_batch = plan_sql_with_eligibility(
        "INSERT INTO audit (id, note) VALUES (current_user, 'hi')",
        &cat_u2,
    )
    .expect("plans");
    assert_eq!(
        ins_batch.cache_eligibility,
        PlanCacheEligibility::DataDependent
    );
    let SqlPlan::Insert(ins_plan) = &ins_batch.plans[0] else {
        panic!("expected Insert");
    };
    assert!(ins_plan.volatile_defaults);
    assert!(ins_plan.rows[0].contains(&("id".to_string(), SqlValue::String("u2".into()))));
    assert!(ins_plan.rows[0].contains(&("who".to_string(), SqlValue::String("u2".into()))));

    let kv_batch =
        plan_sql_with_eligibility("INSERT INTO own_kv (id) VALUES (current_user)", &cat_u2)
            .expect("plans");
    assert_eq!(
        kv_batch.cache_eligibility,
        PlanCacheEligibility::DataDependent
    );
    let SqlPlan::KvInsert(kv_plan) = &kv_batch.plans[0] else {
        panic!("expected KvInsert");
    };
    assert!(kv_plan.volatile_defaults);
    assert_eq!(kv_plan.entries[0].0, SqlValue::String("u2".into()));

    let upd_batch = plan_sql_with_eligibility(
        "UPDATE own_col SET note = current_user WHERE id = current_user",
        &cat_u2,
    )
    .expect("plans");
    assert_eq!(
        upd_batch.cache_eligibility,
        PlanCacheEligibility::DataDependent
    );

    let shadow_batch =
        plan_sql_with_eligibility("SELECT \"user\" FROM shadowed", &cat_u2).expect("plans");
    assert_eq!(
        shadow_batch.cache_eligibility,
        PlanCacheEligibility::Cacheable
    );

    let param_plans =
        plan_sql_with_params("SELECT current_database()", &[], &cat_u2).expect("param plans");
    let SqlPlan::ConstantResult { values, .. } = &param_plans[0] else {
        panic!("expected ConstantResult");
    };
    assert_eq!(values, &[SqlValue::String("d2".into())]);
}

#[test]
fn jwt_claim_substitutes_and_marks_plan_data_dependent() {
    use std::collections::HashMap;
    use std::sync::Arc;

    let mut claims = HashMap::new();
    claims.insert("org_id".into(), serde_json::json!("org_9"));
    claims.insert(
        "custom".into(),
        serde_json::json!({ "region": "eu-west-1" }),
    );
    let session = SessionEvalContext::default().with_jwt_claims(Some(Arc::new(claims)));
    let cat = SessionCatalog::new(session);

    let batch = plan_sql_with_eligibility(
        "SELECT jwt_claim('custom.region'), jwt_claim('org_id'), jwt_claim('absent')",
        &cat,
    )
    .expect("plans");
    assert_eq!(batch.cache_eligibility, PlanCacheEligibility::DataDependent);
    let SqlPlan::ConstantResult { values, .. } = &batch.plans[0] else {
        panic!("expected ConstantResult");
    };
    assert_eq!(
        values,
        &[
            SqlValue::String("eu-west-1".into()),
            SqlValue::String("org_9".into()),
            SqlValue::Null,
        ]
    );
}
