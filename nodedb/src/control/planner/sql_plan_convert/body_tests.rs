use super::*;
use crate::control::planner::sql_plan_convert::PlanningPurpose;
use nodedb_sql::types::SqlValue;

fn ctx() -> ConvertContext {
    ConvertContext {
        purpose: PlanningPurpose::Execute,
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

fn constant(x: i64) -> SqlPlan {
    SqlPlan::ConstantResult {
        columns: vec!["x".into()],
        values: vec![SqlValue::Int(x)],
        cast_types: vec![None],
        volatile: false,
    }
}

#[test]
fn union_all_body_lowers_to_one_set_op() {
    let body = SqlPlan::Union {
        inputs: vec![constant(1), constant(2)],
        distinct: false,
    };
    let plan =
        convert_body_to_single_plan(&body, TenantId::new(1), &ctx()).expect("union body lowers");
    match plan {
        PhysicalPlan::Query(QueryOp::SetOp {
            inputs,
            op,
            columns,
            ..
        }) => {
            assert_eq!(op, SetOpKind::UnionAll);
            assert_eq!(columns, vec![vec!["x".to_string()], vec!["x".to_string()]]);
            assert_eq!(inputs.len(), 2);
            for input in &inputs {
                assert!(matches!(
                    input,
                    PhysicalPlan::Query(QueryOp::ProviderScan { provider: None, .. })
                ));
            }
        }
        other => panic!("expected SetOp, got {other:?}"),
    }
}

#[test]
fn nested_set_ops_stay_one_relation() {
    let body = SqlPlan::Intersect {
        left: Box::new(SqlPlan::Union {
            inputs: vec![constant(1), constant(2)],
            distinct: true,
        }),
        right: Box::new(constant(2)),
        all: false,
    };
    let plan = convert_body_to_single_plan(&body, TenantId::new(1), &ctx())
        .expect("nested set-op body lowers");
    let PhysicalPlan::Query(QueryOp::SetOp {
        inputs,
        op,
        columns,
        computed,
    }) = plan
    else {
        panic!("expected SetOp");
    };
    assert_eq!(op, SetOpKind::Intersect);
    assert!(matches!(
        &inputs[0],
        PhysicalPlan::Query(QueryOp::SetOp {
            op: SetOpKind::UnionDistinct,
            ..
        })
    ));
    assert!(
        !PhysicalPlan::Query(QueryOp::SetOp {
            inputs,
            op,
            columns,
            computed,
        })
        .is_sharded_source()
    );
}
