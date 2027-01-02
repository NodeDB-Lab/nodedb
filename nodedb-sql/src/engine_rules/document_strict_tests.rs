use super::*;
use crate::error::SqlError;
use crate::temporal::{TemporalScope, ValidTime};
use nodedb_types::SystemTimeScope;

fn aggregate_params(bitemporal: bool, temporal: TemporalScope) -> AggregateParams {
    AggregateParams {
        collection: "docs".into(),
        alias: None,
        filters: Vec::new(),
        group_by: Vec::new(),
        aggregates: Vec::new(),
        having: Vec::new(),
        limit: 0,
        time_bucket: None,
        grouping_sets: None,
        columns: Vec::new(),
        hidden_aggregates: false,
        input_joins: false,
        has_auto_tier: false,
        bitemporal,
        temporal,
        time_key: None,
        indexes: Vec::new(),
    }
}

#[test]
fn aggregate_requires_bitemporal_for_valid_time() {
    for valid_time in [ValidTime::At(1000), ValidTime::Range(100, 200)] {
        let scope = TemporalScope {
            system_time: SystemTimeScope::Current,
            valid_time,
        };
        let err = StrictRules
            .plan_aggregate(aggregate_params(false, scope))
            .unwrap_err();
        assert!(
            matches!(err, SqlError::Unsupported { ref detail } if detail.contains("FOR VALID_TIME")),
            "expected Unsupported mentioning FOR VALID_TIME, got {err:?}"
        );
        assert!(
            StrictRules
                .plan_aggregate(aggregate_params(true, scope))
                .is_ok()
        );
    }

    let sys_only = TemporalScope {
        system_time: SystemTimeScope::AsOf(1000),
        valid_time: ValidTime::Any,
    };
    assert!(
        StrictRules
            .plan_aggregate(aggregate_params(false, sys_only))
            .is_ok()
    );
}

#[test]
fn ungrouped_count_star_over_ready_index_uses_index_lookup() {
    let mut p = aggregate_params(false, TemporalScope::default());
    p.indexes = vec![IndexSpec {
        name: "idx_k".into(),
        field: "$.k".into(),
        unique: false,
        case_insensitive: false,
        state: IndexState::Ready,
        predicate: None,
    }];
    p.filters = vec![Filter {
        expr: FilterExpr::Comparison {
            field: "k".into(),
            op: CompareOp::Eq,
            value: SqlValue::Int(42),
        },
    }];
    let plan = StrictRules.plan_aggregate(p).expect("plan aggregate");
    assert!(
        matches!(
            plan,
            SqlPlan::Aggregate { ref input, .. } if matches!(**input, SqlPlan::DocumentIndexLookup(_))
        ),
        "expected Aggregate over DocumentIndexLookup, got {plan:?}"
    );
}
