use super::*;

#[test]
fn a_plan_carries_the_decision_as_read() {
    let op = RetentionOp::TimeseriesPartitions {
        collection: "metrics".to_string(),
        max_age_ms: 10,
        decided_ms: 1_000,
    };
    let PhysicalPlan::Meta(MetaOp::EnforceTimeseriesRetention {
        max_age_ms,
        decided_ms,
        ..
    }) = op.plan(TenantId::new(1), DatabaseId::new(2), Vec::new())
    else {
        panic!("a timeseries drop plans its enforcement");
    };
    assert_eq!((max_age_ms, decided_ms), (10, 1_000));
}

#[test]
fn only_a_tenants_aggregate_pass_names_no_object() {
    assert_eq!(
        RetentionOp::ContinuousAggregates { decided_ms: 1 }.object(),
        None
    );
    let array = RetentionOp::TemporalArray {
        array: "cells".to_string(),
        cutoff_system_ms: 1,
    };
    assert_eq!(array.object(), Some("cells"));
}
