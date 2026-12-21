use super::*;

fn sample() -> ContinuousAggregateNotApplied<'static> {
    ContinuousAggregateNotApplied {
        stage: "put_dispatch",
        database_id: 1,
        tenant_id: 2,
        aggregate: "hourly",
        error_class: "internal",
    }
}

#[test]
fn grouping_ignores_the_aggregate_identity() {
    let first = sample();
    let second = ContinuousAggregateNotApplied {
        database_id: 90,
        tenant_id: 91,
        aggregate: "other",
        ..first
    };
    assert_eq!(first.grouping_key(), second.grouping_key());
    assert_eq!(first.grouping_key(), "stage=put_dispatch;cause=internal");
}
