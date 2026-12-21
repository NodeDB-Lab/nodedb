use super::*;

const DAY: i64 = 86_400_000;

fn plan() -> TieringPlan {
    TieringPlan {
        raw_retain_ms: 7 * DAY as u64,
        tiers: vec![TierRead {
            tier_index: 1,
            aggregate: "_policy_p_tier1".into(),
            resolution_ms: 60_000,
            retain_ms: 0,
        }],
    }
}

#[test]
fn no_layout_is_raw_only() {
    let split = split_tiers(None, (0, 10), 100).expect("split");
    assert_eq!(split.raw_range, Some((0, 10)));
    assert!(split.tiers.is_empty());
}

#[test]
fn old_range_is_refused_for_raw_reads() {
    let now = 1_000 * DAY;
    let split = split_tiers(Some(&plan()), (0, now), now).expect("split");
    assert!(split.raw_range.is_some());
    assert_eq!(split.tiers.len(), 1);
    assert!(refuse_raw_read_of_tiers("m", &split).is_err());
}

#[test]
fn grouped_tier_read_is_refused() {
    let now = 1_000 * DAY;
    let split = split_tiers(Some(&plan()), (0, now), now).expect("split");
    let shape = TierMergeShape {
        group_by: &["host".to_string()],
        aggregates: &[("count".to_string(), "*".to_string())],
        bucket_interval_ms: 0,
        filter_predicates: &[],
        time_key: "ts",
        time_key_kind: crate::engine::timeseries::columnar_memtable::TimeKind::Millis,
        temporal: false,
    };
    assert!(refuse_unmergeable("m", &split.tiers[0], shape).is_err());
}

#[test]
fn stddev_tier_read_is_refused() {
    let now = 1_000 * DAY;
    let split = split_tiers(Some(&plan()), (0, now), now).expect("split");
    let shape = TierMergeShape {
        group_by: &[],
        aggregates: &[("ts_stddev".to_string(), "v".to_string())],
        bucket_interval_ms: 0,
        filter_predicates: &[],
        time_key: "ts",
        time_key_kind: crate::engine::timeseries::columnar_memtable::TimeKind::Millis,
        temporal: false,
    };
    assert!(refuse_unmergeable("m", &split.tiers[0], shape).is_err());
}

fn count_shape<'a>(filters: &'a [ScanFilter]) -> TierMergeShape<'a> {
    TierMergeShape {
        group_by: &[],
        aggregates: &[],
        bucket_interval_ms: 0,
        filter_predicates: filters,
        time_key: "ts",
        time_key_kind: crate::engine::timeseries::columnar_memtable::TimeKind::Millis,
        temporal: false,
    }
}

#[test]
fn unbounded_count_merges() {
    let now = 1_000 * DAY;
    let split = split_tiers(Some(&plan()), (i64::MIN, i64::MAX), now).expect("split");
    assert!(refuse_unmergeable("m", &split.tiers[0], count_shape(&[])).is_ok());
}

#[test]
fn bound_inside_a_tier_bucket_is_refused() {
    let now = 1_000 * DAY;
    let split = split_tiers(Some(&plan()), (1_000, i64::MAX), now).expect("split");
    assert!(refuse_unmergeable("m", &split.tiers[0], count_shape(&[])).is_err());
    let split = split_tiers(Some(&plan()), (60_000, i64::MAX), now).expect("split");
    assert!(refuse_unmergeable("m", &split.tiers[0], count_shape(&[])).is_ok());
}

#[test]
fn non_range_time_predicate_is_refused() {
    use crate::bridge::scan_filter::FilterOp;
    let now = 1_000 * DAY;
    let split = split_tiers(Some(&plan()), (i64::MIN, i64::MAX), now).expect("split");
    let filter = |op| ScanFilter {
        field: "ts".into(),
        op,
        value: nodedb_types::Value::Integer(5),
        clauses: Vec::new(),
        expr: None,
    };
    let ne = [filter(FilterOp::Ne)];
    assert!(refuse_unmergeable("m", &split.tiers[0], count_shape(&ne)).is_err());
    let gte = [filter(FilterOp::Gte)];
    assert!(refuse_unmergeable("m", &split.tiers[0], count_shape(&gte)).is_ok());

    let non_lowering = [
        ScanFilter {
            field: "ts".into(),
            op: FilterOp::Gte,
            value: nodedb_types::Value::String("not-a-date".into()),
            clauses: Vec::new(),
            expr: None,
        },
        ScanFilter {
            field: "ts".into(),
            op: FilterOp::Gt,
            value: nodedb_types::Value::Float(60_000.5),
            clauses: Vec::new(),
            expr: None,
        },
        ScanFilter {
            field: "ts".into(),
            op: FilterOp::Gte,
            value: nodedb_types::Value::Integer(60_000),
            clauses: Vec::new(),
            expr: Some(nodedb_query::expr::SqlExpr::Column("ts".into())),
        },
    ];
    for bad in non_lowering {
        assert!(refuse_unmergeable("m", &split.tiers[0], count_shape(&[bad])).is_err());
    }
}
