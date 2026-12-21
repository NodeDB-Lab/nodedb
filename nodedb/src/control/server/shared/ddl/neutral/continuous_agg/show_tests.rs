use super::*;
use crate::engine::timeseries::continuous_agg::RefreshPolicy;

fn info(name: &str, rows: u64, stale: bool) -> AggregateInfo {
    AggregateInfo {
        name: name.into(),
        source: "metrics".into(),
        bucket_interval: "1m".into(),
        refresh_policy: RefreshPolicy::OnFlush,
        watermark_ts: i64::from(rows > 0),
        rows_aggregated: rows,
        materialized_buckets: rows,
        stale,
    }
}

#[test]
fn the_owning_core_wins_the_merge() {
    let merged = merge_by_name(vec![
        info("a", 0, false),
        info("a", 7, false),
        info("a", 0, true),
        info("b", 0, false),
    ]);
    assert_eq!(merged.len(), 2);
    assert_eq!(merged[0].rows_aggregated, 7);
    assert!(merged[0].stale, "a stale core marks the aggregate stale");
    assert_eq!(merged[1].name, "b");
}
