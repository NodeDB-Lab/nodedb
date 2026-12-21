use crate::engine::timeseries::continuous_agg::definition::RefreshPolicy;
use crate::engine::timeseries::continuous_agg::test_support::{
    T0, ad_hoc, exact_def, exact_rows, int_drain, loaded_manager, materialized,
};

#[test]
fn register_and_list() {
    let mgr = loaded_manager(vec![
        exact_def("metrics_1m", "metrics", "1m"),
        exact_def("metrics_1h", "metrics_1m", "1h"),
    ]);
    assert_eq!(mgr.aggregate_count(), 2);
    assert_eq!(mgr.list_aggregates(0, 1).len(), 2);
    assert!(mgr.list_aggregates(0, 2).is_empty());
}

/// A second register of the same definition keeps its state and folds
/// each partition once.
#[test]
fn repeated_register_keeps_state() {
    let mut mgr = loaded_manager(vec![exact_def("v_1m", "metrics", "1m")]);
    mgr.on_flush(0, 1, "metrics", "p1", &int_drain(&exact_rows()), T0);
    mgr.register(1, exact_def("v_1m", "metrics", "1m"));
    assert_eq!(
        mgr.get_watermark(0, 1, "v_1m").map(|w| w.rows_aggregated),
        Some(7)
    );
    assert_eq!(mgr.chain(0, 1, "metrics"), vec!["v_1m"]);
}

#[test]
fn unregister() {
    let mut mgr = loaded_manager(vec![exact_def("v_1m", "metrics", "1m")]);
    mgr.unregister(0, 1, "v_1m");
    assert_eq!(mgr.aggregate_count(), 0);
    assert!(mgr.chain(0, 1, "metrics").is_empty());
}

/// Late rows below the watermark fold exactly: the buckets equal one
/// pass over every row.
#[test]
fn late_rows_fold_exactly_without_recompute() {
    let mut mgr = loaded_manager(vec![exact_def("v_1m", "metrics", "1m")]);
    let rows = exact_rows();
    mgr.on_flush(0, 1, "metrics", "p1", &int_drain(&rows[3..5]), T0);
    mgr.on_flush(0, 1, "metrics", "p2", &int_drain(&rows[5..]), T0);
    mgr.on_flush(0, 1, "metrics", "p3", &int_drain(&rows[..3]), T0);
    let got = materialized(&mgr, "v_1m");
    assert_eq!(got, ad_hoc(&rows, 60_000));
    assert!(
        matches!(got[1].1[1], nodedb_types::Value::Decimal(_)),
        "{:?}",
        got[1].1[1]
    );
    assert_eq!(
        mgr.get_watermark(0, 1, "v_1m").map(|w| w.watermark_ts),
        Some(T0 + 3_600_000)
    );
}

/// A truncate of the source empties the aggregate, unloads it, and
/// leaves it registered.
#[test]
fn reset_for_source_empties_and_unloads() {
    let mut mgr = loaded_manager(vec![
        exact_def("v_1m", "metrics", "1m"),
        exact_def("v_1h", "v_1m", "1h"),
    ]);
    mgr.on_flush(0, 1, "metrics", "p1", &int_drain(&exact_rows()), T0);
    mgr.reset_for_source(0, 1, "metrics");
    for name in ["v_1m", "v_1h"] {
        assert!(
            mgr.get_materialized(0, 1, name)
                .expect("registered")
                .is_empty()
        );
        assert_eq!(
            mgr.get_watermark(0, 1, name).map(|w| w.rows_aggregated),
            Some(0)
        );
        assert!(!mgr.get_definition(0, 1, name).expect("registered").stale);
    }
    assert!(mgr.has_unloaded(0, 1, "metrics"));
    assert!(mgr.image_dirty(0, 1, "metrics"));
}

#[test]
fn retention_drops_old_buckets() {
    let mut def = exact_def("v_1m", "metrics", "1m");
    def.retention_period_ms = 600_000;
    let mut mgr = loaded_manager(vec![def]);
    mgr.on_flush(0, 1, "metrics", "p1", &int_drain(&exact_rows()), T0);
    let before = mgr
        .get_materialized(0, 1, "v_1m")
        .expect("registered")
        .len();
    assert_eq!(
        mgr.apply_retention(T0 + 15 * 60_000, 1, 9, 1),
        0,
        "another database's pass keeps these buckets"
    );
    let removed = mgr.apply_retention(T0 + 15 * 60_000, 1, 0, 1);
    assert!(removed > 0);
    assert!(
        mgr.get_materialized(0, 1, "v_1m")
            .expect("registered")
            .len()
            < before
    );
}

#[test]
fn invalidated_aggregate_takes_no_fold() {
    let mut mgr = loaded_manager(vec![exact_def("v_1m", "metrics", "1m")]);
    mgr.invalidate_for_source(0, 1, "metrics");
    assert!(mgr.get_definition(0, 1, "v_1m").expect("registered").stale);
    assert!(
        mgr.on_flush(0, 1, "metrics", "p1", &int_drain(&exact_rows()), T0)
            .is_empty()
    );
}

#[test]
fn time_range_query() {
    let mut mgr = loaded_manager(vec![exact_def("v_1m", "metrics", "1m")]);
    mgr.on_flush(0, 1, "metrics", "p1", &int_drain(&exact_rows()), T0);
    let hits = mgr
        .get_materialized_range(0, 1, "v_1m", T0, T0 + 60_000)
        .expect("registered");
    assert_eq!(hits.len(), 2);
    assert!(
        hits.iter()
            .all(|p| p.bucket_ts >= T0 && p.bucket_ts <= T0 + 60_000)
    );
}

#[test]
fn rollup_tier_equals_ad_hoc_over_raw_rows() {
    let mut tier2 = exact_def("v_1h", "v_1m", "1h");
    tier2.refresh_policy = RefreshPolicy::OnSeal;
    let mut mgr = loaded_manager(vec![exact_def("v_1m", "metrics", "1m"), tier2]);
    let rows = exact_rows();
    let refreshed = mgr.on_flush(0, 1, "metrics", "p1", &int_drain(&rows[4..]), T0);
    assert_eq!(refreshed, vec!["v_1m", "v_1h"]);
    mgr.on_flush(0, 1, "metrics", "p2", &int_drain(&rows[..4]), T0);
    assert_eq!(materialized(&mgr, "v_1m"), ad_hoc(&rows, 60_000));
    assert_eq!(materialized(&mgr, "v_1h"), ad_hoc(&rows, 3_600_000));
    assert_eq!(
        mgr.get_watermark(0, 1, "v_1h").map(|w| w.rows_aggregated),
        Some(7)
    );
}

#[test]
fn three_tier_chain_equals_ad_hoc() {
    let mut mgr = loaded_manager(vec![
        exact_def("a", "metrics", "1m"),
        exact_def("b", "a", "1m"),
        exact_def("c", "b", "1h"),
    ]);
    let rows = exact_rows();
    let refreshed = mgr.on_flush(0, 1, "metrics", "p1", &int_drain(&rows), T0);
    assert_eq!(refreshed, vec!["a", "b", "c"]);
    assert_eq!(materialized(&mgr, "b"), ad_hoc(&rows, 60_000));
    assert_eq!(materialized(&mgr, "c"), ad_hoc(&rows, 3_600_000));
}

/// Two aggregates sourced from each other have no root and take no fold.
#[test]
fn chain_that_loops_back_has_no_root() {
    let mgr = loaded_manager(vec![exact_def("x", "y", "1m"), exact_def("y", "x", "1m")]);
    assert_eq!(mgr.root_of(0, 1, "x"), None);
    assert!(mgr.tick_roots().is_empty());
}

#[test]
fn reregister_with_another_shape_drops_old_state() {
    let mut mgr = loaded_manager(vec![exact_def("v_1m", "metrics", "1m")]);
    mgr.on_flush(0, 1, "metrics", "p1", &int_drain(&exact_rows()), T0);
    mgr.register(1, exact_def("v_1m", "metrics", "5m"));
    assert!(
        mgr.get_materialized(0, 1, "v_1m")
            .expect("registered")
            .is_empty()
    );
    assert_eq!(
        mgr.get_watermark(0, 1, "v_1m").map(|w| w.rows_aggregated),
        Some(0)
    );
    assert!(mgr.has_unloaded(0, 1, "metrics"));
}

#[test]
fn invalidate_for_source_handles_qualified_root_and_downstream_tiers() {
    let mut tier1 = exact_def("v_1m", "metrics", "1m");
    tier1.database_id = 2;
    let mut tier2 = exact_def("v_1h", "v_1m", "1h");
    tier2.database_id = 2;
    let mut mgr = super::ContinuousAggregateManager::new();
    mgr.register(1, tier1);
    mgr.register(1, tier2);

    let qualified = super::super::fold::storage_root(2, "metrics");
    assert_ne!(qualified, "metrics");
    mgr.invalidate_for_source(2, 1, &qualified);
    assert!(mgr.get_definition(2, 1, "v_1m").expect("tier1").stale);
    assert!(mgr.get_definition(2, 1, "v_1h").expect("tier2").stale);
}
