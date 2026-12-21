use super::*;
use crate::engine::timeseries::continuous_agg::definition::{
    AggFunction, AggregateExpr, ContinuousAggregateDef, RefreshPolicy,
};
use crate::engine::timeseries::continuous_agg::test_support::{
    T0, ad_hoc, exact_def, exact_rows, int_drain, loaded_manager, materialized,
};

const P1: FoldTarget<'static> = FoldTarget {
    database_id: 0,
    tenant_id: 1,
    root: "metrics",
    partition: "p1",
};

/// A collection of a named database carries a qualified storage name, and
/// its definition carries the catalog name. A flush and a tick meet on one
/// root, so a fold and a refresh cut complete there.
#[test]
fn a_named_databases_root_folds_under_its_storage_name() {
    const DB: u64 = 1200;
    const ROOT: &str = "1200/metrics";
    let mut minute = exact_def("v_1m", "metrics", "1m");
    minute.database_id = DB;
    let mut hour = exact_def("v_1h", "v_1m", "1h");
    hour.database_id = DB;
    let mut mgr = loaded_manager(vec![minute, hour]);
    assert_eq!(mgr.root_of(DB, 1, "v_1h").as_deref(), Some(ROOT));
    assert_eq!(mgr.chain(DB, 1, ROOT), vec!["v_1m", "v_1h"]);
    let rows = exact_rows();
    assert_eq!(
        mgr.on_flush(DB, 1, ROOT, "p1", &int_drain(&rows), T0),
        vec!["v_1m", "v_1h"]
    );
    assert!(
        !mgr.needs_fold(DB, 1, ROOT, "p1", FoldScope::Tick),
        "the tick owes the root nothing"
    );
    assert_eq!(
        mgr.get_watermark(DB, 1, "v_1m").map(|w| w.rows_aggregated),
        Some(7)
    );
}

#[test]
fn a_partition_folds_once_per_tier() {
    let mut mgr = loaded_manager(vec![exact_def("v_1m", "metrics", "1m")]);
    let rows = exact_rows();
    let drain = int_drain(&rows);
    assert_eq!(
        mgr.on_flush(0, 1, "metrics", "p1", &drain, T0),
        vec!["v_1m"]
    );
    assert!(mgr.on_flush(0, 1, "metrics", "p1", &drain, T0).is_empty());
    assert_eq!(materialized(&mgr, "v_1m"), ad_hoc(&rows, 60_000));
    assert_eq!(
        mgr.get_watermark(0, 1, "v_1m").map(|w| w.rows_aggregated),
        Some(7)
    );
}

#[test]
fn unloaded_tier_takes_no_flush() {
    let mut mgr = ContinuousAggregateManager::new();
    mgr.register(1, exact_def("v_1m", "metrics", "1m"));
    let drain = int_drain(&exact_rows());
    assert!(mgr.on_flush(0, 1, "metrics", "p1", &drain, T0).is_empty());
    assert!(mgr.has_unloaded(0, 1, "metrics"));
    assert_eq!(mgr.tick_roots(), vec![(0, 1, "metrics".to_string())]);
}

#[test]
fn tenants_never_share_an_aggregate() {
    let mut mgr = loaded_manager(vec![exact_def("v_1m", "metrics", "1m")]);
    mgr.register(2, exact_def("v_1m", "metrics", "1m"));
    let drain = int_drain(&exact_rows());
    mgr.on_flush(0, 1, "metrics", "p1", &drain, T0);
    assert_eq!(
        mgr.get_watermark(0, 2, "v_1m").map(|w| w.rows_aggregated),
        Some(0)
    );
    mgr.unregister(0, 2, "v_1m");
    assert!(mgr.get_definition(0, 1, "v_1m").is_some());
}

#[test]
fn downstream_keeps_history_after_upstream_bucket_retention() {
    let mut minute = exact_def("v_1m", "metrics", "1m");
    minute.retention_period_ms = 600_000;
    let mut mgr = loaded_manager(vec![minute, exact_def("v_1h", "v_1m", "1h")]);
    let rows = exact_rows();
    mgr.on_flush(0, 1, "metrics", "p1", &int_drain(&rows[..3]), T0);
    mgr.apply_retention(T0 + 3_600_000 + 700_000, 1, 0, 1);
    mgr.on_flush(0, 1, "metrics", "p2", &int_drain(&rows[3..]), T0);
    assert_eq!(materialized(&mgr, "v_1h"), ad_hoc(&rows, 3_600_000));
}

#[test]
fn a_tier_registered_later_folds_from_partition_rows() {
    let mut mgr = loaded_manager(vec![exact_def("v_1m", "metrics", "1m")]);
    let rows = exact_rows();
    let drain = int_drain(&rows);
    mgr.on_flush(0, 1, "metrics", "p1", &drain, T0);
    mgr.register(1, exact_def("v_1h", "v_1m", "1h"));
    mgr.loaded.insert((0, 1, "v_1h".to_string()));
    assert!(mgr.needs_fold(0, 1, "metrics", "p1", FoldScope::AtFlush));
    let folded = mgr.fold_into_chain(P1, &RefreshSource::of_drain(&drain), FoldScope::AtFlush, T0);
    assert_eq!(folded, vec!["v_1h"]);
    assert_eq!(materialized(&mgr, "v_1m"), ad_hoc(&rows, 60_000));
    assert_eq!(materialized(&mgr, "v_1h"), ad_hoc(&rows, 3_600_000));
}

/// A cut tier takes no flush and no tick fold until a cut names the
/// partition.
#[test]
fn manual_and_periodic_tiers_fold_only_at_cuts() {
    let mut manual = exact_def("v_manual", "metrics", "1m");
    manual.refresh_policy = RefreshPolicy::Manual;
    let mut periodic = exact_def("v_periodic", "metrics", "1m");
    periodic.refresh_policy = RefreshPolicy::Periodic(60_000);
    let mut mgr = loaded_manager(vec![manual, periodic]);
    let drain = int_drain(&exact_rows());
    assert!(mgr.on_flush(0, 1, "metrics", "p1", &drain, T0).is_empty());
    assert!(!mgr.needs_fold(0, 1, "metrics", "p1", FoldScope::Tick));
    assert!(mgr.tick_roots().is_empty());

    let cut = nodedb_physical::physical_plan::RefreshCut {
        aggregate: "v_manual".into(),
        incarnation: exact_def("v_manual", "metrics", "1m").incarnation,
        refresh_id: 1,
        periodic: false,
    };
    mgr.apply_cut(0, 1, "metrics", &cut, &["p1".to_string()]);
    assert_eq!(mgr.tick_roots(), vec![(0, 1, "metrics".to_string())]);
    let folded = mgr.fold_into_chain(P1, &RefreshSource::of_drain(&drain), FoldScope::Tick, T0);
    assert_eq!(folded, vec!["v_manual"]);
    mgr.finish_tick(0, 1, "metrics");
    assert!(mgr.tick_roots().is_empty());
}

#[test]
fn group_by_tag_keeps_its_group_across_flushes() {
    use crate::engine::timeseries::columnar_memtable::{
        ColumnType, ColumnValue, ColumnarMemtable, ColumnarMemtableConfig, ColumnarSchema, TimeKind,
    };
    let def = ContinuousAggregateDef {
        group_by: vec!["host".into()],
        aggregates: vec![
            AggregateExpr {
                function: AggFunction::Count,
                source_column: "*".into(),
                output_column: "c".into(),
            },
            AggregateExpr {
                function: AggFunction::Sum,
                source_column: "value".into(),
                output_column: "s".into(),
            },
        ],
        ..exact_def("by_host", "metrics", "1m")
    };
    let mut mgr = loaded_manager(vec![def]);
    let drain = |rows: &[(&str, f64)]| {
        let schema = ColumnarSchema {
            columns: vec![
                ("timestamp".into(), ColumnType::Timestamp(TimeKind::Millis)),
                ("value".into(), ColumnType::Float64),
                ("host".into(), ColumnType::Symbol),
            ],
            timestamp_idx: 0,
            codecs: vec![nodedb_codec::ColumnCodec::Auto; 3],
        };
        let mut mt = ColumnarMemtable::new(schema, ColumnarMemtableConfig::default());
        for (host, v) in rows {
            mt.ingest_row(
                1,
                &[
                    ColumnValue::Timestamp(T0),
                    ColumnValue::Float64(*v),
                    ColumnValue::Symbol((*host).to_string()),
                ],
            )
            .unwrap();
        }
        mt.drain()
    };
    mgr.on_flush(
        0,
        1,
        "metrics",
        "p1",
        &drain(&[("a", 1.0), ("b", 10.0)]),
        T0,
    );
    mgr.on_flush(
        0,
        1,
        "metrics",
        "p2",
        &drain(&[("b", 100.0), ("a", 1000.0)]),
        T0,
    );

    let def = mgr.get_definition(0, 1, "by_host").unwrap().clone();
    let layout = ColumnLayout::of(&def);
    let mut by_host: Vec<(String, Vec<nodedb_types::Value>)> = mgr
        .get_materialized(0, 1, "by_host")
        .unwrap()
        .into_iter()
        .map(|p| {
            (
                format!("{:?}", p.group_key),
                def.aggregates
                    .iter()
                    .map(|e| p.finalize(e, &layout).unwrap())
                    .collect(),
            )
        })
        .collect();
    by_host.sort_by(|a, b| a.0.cmp(&b.0));
    use nodedb_types::Value;
    assert_eq!(by_host.len(), 2);
    assert_eq!(by_host[0].1, vec![Value::Integer(2), Value::Float(1001.0)]);
    assert_eq!(by_host[1].1, vec![Value::Integer(2), Value::Float(110.0)]);
}

#[test]
fn group_by_int_column_groups_by_value() {
    let def = ContinuousAggregateDef {
        group_by: vec!["v".into()],
        ..exact_def("by_v", "metrics", "1m")
    };
    let mut mgr = loaded_manager(vec![def]);
    mgr.on_flush(
        0,
        1,
        "metrics",
        "p1",
        &int_drain(&[(T0, 1), (T0, 2), (T0, 2)]),
        T0,
    );
    assert_eq!(mgr.get_materialized(0, 1, "by_v").unwrap().len(), 2);
}

#[test]
fn forget_partitions_keeps_buckets() {
    let mut mgr = loaded_manager(vec![exact_def("v_1m", "metrics", "1m")]);
    let rows = exact_rows();
    mgr.on_flush(0, 1, "metrics", "p1", &int_drain(&rows), T0);
    mgr.forget_partitions(0, 1, "metrics", &["p1".to_string()]);
    assert_eq!(materialized(&mgr, "v_1m"), ad_hoc(&rows, 60_000));
    assert!(mgr.needs_fold(0, 1, "metrics", "p1", FoldScope::AtFlush));
}
