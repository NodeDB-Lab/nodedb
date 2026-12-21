use super::super::ingest_resolved_test_support::{
    install, install_committed, key, resolve, resolve_lines,
};
use crate::bridge::envelope::{ErrorCode, Status};
use crate::data::executor::core_loop::tests::make_core_with_dir;

/// A staged transaction that resolved into the collection holds it until
/// its overlay drops. An autocommit install into it refuses meanwhile.
#[test]
fn a_held_collection_refuses_a_live_install() {
    let dir = tempfile::tempdir().expect("tempdir");
    let (mut core, _tx, _rx) = make_core_with_dir(dir.path());
    core.ts_resolve_holds
        .entry(key())
        .or_default()
        .insert(crate::types::TxnId::new(7));

    let batch = resolve(&core, "metrics alpha=1 1000000000", 1_000);
    let refused = install(&mut core, &batch, 1);
    assert_eq!(
        refused.error_code.as_deref(),
        Some(&ErrorCode::OllpRetryRequired)
    );

    core.drop_overlay_entry(crate::types::TxnId::new(7))
        .expect("drop overlay");
    assert_eq!(install(&mut core, &batch, 2).status, Status::Ok);
}

/// The log already orders a committed entry after a staged
/// transaction's install, so a hold never refuses it.
#[test]
fn a_held_collection_installs_a_committed_entry() {
    let dir = tempfile::tempdir().expect("tempdir");
    let (mut core, _tx, _rx) = make_core_with_dir(dir.path());
    core.ts_resolve_holds
        .entry(key())
        .or_default()
        .insert(crate::types::TxnId::new(7));

    let batch = resolve(&core, "metrics alpha=1 1000000000", 1_000);
    assert_eq!(install_committed(&mut core, &batch, 1).status, Status::Ok);
    assert_eq!(
        core.columnar_memtables.get(&key()).map(|mt| mt.row_count()),
        Some(1)
    );
}

/// A record whose tags this node's dictionaries cannot hold, even after
/// a flush. A live install refuses it and stores nothing. A committed
/// install stores nothing either, and fail-stops the core rather than
/// skip a row every other node stores.
#[test]
fn a_record_that_cannot_fit_refuses_live_and_fail_stops_committed() {
    let dir = tempfile::tempdir().expect("tempdir");
    let (mut core, _tx, _rx) = make_core_with_dir(dir.path());
    let metrics = std::sync::Arc::new(crate::control::metrics::SystemMetrics::new());
    core.set_metrics(std::sync::Arc::clone(&metrics));
    let batch = resolve_lines(
        &core,
        &[
            "metrics,host=a value=1 1000000000",
            "metrics,host=b value=2 2000000000",
        ],
        1_000,
    );
    assert_eq!(batch.rows.len(), 2);
    core.ts_tuning.max_tag_cardinality = 1;

    let refused = install(&mut core, &batch, 1);
    assert_eq!(
        refused.error_code.as_deref(),
        Some(&ErrorCode::OllpRetryRequired)
    );
    assert!(!core.is_fail_stopped());

    let halted = install_committed(&mut core, &batch, 2);
    assert!(matches!(
        halted.error_code.as_deref(),
        Some(ErrorCode::RetryableRefusal { .. })
    ));
    assert!(core.is_fail_stopped());
    // The node-wide record `/healthz` and the native `STATUS` read names
    // the cause, and readiness answers 503.
    let report = metrics
        .core_fail_stops
        .report()
        .expect("the fail-stop reaches the node-wide record");
    assert_eq!(report.cause, "committed_row_unfit");
    let (status, body) = crate::control::metrics::system::core_fail_stop::to_http_response(
        report,
        metrics.core_fail_stops.stopped_cores(),
    );
    assert_eq!(status, axum::http::StatusCode::SERVICE_UNAVAILABLE);
    assert_eq!(body["cause"], serde_json::json!("committed_row_unfit"));
    assert_eq!(
        core.columnar_memtables
            .get(&key())
            .map_or(0, |mt| mt.row_count()),
        0,
        "no row of an unfit record lands"
    );
}

#[test]
fn adopted_added_column_during_ingest_does_not_use_stale_exact_fit() {
    let dir = tempfile::tempdir().expect("tempdir");
    let (mut core, _tx, _rx) = make_core_with_dir(dir.path());
    let batch1 = resolve(&core, "metrics alpha=1 1000000000", 1_000);
    assert_eq!(install(&mut core, &batch1, 1).status, Status::Ok);

    let batch2 = resolve(&core, "metrics alpha=2 2000000000", 2_000);

    let mut config = crate::engine::document::store::config::CollectionConfig::new(
        super::super::ingest_resolved_test_support::COLLECTION,
    );
    config.timeseries = Some(Box::new(nodedb_physical::physical_plan::TimeseriesSchema {
        time_key: "timestamp".into(),
        columns: vec![("beta".into(), "DOUBLE".into())],
        partition_interval: "1h".into(),
        last_value_cache: false,
    }));
    config.added_columns = vec![nodedb_types::columnar::ColumnDef::nullable(
        "beta",
        nodedb_types::columnar::ColumnType::Float64,
    )];
    core.doc_configs.insert(key(), config);

    let out = install(&mut core, &batch2, 2);
    assert_eq!(out.status, Status::Ok, "error: {:?}", out.error_code);
    let mt = core.columnar_memtables.get(&key()).expect("memtable");
    assert_eq!(mt.row_count(), 2);
}
