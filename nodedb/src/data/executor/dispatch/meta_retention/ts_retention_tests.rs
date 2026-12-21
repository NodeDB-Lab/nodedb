use nodedb_physical::physical_plan::MetaOp;

use crate::bridge::envelope::{PhysicalPlan, Status};
use crate::data::executor::core_loop::CoreLoop;
use crate::data::executor::core_loop::tests::make_core_with_dir;
use crate::data::executor::handlers::timeseries::cagg_test_support::{
    COLLECTION, ROWS_A, ROWS_B, TENANT, flush, host_def, image_path, ingest, register, task_at,
    totals,
};
use crate::data::executor::task::ExecutionTask;
use crate::engine::timeseries::continuous_agg::RefreshPolicy;
use crate::types::{DatabaseId, TenantId, VShardId};

fn retention_task() -> ExecutionTask {
    CoreLoop::replay_task(
        TenantId::new(TENANT),
        DatabaseId::DEFAULT,
        VShardId::new(0),
        PhysicalPlan::Meta(MetaOp::EnforceTimeseriesRetention {
            collection: nodedb_types::QualifiedCollection::new(DatabaseId::DEFAULT, COLLECTION),
            max_age_ms: 1,
            decided_ms: now(),
            aggregates: Vec::new(),
        }),
        None,
    )
}

fn now() -> i64 {
    nodedb_types::ordinal_to_ms(nodedb_types::wall_now_ns_i64())
}

/// Two replicas flush one interval at two moments. Each piece expires only
/// with the whole interval, so neither replica drops rows the other keeps.
#[test]
fn a_partition_of_an_interval_expires_with_the_whole_interval() {
    const HOUR: u64 = 3_600_000;
    let early_piece = (0, 100);
    let late_piece = (200, 3_000_000);
    for (min_ts, max_ts) in [early_piece, late_piece] {
        assert!(!super::event_time_expired(min_ts, max_ts, HOUR, 500));
        assert!(super::event_time_expired(min_ts, max_ts, HOUR, HOUR as i64));
    }
}

#[test]
fn a_partition_with_no_interval_reads_its_newest_row() {
    assert!(!super::event_time_expired(0, 100, 0, 100));
    assert!(super::event_time_expired(0, 100, 0, 101));
}

/// The memtable's rows leave with the drop. One replica's flush moment then
/// keeps no expired row another replica dropped.
#[test]
fn a_drop_flushes_the_memtable_first() {
    let dir = tempfile::tempdir().expect("tempdir");
    let (mut core, _tx, _rx) = make_core_with_dir(dir.path());
    assert_eq!(ingest(&mut core, ROWS_A, 1), Status::Ok);
    assert_eq!(partitions(&core), 0, "the rows sit in the memtable");
    let resp = core.meta_enforce_timeseries_retention(&retention_task(), COLLECTION, 1, now(), &[]);
    assert_eq!(resp.status, Status::Ok, "{:?}", resp.error_code);
    assert_eq!(partitions(&core), 0);
    let key = (
        DatabaseId::DEFAULT,
        TenantId::new(TENANT),
        COLLECTION.to_string(),
    );
    assert!(
        core.columnar_memtables
            .get(&key)
            .is_none_or(|memtable| memtable.is_empty()),
        "no expired row stays in memory"
    );
}

/// A drop reads the entry's cutoff, not this node's clock. A clock far ahead
/// of the decision drops nothing the decision keeps.
#[test]
fn a_drop_reads_the_decision_and_no_local_clock() {
    let dir = tempfile::tempdir().expect("tempdir");
    let (mut core, _tx, _rx) = make_core_with_dir(dir.path());
    assert_eq!(ingest(&mut core, ROWS_A, 1), Status::Ok);
    flush(&mut core);
    // The decision predates every row, whatever this node's clock reads.
    let resp = core.meta_enforce_timeseries_retention(&retention_task(), COLLECTION, 1, 1, &[]);
    assert_eq!(resp.status, Status::Ok, "{:?}", resp.error_code);
    assert_eq!(partitions(&core), 1, "the decision keeps the partition");
}

/// Live partitions of the collection.
fn partitions(core: &CoreLoop) -> usize {
    core.ts_registries
        .get(&(
            DatabaseId::DEFAULT,
            TenantId::new(TENANT),
            COLLECTION.to_string(),
        ))
        .map(|r| {
            r.iter()
                .filter(|(_, e)| e.meta.state != nodedb_types::timeseries::PartitionState::Deleted)
                .count()
        })
        .unwrap_or(0)
}

/// Evicting stale last values keeps every series id: a key ingested
/// again resolves to the id it had.
#[test]
fn eviction_keeps_the_series_ids() {
    let dir = tempfile::tempdir().expect("tempdir");
    let (mut core, _tx, _rx) = make_core_with_dir(dir.path());
    let key = (
        DatabaseId::DEFAULT,
        TenantId::new(TENANT),
        COLLECTION.to_string(),
    );
    core.ts_last_value_caches.insert(
        key.clone(),
        crate::engine::timeseries::last_value_cache::LastValueCache::new(),
    );
    assert_eq!(ingest(&mut core, ROWS_A, 1), Status::Ok);
    let held = core.ts_series_catalogs.get(&key).expect("catalog").clone();
    let resp = core.meta_enforce_timeseries_retention(&retention_task(), COLLECTION, 1, now(), &[]);
    assert_eq!(resp.status, Status::Ok, "{:?}", resp.error_code);
    assert!(
        core.ts_last_value_caches
            .get(&key)
            .is_some_and(|cache| cache.is_empty()),
        "the stale values left the cache"
    );
    assert_eq!(core.ts_series_catalogs.get(&key), Some(&held));
}

#[test]
fn history_survives_raw_retention_and_restart() {
    let dir = tempfile::tempdir().expect("tempdir");
    {
        let (mut core, _tx, _rx) = make_core_with_dir(dir.path());
        for (i, policy) in [RefreshPolicy::OnFlush, RefreshPolicy::Manual]
            .into_iter()
            .enumerate()
        {
            register(&mut core, host_def(&format!("agg_{i}"), policy));
        }
        core.fold_pending_cagg_partitions(0);
        assert_eq!(ingest(&mut core, ROWS_A, 1), Status::Ok);
        flush(&mut core);
        let resp =
            core.meta_enforce_timeseries_retention(&retention_task(), COLLECTION, 1, now(), &[]);
        assert_eq!(resp.status, Status::Ok, "{:?}", resp.error_code);
        assert_eq!(partitions(&core), 0, "retention removed the raw rows");
        // A Manual aggregate parks the expiring rows for its next cut.
        assert_eq!(totals(&core, "agg_0"), (3, 111));
        assert_eq!(totals(&core, "agg_1"), (0, 0));
    }
    let (mut core, _tx, _rx) = make_core_with_dir(dir.path());
    core.load_ts_registries().expect("load registries");
    for (i, policy) in [RefreshPolicy::OnFlush, RefreshPolicy::Manual]
        .into_iter()
        .enumerate()
    {
        register(&mut core, host_def(&format!("agg_{i}"), policy));
    }
    core.fold_pending_cagg_partitions(0);
    assert_eq!(totals(&core, "agg_0"), (3, 111));
    assert_eq!(totals(&core, "agg_1"), (0, 0));
    let cut = nodedb_physical::physical_plan::RefreshCut {
        aggregate: "agg_1".into(),
        incarnation: host_def("agg_1", RefreshPolicy::Manual).incarnation,
        refresh_id: 1,
        periodic: false,
    };
    let resp = core.execute_cagg_refresh_cut(&task_at(9), COLLECTION, &cut);
    assert_eq!(resp.status, Status::Ok, "{:?}", resp.error_code);
    assert_eq!(
        totals(&core, "agg_1"),
        (3, 111),
        "the parked rows merge at the cut"
    );
}

#[test]
fn retention_refuses_when_image_write_fails() {
    let dir = tempfile::tempdir().expect("tempdir");
    let (mut core, _tx, _rx) = make_core_with_dir(dir.path());
    register(&mut core, host_def("by_host", RefreshPolicy::OnFlush));
    core.fold_pending_cagg_partitions(0);
    assert_eq!(ingest(&mut core, ROWS_A, 1), Status::Ok);
    flush(&mut core);
    // The registered aggregate's image is on disk. A directory in its
    // place makes the next write's rename fail.
    let image = image_path(dir.path());
    assert!(image.is_file(), "the image of the registered aggregate");
    std::fs::remove_file(&image).expect("remove the image");
    std::fs::create_dir_all(&image).expect("block the image path");

    let resp = core.meta_enforce_timeseries_retention(&retention_task(), COLLECTION, 1, now(), &[]);
    assert_ne!(resp.status, Status::Ok);
    assert_eq!(partitions(&core), 1, "no partition is removed");
    assert_eq!(totals(&core, "by_host"), (3, 111));
}

/// The catalog roots an aggregate here that this core has not
/// registered yet: retention removes nothing until it registers, so the
/// aggregate never misses the expiring rows.
#[test]
fn retention_waits_for_every_catalog_aggregate_to_register() {
    let dir = tempfile::tempdir().expect("tempdir");
    let (mut core, _tx, _rx) = make_core_with_dir(dir.path());
    assert_eq!(ingest(&mut core, ROWS_A, 1), Status::Ok);
    flush(&mut core);
    let expected = [nodedb_physical::physical_plan::AggregateIncarnation {
        name: "by_host".into(),
        incarnation: host_def("by_host", RefreshPolicy::OnFlush).incarnation,
    }];

    let resp =
        core.meta_enforce_timeseries_retention(&retention_task(), COLLECTION, 1, now(), &expected);
    assert_ne!(
        resp.status,
        Status::Ok,
        "the aggregate is not registered yet"
    );
    assert_eq!(partitions(&core), 1, "no partition is removed");

    register(&mut core, host_def("by_host", RefreshPolicy::OnFlush));
    let resp =
        core.meta_enforce_timeseries_retention(&retention_task(), COLLECTION, 1, now(), &expected);
    assert_eq!(resp.status, Status::Ok, "{:?}", resp.error_code);
    assert_eq!(partitions(&core), 0);
    assert_eq!(
        totals(&core, "by_host"),
        (3, 111),
        "the expiring rows folded first"
    );
}

/// A merged partition expires like any other. The aggregate folded its
/// sources and keeps their rows.
#[test]
fn retention_after_a_merge_keeps_the_aggregate() {
    let dir = tempfile::tempdir().expect("tempdir");
    let (mut core, _tx, _rx) = make_core_with_dir(dir.path());
    let mut config = crate::engine::document::store::CollectionConfig::new(COLLECTION);
    config.timeseries = Some(Box::new(nodedb_physical::physical_plan::TimeseriesSchema {
        time_key: "timestamp".into(),
        columns: Vec::new(),
        partition_interval: "1h".into(),
        last_value_cache: false,
    }));
    core.doc_configs.insert(
        (
            DatabaseId::DEFAULT,
            TenantId::new(TENANT),
            COLLECTION.to_string(),
        ),
        config,
    );
    core.ts_tuning.merge_quiet_ms = 0;
    register(&mut core, host_def("by_host", RefreshPolicy::OnFlush));
    core.fold_pending_cagg_partitions(0);
    assert_eq!(ingest(&mut core, ROWS_A, 1), Status::Ok);
    flush(&mut core);
    assert_eq!(ingest(&mut core, ROWS_B, 2), Status::Ok);
    flush(&mut core);
    assert_eq!(core.merge_ts_partitions(false).merged, 1);
    assert_eq!(partitions(&core), 1);

    let resp = core.meta_enforce_timeseries_retention(&retention_task(), COLLECTION, 1, now(), &[]);
    assert_eq!(resp.status, Status::Ok, "{:?}", resp.error_code);
    assert_eq!(partitions(&core), 0);
    assert_eq!(totals(&core, "by_host"), (5, 11_111));
}

/// The bitemporal audit purge removes timeseries partitions too, so it
/// waits for the same aggregates as raw retention.
#[test]
fn temporal_purge_waits_for_every_catalog_aggregate_to_register() {
    let dir = tempfile::tempdir().expect("tempdir");
    let (mut core, _tx, _rx) = make_core_with_dir(dir.path());
    assert_eq!(ingest(&mut core, ROWS_A, 1), Status::Ok);
    flush(&mut core);
    let expected = vec![nodedb_physical::physical_plan::AggregateIncarnation {
        name: "by_host".into(),
        incarnation: host_def("by_host", RefreshPolicy::OnFlush).incarnation,
    }];
    // A cutoff past every partition: all of them expire.
    let cutoff_system_ms = i64::MAX;
    let task = CoreLoop::replay_task(
        TenantId::new(TENANT),
        DatabaseId::DEFAULT,
        VShardId::new(0),
        PhysicalPlan::Meta(MetaOp::TemporalPurgeColumnar {
            tenant_id: TENANT,
            collection: nodedb_types::QualifiedCollection::new(DatabaseId::DEFAULT, COLLECTION),
            cutoff_system_ms,
            decided_ms: i64::MAX,
            aggregates: expected.clone(),
        }),
        None,
    );

    let resp = core.meta_temporal_purge_columnar(
        &task,
        TENANT,
        COLLECTION,
        cutoff_system_ms,
        i64::MAX,
        &expected,
    );
    assert_ne!(
        resp.status,
        Status::Ok,
        "the aggregate is not registered yet"
    );
    assert_eq!(partitions(&core), 1, "no partition is removed");

    register(&mut core, host_def("by_host", RefreshPolicy::OnFlush));
    let resp = core.meta_temporal_purge_columnar(
        &task,
        TENANT,
        COLLECTION,
        cutoff_system_ms,
        i64::MAX,
        &expected,
    );
    assert_eq!(resp.status, Status::Ok, "{:?}", resp.error_code);
    assert_eq!(partitions(&core), 0);
    assert_eq!(
        totals(&core, "by_host"),
        (3, 111),
        "the expiring rows folded first"
    );
}
