use nodedb_physical::physical_plan::{RefreshCut, TimeseriesSchema};

use super::super::cagg_test_support::{
    COLLECTION, ROWS_A, ROWS_B, TENANT, flush, host_def, ingest, register, task_at, totals,
};
use super::super::merge_commit::{MERGE_MANIFEST_FILE, MERGE_STAGED_PREFIX};
use super::*;
use crate::bridge::envelope::Status;
use crate::data::executor::core_loop::tests::make_core_with_dir;
use crate::engine::document::store::CollectionConfig;
use crate::engine::timeseries::continuous_agg::RefreshPolicy;
use crate::types::{DatabaseId, TenantId};

const SUM_AB: i64 = 11_111;
/// An hour boundary, in milliseconds.
const HOUR_BASE_MS: i64 = 1_699_999_200_000;
const HOUR_MS: i64 = 3_600_000;

fn key() -> TsCollectionKey {
    (
        DatabaseId::DEFAULT,
        TenantId::new(TENANT),
        COLLECTION.to_string(),
    )
}

/// Declare a one-hour partition interval, so late rows for an hour
/// flush into a second partition of that hour.
fn declare_hourly(core: &mut CoreLoop) {
    let mut config = CollectionConfig::new(COLLECTION);
    config.timeseries = Some(Box::new(TimeseriesSchema {
        time_key: "timestamp".into(),
        columns: Vec::new(),
        partition_interval: "1h".into(),
        last_value_cache: false,
    }));
    core.doc_configs.insert(key(), config);
    core.ts_tuning.merge_quiet_ms = 0;
}

fn ts_dir(core: &CoreLoop) -> std::path::PathBuf {
    super::super::paths::ts_collection_dir(&core.data_dir, 0, TENANT, COLLECTION)
}

fn entries(core: &CoreLoop) -> Vec<PartitionEntry> {
    core.ts_registries
        .get(&key())
        .map(|registry| registry.iter().map(|(_, e)| e.clone()).collect())
        .unwrap_or_default()
}

fn stored_rows(core: &CoreLoop) -> u64 {
    entries(core).iter().map(|e| e.meta.row_count).sum()
}

/// `ROWS_A` at LSN 1 and `ROWS_B` at LSN 2, each flushed: two
/// partitions of one hour.
fn two_partitions_of_one_hour(core: &mut CoreLoop) {
    assert_eq!(ingest(core, ROWS_A, 1), Status::Ok);
    flush(core);
    assert_eq!(ingest(core, ROWS_B, 2), Status::Ok);
    flush(core);
    assert_eq!(entries(core).len(), 2);
}

fn cut(id: u64) -> RefreshCut {
    RefreshCut {
        aggregate: "by_host".into(),
        incarnation: host_def("by_host", RefreshPolicy::Manual).incarnation,
        refresh_id: id,
        periodic: false,
    }
}

/// No staged merge and no manifest are left in the collection directory.
fn assert_settled(core: &CoreLoop) {
    let dir = ts_dir(core);
    assert!(!dir.join(MERGE_MANIFEST_FILE).exists(), "manifest left");
    let staged = std::fs::read_dir(&dir)
        .expect("read collection dir")
        .flatten()
        .filter(|e| {
            e.file_name()
                .to_str()
                .is_some_and(|n| n.starts_with(MERGE_STAGED_PREFIX))
        })
        .count();
    assert_eq!(staged, 0, "staged merge left");
}

#[test]
fn late_rows_for_an_hour_merge_into_one_partition() {
    let dir = tempfile::tempdir().expect("tempdir");
    let (mut core, _tx, _rx) = make_core_with_dir(dir.path());
    declare_hourly(&mut core);
    two_partitions_of_one_hour(&mut core);

    let pass = core.merge_ts_partitions(false);
    assert_eq!(pass.merged, 1);
    let merged = entries(&core);
    assert_eq!(merged.len(), 1);
    assert_eq!(merged[0].meta.state, PartitionState::Merged);
    assert_eq!(stored_rows(&core), 5);
    assert_settled(&core);

    let merged_dir = ts_dir(&core).join(&merged[0].dir_name);
    let partition = read_ts_partition(&merged_dir, "test", None).expect("reads");
    let time_idx = partition.schema.timestamp_idx;
    let Some(Some(crate::engine::timeseries::columnar_memtable::ColumnData::Timestamp(times))) =
        partition.columns.get(time_idx)
    else {
        panic!("time column");
    };
    assert_eq!(times.len(), 5);
    assert!(
        times.values().windows(2).all(|w| w[0] <= w[1]),
        "rows sorted by time"
    );
    let stamp = read_ts_stamp(&merged_dir).expect("stamp").expect("present");
    assert!(stamp.rows.skips(1) && stamp.rows.skips(2), "{stamp:?}");

    assert_eq!(core.merge_ts_partitions(false).merged, 0, "nothing left");
}

#[test]
fn an_aggregate_is_unchanged_by_a_merge_and_a_restart() {
    let dir = tempfile::tempdir().expect("tempdir");
    {
        let (mut core, _tx, _rx) = make_core_with_dir(dir.path());
        declare_hourly(&mut core);
        register(&mut core, host_def("by_host", RefreshPolicy::OnFlush));
        core.fold_pending_cagg_partitions(0);
        two_partitions_of_one_hour(&mut core);
        core.fold_pending_cagg_partitions(0);
        assert_eq!(totals(&core, "by_host"), (5, SUM_AB));

        assert_eq!(core.merge_ts_partitions(false).merged, 1);
        core.fold_pending_cagg_partitions(0);
        assert_eq!(
            totals(&core, "by_host"),
            (5, SUM_AB),
            "the merged partition is not folded again"
        );
    }
    let (mut core, _tx, _rx) = make_core_with_dir(dir.path());
    declare_hourly(&mut core);
    core.load_ts_registries().expect("load registries");
    register(&mut core, host_def("by_host", RefreshPolicy::OnFlush));
    core.fold_pending_cagg_partitions(0);
    core.fold_pending_cagg_partitions(0);
    assert_eq!(totals(&core, "by_host"), (5, SUM_AB));
    let reloaded = entries(&core);
    assert_eq!(reloaded.len(), 1);
    assert_eq!(reloaded[0].meta.state, PartitionState::Merged);
}

/// A manual aggregate folded the first partition at a cut and not the
/// late one: the group waits until the next cut folds it.
#[test]
fn a_group_with_mixed_folded_state_waits_for_the_next_cut() {
    let dir = tempfile::tempdir().expect("tempdir");
    let (mut core, _tx, _rx) = make_core_with_dir(dir.path());
    declare_hourly(&mut core);
    register(&mut core, host_def("by_host", RefreshPolicy::Manual));
    assert_eq!(ingest(&mut core, ROWS_A, 1), Status::Ok);
    flush(&mut core);
    let resp = core.execute_cagg_refresh_cut(&task_at(3), COLLECTION, &cut(1));
    assert_eq!(resp.status, Status::Ok, "{:?}", resp.error_code);
    core.fold_pending_cagg_partitions(0);
    assert_eq!(totals(&core, "by_host"), (3, 111));
    assert_eq!(ingest(&mut core, ROWS_B, 4), Status::Ok);
    flush(&mut core);

    assert_eq!(
        core.merge_ts_partitions(false).merged,
        0,
        "mixed state waits"
    );
    assert_eq!(entries(&core).len(), 2);

    let resp = core.execute_cagg_refresh_cut(&task_at(5), COLLECTION, &cut(2));
    assert_eq!(resp.status, Status::Ok, "{:?}", resp.error_code);
    core.fold_pending_cagg_partitions(0);
    assert_eq!(core.merge_ts_partitions(false).merged, 1);
    core.fold_pending_cagg_partitions(0);
    assert_eq!(totals(&core, "by_host"), (5, SUM_AB));
}

/// Both sources pending in one cut merge, and the merged partition is
/// what the cut folds.
#[test]
fn sources_pending_in_one_cut_merge_and_fold_once() {
    let dir = tempfile::tempdir().expect("tempdir");
    let (mut core, _tx, _rx) = make_core_with_dir(dir.path());
    declare_hourly(&mut core);
    register(&mut core, host_def("by_host", RefreshPolicy::Manual));
    two_partitions_of_one_hour(&mut core);
    let resp = core.execute_cagg_refresh_cut(&task_at(3), COLLECTION, &cut(1));
    assert_eq!(resp.status, Status::Ok, "{:?}", resp.error_code);

    assert_eq!(core.merge_ts_partitions(false).merged, 1);
    core.fold_pending_cagg_partitions(0);
    core.fold_pending_cagg_partitions(0);
    assert_eq!(totals(&core, "by_host"), (5, SUM_AB));
}

/// A crash after each step of a merge: the reloaded collection holds
/// every row once, its stamp still names both records, and the aggregate
/// is not folded twice.
#[test]
fn a_crash_at_each_step_keeps_every_row_once() {
    for step in 0..=4 {
        let dir = tempfile::tempdir().expect("tempdir");
        let installed;
        {
            let (mut core, _tx, _rx) = make_core_with_dir(dir.path());
            declare_hourly(&mut core);
            register(&mut core, host_def("by_host", RefreshPolicy::OnFlush));
            core.fold_pending_cagg_partitions(0);
            two_partitions_of_one_hour(&mut core);
            core.fold_pending_cagg_partitions(0);
            core.persist_dirty_cagg_images();

            let group = entries(&core);
            let sources: Vec<String> = group.iter().map(|e| e.dir_name.clone()).collect();
            let ts = ts_dir(&core);
            let (manifest, _meta) = stage_merge(&ts, &group, sources, None, &[])
                .expect("stage")
                .expect("combines");
            installed = manifest.installed.clone();
            if step >= 1 {
                commit_merge(&ts, &manifest).expect("commit");
            }
            if step >= 2 {
                install_merged(&ts, &manifest).expect("install");
            }
            if step >= 3 {
                rename_in_image_file(&ts, &manifest).expect("rename");
            }
            if step >= 4 {
                for source in &manifest.sources {
                    std::fs::remove_dir_all(ts.join(source)).expect("remove source");
                }
            }
        }
        let (mut core, _tx, _rx) = make_core_with_dir(dir.path());
        declare_hourly(&mut core);
        core.load_ts_registries().expect("load registries");
        register(&mut core, host_def("by_host", RefreshPolicy::OnFlush));
        core.fold_pending_cagg_partitions(0);
        core.fold_pending_cagg_partitions(0);

        assert_eq!(stored_rows(&core), 5, "step {step}");
        let names: Vec<String> = entries(&core).into_iter().map(|e| e.dir_name).collect();
        if step == 0 {
            assert_eq!(names.len(), 2, "an uncommitted merge leaves its sources");
        } else {
            assert_eq!(names, vec![installed.clone()], "step {step}");
        }
        assert_eq!(totals(&core, "by_host"), (5, SUM_AB), "step {step}");
        assert!(core.ts_rows_named(&key(), 1) && core.ts_rows_named(&key(), 2));
        assert_settled(&core);
    }
}

#[test]
fn an_encrypted_group_merges_with_the_segment_key() {
    let kek = WalEncryptionKey::from_bytes(&[0x42u8; 32]).expect("key");
    let dir = tempfile::tempdir().expect("tempdir");
    let (mut core, _tx, _rx) = make_core_with_dir(dir.path());
    core.set_ts_segment_kek(kek.clone());
    declare_hourly(&mut core);
    two_partitions_of_one_hour(&mut core);

    assert_eq!(core.merge_ts_partitions(false).merged, 1);
    let merged = entries(&core);
    let merged_dir = ts_dir(&core).join(&merged[0].dir_name);
    let partition = read_ts_partition(&merged_dir, "test", Some(&kek)).expect("reads with key");
    assert_eq!(partition.columns.len(), partition.schema.columns.len());
    assert!(read_ts_partition(&merged_dir, "test", None).is_err());
    let meta = ColumnarSegmentReader::read_meta(&merged_dir, Some(&kek)).expect("meta");
    assert_eq!(meta.state, PartitionState::Merged);
    assert_eq!(meta.row_count, 5);
}

/// One group merges per call under a budget of one.
#[test]
fn the_per_tick_budget_bounds_merges() {
    let dir = tempfile::tempdir().expect("tempdir");
    let (mut core, _tx, _rx) = make_core_with_dir(dir.path());
    declare_hourly(&mut core);
    core.ts_tuning.merge_groups_per_tick = 1;
    let mut lsn = 1;
    for hour in 0..3 {
        for offset in [0, 1] {
            let ms = HOUR_BASE_MS + hour * HOUR_MS + offset * 1_000;
            let line = format!("metrics,host=a value=1i {}\n", ms * 1_000_000);
            assert_eq!(ingest(&mut core, &line, lsn), Status::Ok);
            lsn += 1;
            flush(&mut core);
        }
    }
    assert_eq!(entries(&core).len(), 6);
    for expected_left in [5, 4, 3] {
        assert_eq!(core.merge_ts_partitions(false).merged, 1);
        assert_eq!(entries(&core).len(), expected_left);
    }
    assert_eq!(core.merge_ts_partitions(false).merged, 0);
    assert_eq!(stored_rows(&core), 6);
}
