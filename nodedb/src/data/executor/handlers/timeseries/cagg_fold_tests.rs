use super::super::cagg_test_support::{
    COLLECTION, ROWS_A, ROWS_B, TENANT, flush, host_def, image_path, ingest, register, task_at,
    totals,
};
use crate::bridge::envelope::Status;
use crate::data::executor::core_loop::tests::make_core_with_dir;
use crate::engine::timeseries::continuous_agg::RefreshPolicy;

const SUM_A: i64 = 111;
const SUM_AB: i64 = 11_111;

#[test]
fn fold_backfills_partitions_flushed_before_register() {
    let dir = tempfile::tempdir().expect("tempdir");
    let (mut core, _tx, _rx) = make_core_with_dir(dir.path());
    assert_eq!(ingest(&mut core, ROWS_A, 1), Status::Ok);
    flush(&mut core);
    assert_eq!(ingest(&mut core, ROWS_B, 2), Status::Ok);
    flush(&mut core);

    register(&mut core, host_def("by_host", RefreshPolicy::OnFlush));
    assert_eq!(totals(&core, "by_host"), (0, 0));
    core.fold_pending_cagg_partitions(0);
    assert_eq!(totals(&core, "by_host"), (5, SUM_AB));
    core.fold_pending_cagg_partitions(0);
    assert_eq!(
        totals(&core, "by_host"),
        (5, SUM_AB),
        "a partition folds once"
    );
}

#[test]
fn the_fold_budget_spreads_a_backfill_over_ticks() {
    let dir = tempfile::tempdir().expect("tempdir");
    let (mut core, _tx, _rx) = make_core_with_dir(dir.path());
    core.ts_tuning.cagg_fold_partitions_per_tick = 1;
    assert_eq!(ingest(&mut core, ROWS_A, 1), Status::Ok);
    flush(&mut core);
    assert_eq!(ingest(&mut core, ROWS_B, 2), Status::Ok);
    flush(&mut core);
    register(&mut core, host_def("by_host", RefreshPolicy::OnFlush));

    assert_eq!(core.fold_pending_cagg_partitions(0), 1);
    assert_eq!(core.fold_pending_cagg_partitions(0), 1);
    assert_eq!(core.fold_pending_cagg_partitions(0), 0);
    assert_eq!(totals(&core, "by_host"), (5, SUM_AB));
}

#[test]
fn flush_during_backfill_is_not_double_counted() {
    let dir = tempfile::tempdir().expect("tempdir");
    let (mut core, _tx, _rx) = make_core_with_dir(dir.path());
    core.ts_tuning.cagg_fold_partitions_per_tick = 1;
    assert_eq!(ingest(&mut core, ROWS_A, 1), Status::Ok);
    flush(&mut core);
    register(&mut core, host_def("by_host", RefreshPolicy::OnFlush));
    core.fold_pending_cagg_partitions(0);
    assert_eq!(ingest(&mut core, ROWS_B, 2), Status::Ok);
    flush(&mut core);
    core.fold_pending_cagg_partitions(0);
    core.fold_pending_cagg_partitions(0);
    assert_eq!(totals(&core, "by_host"), (5, SUM_AB));
}

#[test]
fn restart_refolds_each_partition_exactly_once() {
    let dir = tempfile::tempdir().expect("tempdir");
    {
        let (mut core, _tx, _rx) = make_core_with_dir(dir.path());
        register(&mut core, host_def("by_host", RefreshPolicy::OnFlush));
        core.fold_pending_cagg_partitions(0);
        assert_eq!(ingest(&mut core, ROWS_A, 1), Status::Ok);
        flush(&mut core);
        assert_eq!(totals(&core, "by_host"), (3, SUM_A));
    }
    let (mut core, _tx, _rx) = make_core_with_dir(dir.path());
    core.load_ts_registries().expect("load registries");
    register(&mut core, host_def("by_host", RefreshPolicy::OnFlush));
    core.fold_pending_cagg_partitions(0);
    core.fold_pending_cagg_partitions(0);
    assert_eq!(totals(&core, "by_host"), (3, SUM_A));
}

#[test]
fn crash_before_image_write_refolds_without_double_count() {
    let dir = tempfile::tempdir().expect("tempdir");
    {
        let (mut core, _tx, _rx) = make_core_with_dir(dir.path());
        register(&mut core, host_def("by_host", RefreshPolicy::OnFlush));
        core.fold_pending_cagg_partitions(0);
        assert_eq!(ingest(&mut core, ROWS_A, 1), Status::Ok);
        flush(&mut core);
        core.persist_dirty_cagg_images();
        assert!(image_path(dir.path()).exists());
        assert_eq!(ingest(&mut core, ROWS_B, 2), Status::Ok);
        flush(&mut core);
    }
    let (mut core, _tx, _rx) = make_core_with_dir(dir.path());
    core.load_ts_registries().expect("load registries");
    register(&mut core, host_def("by_host", RefreshPolicy::OnFlush));
    core.fold_pending_cagg_partitions(0);
    assert_eq!(totals(&core, "by_host"), (5, SUM_AB));
}

#[test]
fn recreated_aggregate_ignores_stale_image() {
    let dir = tempfile::tempdir().expect("tempdir");
    let (mut core, _tx, _rx) = make_core_with_dir(dir.path());
    register(&mut core, host_def("by_host", RefreshPolicy::OnFlush));
    core.fold_pending_cagg_partitions(0);
    assert_eq!(ingest(&mut core, ROWS_A, 1), Status::Ok);
    flush(&mut core);
    core.persist_dirty_cagg_images();

    core.continuous_agg_mgr.unregister(0, TENANT, "by_host");
    let mut recreated = host_def("by_host", RefreshPolicy::OnFlush);
    recreated.incarnation = nodedb_types::Hlc::new(2, 0);
    register(&mut core, recreated);
    core.fold_pending_cagg_partitions(0);
    assert_eq!(totals(&core, "by_host"), (3, SUM_A));
}

#[test]
fn clear_then_install_removes_image() {
    let dir = tempfile::tempdir().expect("tempdir");
    let (mut core, _tx, _rx) = make_core_with_dir(dir.path());
    register(&mut core, host_def("by_host", RefreshPolicy::OnFlush));
    core.fold_pending_cagg_partitions(0);
    assert_eq!(ingest(&mut core, ROWS_A, 1), Status::Ok);
    flush(&mut core);
    core.persist_dirty_cagg_images();
    assert!(image_path(dir.path()).exists());

    core.clear_collection_all_engines(
        nodedb_types::DatabaseId::DEFAULT,
        crate::types::TenantId::new(TENANT),
        COLLECTION,
        crate::data::executor::handlers::clear_versioned_sparse::CollectionClear::KeepDefinition(
            crate::data::executor::handlers::clear_versioned_sparse::MaintainedSetFate::Keep,
        ),
        false,
        true,
    )
    .expect("clear");
    assert!(!image_path(dir.path()).exists());
    assert_eq!(totals(&core, "by_host"), (0, 0));
    assert!(core.continuous_agg_mgr.has_unloaded(0, TENANT, COLLECTION));
}

#[test]
fn truncate_undo_restores_aggregate_from_image() {
    let dir = tempfile::tempdir().expect("tempdir");
    let (mut core, _tx, _rx) = make_core_with_dir(dir.path());
    register(&mut core, host_def("by_host", RefreshPolicy::OnFlush));
    core.fold_pending_cagg_partitions(0);
    assert_eq!(ingest(&mut core, ROWS_A, 1), Status::Ok);
    flush(&mut core);
    core.persist_dirty_cagg_images();

    let mut undo = Vec::new();
    let resp = core.execute_timeseries_truncate(&task_at(3), COLLECTION, Some(&mut undo));
    assert_eq!(resp.status, Status::Ok);
    assert_eq!(totals(&core, "by_host"), (0, 0));
    core.rollback_undo_log(0, TENANT, undo).expect("rollback");
    core.fold_pending_cagg_partitions(0);
    assert_eq!(totals(&core, "by_host"), (3, SUM_A));
}

/// A truncate leaves the aggregates empty. The partition it ended keeps
/// its rows on disk, and no fold reads it again: after the truncate the
/// aggregate counts only rows written after it.
#[test]
fn a_truncate_leaves_the_aggregate_with_the_later_rows_only() {
    let dir = tempfile::tempdir().expect("tempdir");
    let (mut core, _tx, _rx) = make_core_with_dir(dir.path());
    register(&mut core, host_def("by_host", RefreshPolicy::OnFlush));
    core.fold_pending_cagg_partitions(0);
    assert_eq!(ingest(&mut core, ROWS_A, 1), Status::Ok);
    flush(&mut core);
    core.persist_dirty_cagg_images();

    let resp = core.execute_timeseries_truncate(&task_at(3), COLLECTION, None);
    assert_eq!(resp.status, Status::Ok);
    let image = crate::engine::timeseries::continuous_agg::decode_image(
        &std::fs::read(image_path(dir.path())).expect("the truncate rewrites the image"),
    )
    .expect("decode");
    assert!(
        image.entries.iter().all(|entry| entry.buckets.is_empty()),
        "the rewritten image holds no bucket"
    );
    core.fold_pending_cagg_partitions(0);
    assert_eq!(
        totals(&core, "by_host"),
        (0, 0),
        "the ended partition is not folded"
    );

    assert_eq!(ingest(&mut core, ROWS_B, 4), Status::Ok);
    flush(&mut core);
    core.fold_pending_cagg_partitions(0);
    assert_eq!(totals(&core, "by_host"), (2, SUM_AB - SUM_A));
}

#[test]
fn unreadable_image_quarantines_the_root() {
    let dir = tempfile::tempdir().expect("tempdir");
    let (mut core, _tx, _rx) = make_core_with_dir(dir.path());
    assert_eq!(ingest(&mut core, ROWS_A, 1), Status::Ok);
    flush(&mut core);
    std::fs::write(image_path(dir.path()), [0xFF_u8]).expect("write junk image");
    register(&mut core, host_def("by_host", RefreshPolicy::OnFlush));
    core.fold_pending_cagg_partitions(0);
    let def = core
        .continuous_agg_mgr
        .get_definition(0, TENANT, "by_host")
        .expect("registered");
    assert!(def.stale);
    assert_eq!(totals(&core, "by_host"), (0, 0));
}
