use super::super::cagg_test_support::{
    COLLECTION, ROWS_A, ROWS_B, TENANT, flush, host_def, ingest, register, task_at, totals,
};
use crate::bridge::envelope::Status;
use crate::data::executor::core_loop::CoreLoop;
use crate::data::executor::core_loop::tests::make_core_with_dir;
use crate::engine::timeseries::continuous_agg::RefreshPolicy;
use nodedb_physical::physical_plan::RefreshCut;

const SUM_A: i64 = 111;
const SUM_AB: i64 = 11_111;

fn apply_cut(core: &mut CoreLoop, refresh_id: u64) {
    let cut = RefreshCut {
        aggregate: "by_host".into(),
        incarnation: host_def("by_host", RefreshPolicy::Manual).incarnation,
        refresh_id,
        periodic: false,
    };
    let response = core.execute_cagg_refresh_cut(&task_at(9), COLLECTION, &cut);
    assert_eq!(response.status, Status::Ok);
    core.fold_pending_cagg_partitions(0);
}

/// The capture and the install of one root's image.
fn copy_of(source: &mut CoreLoop) -> Vec<u8> {
    source
        .complete_cagg_root(0, TENANT, COLLECTION, 0)
        .expect("complete");
    let image = source
        .capture_cagg_image(0, TENANT, COLLECTION, 0)
        .expect("capture");
    source
        .cagg_copy_image(0, TENANT, COLLECTION, &image)
        .expect("copy image")
}

fn install(copy: &mut CoreLoop, image: &[u8]) {
    let response = copy.execute_cagg_copy_install(&task_at(10), COLLECTION, image);
    assert_eq!(response.status, Status::Ok);
}

/// A manual aggregate on a copy answers what its source answers, and its
/// next cut takes the rows the source's next cut takes, once each.
#[test]
fn a_copy_of_a_manual_aggregate_matches_its_source_at_every_cut() {
    let source_dir = tempfile::tempdir().expect("tempdir");
    let (mut source, _tx, _rx) = make_core_with_dir(source_dir.path());
    register(&mut source, host_def("by_host", RefreshPolicy::Manual));
    source.fold_pending_cagg_partitions(0);
    assert_eq!(ingest(&mut source, ROWS_A, 1), Status::Ok);
    apply_cut(&mut source, 1);
    assert_eq!(ingest(&mut source, ROWS_B, 2), Status::Ok);
    let image = copy_of(&mut source);

    let copy_dir = tempfile::tempdir().expect("tempdir");
    let (mut copy, _copy_tx, _copy_rx) = make_core_with_dir(copy_dir.path());
    register(&mut copy, host_def("by_host", RefreshPolicy::Manual));
    copy.fold_pending_cagg_partitions(0);
    assert_eq!(ingest(&mut copy, ROWS_A, 1), Status::Ok);
    assert_eq!(ingest(&mut copy, ROWS_B, 2), Status::Ok);
    install(&mut copy, &image);
    assert_eq!(totals(&copy, "by_host"), totals(&source, "by_host"));
    assert_eq!(totals(&copy, "by_host").1, SUM_A);

    apply_cut(&mut copy, 2);
    assert_eq!(totals(&copy, "by_host").1, SUM_AB);
}

/// A flush-driven aggregate counts its source's memtable rows at the
/// install. A later fold finds no partition left to take.
#[test]
fn a_copy_of_a_flush_driven_aggregate_counts_each_row_once() {
    let source_dir = tempfile::tempdir().expect("tempdir");
    let (mut source, _tx, _rx) = make_core_with_dir(source_dir.path());
    register(&mut source, host_def("by_host", RefreshPolicy::OnFlush));
    source.fold_pending_cagg_partitions(0);
    assert_eq!(ingest(&mut source, ROWS_A, 1), Status::Ok);
    flush(&mut source);
    assert_eq!(ingest(&mut source, ROWS_B, 2), Status::Ok);
    let image = copy_of(&mut source);

    let copy_dir = tempfile::tempdir().expect("tempdir");
    let (mut copy, _copy_tx, _copy_rx) = make_core_with_dir(copy_dir.path());
    register(&mut copy, host_def("by_host", RefreshPolicy::OnFlush));
    copy.fold_pending_cagg_partitions(0);
    assert_eq!(ingest(&mut copy, ROWS_A, 1), Status::Ok);
    assert_eq!(ingest(&mut copy, ROWS_B, 2), Status::Ok);
    install(&mut copy, &image);
    copy.fold_pending_cagg_partitions(0);
    assert_eq!(totals(&copy, "by_host").1, SUM_AB);
}

/// An install reaches an aggregate its catalog apply has not registered.
#[test]
fn an_install_registers_the_aggregates_its_image_holds() {
    let source_dir = tempfile::tempdir().expect("tempdir");
    let (mut source, _tx, _rx) = make_core_with_dir(source_dir.path());
    register(&mut source, host_def("by_host", RefreshPolicy::Manual));
    source.fold_pending_cagg_partitions(0);
    assert_eq!(ingest(&mut source, ROWS_A, 1), Status::Ok);
    apply_cut(&mut source, 1);
    let image = copy_of(&mut source);

    let copy_dir = tempfile::tempdir().expect("tempdir");
    let (mut copy, _copy_tx, _copy_rx) = make_core_with_dir(copy_dir.path());
    assert_eq!(ingest(&mut copy, ROWS_A, 1), Status::Ok);
    install(&mut copy, &image);
    assert_eq!(totals(&copy, "by_host").1, SUM_A);
}
