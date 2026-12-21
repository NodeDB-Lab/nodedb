use super::super::cagg_test_support::{
    COLLECTION, ROWS_A, ROWS_B, TENANT, flush, host_def, ingest, register, task_at, totals,
};
use crate::bridge::envelope::Status;
use crate::data::executor::core_loop::tests::make_core_with_dir;
use crate::engine::timeseries::continuous_agg::{CutStatus, RefreshPolicy};
use nodedb_physical::physical_plan::RefreshCut;

const SUM_A: i64 = 111;
const SUM_AB: i64 = 11_111;

fn cut(refresh_id: u64) -> RefreshCut {
    RefreshCut {
        aggregate: "by_host".into(),
        incarnation: host_def("by_host", RefreshPolicy::Manual).incarnation,
        refresh_id,
        periodic: false,
    }
}

fn apply(core: &mut crate::data::executor::core_loop::CoreLoop, refresh_id: u64) -> Status {
    core.execute_cagg_refresh_cut(&task_at(9), COLLECTION, &cut(refresh_id))
        .status
}

#[test]
fn a_manual_aggregate_folds_only_at_its_cut() {
    let dir = tempfile::tempdir().expect("tempdir");
    let (mut core, _tx, _rx) = make_core_with_dir(dir.path());
    register(&mut core, host_def("by_host", RefreshPolicy::Manual));
    core.fold_pending_cagg_partitions(0);
    assert_eq!(ingest(&mut core, ROWS_A, 1), Status::Ok);
    flush(&mut core);
    core.fold_pending_cagg_partitions(0);
    assert_eq!(totals(&core, "by_host"), (0, 0), "no fold before a cut");

    // The cut flushes the memtable, so rows still in it are inside it.
    assert_eq!(ingest(&mut core, ROWS_B, 2), Status::Ok);
    assert_eq!(apply(&mut core, 1), Status::Ok);
    assert_eq!(
        core.continuous_agg_mgr.cut_status(0, TENANT, "by_host", 1),
        CutStatus::Waiting
    );
    core.fold_pending_cagg_partitions(0);
    assert_eq!(totals(&core, "by_host"), (5, SUM_AB));
    assert_eq!(
        core.continuous_agg_mgr.cut_status(0, TENANT, "by_host", 1),
        CutStatus::Complete
    );
}

#[test]
fn rows_after_a_cut_wait_for_the_next_cut() {
    let dir = tempfile::tempdir().expect("tempdir");
    let (mut core, _tx, _rx) = make_core_with_dir(dir.path());
    register(&mut core, host_def("by_host", RefreshPolicy::Manual));
    core.fold_pending_cagg_partitions(0);
    assert_eq!(ingest(&mut core, ROWS_A, 1), Status::Ok);
    assert_eq!(apply(&mut core, 1), Status::Ok);
    assert_eq!(ingest(&mut core, ROWS_B, 2), Status::Ok);
    flush(&mut core);
    core.fold_pending_cagg_partitions(0);
    core.fold_pending_cagg_partitions(0);
    assert_eq!(totals(&core, "by_host"), (3, SUM_A));
    assert_eq!(apply(&mut core, 2), Status::Ok);
    core.fold_pending_cagg_partitions(0);
    assert_eq!(totals(&core, "by_host"), (5, SUM_AB));
}

/// The cut is in the image before the apply answers: a restart before
/// any fold still folds exactly the rows before the cut.
#[test]
fn a_pending_cut_survives_a_restart() {
    let dir = tempfile::tempdir().expect("tempdir");
    {
        let (mut core, _tx, _rx) = make_core_with_dir(dir.path());
        register(&mut core, host_def("by_host", RefreshPolicy::Manual));
        core.fold_pending_cagg_partitions(0);
        assert_eq!(ingest(&mut core, ROWS_A, 1), Status::Ok);
        assert_eq!(apply(&mut core, 1), Status::Ok);
        assert_eq!(ingest(&mut core, ROWS_B, 2), Status::Ok);
        flush(&mut core);
    }
    let (mut core, _tx, _rx) = make_core_with_dir(dir.path());
    core.load_ts_registries().expect("load registries");
    register(&mut core, host_def("by_host", RefreshPolicy::Manual));
    core.fold_pending_cagg_partitions(0);
    assert_eq!(totals(&core, "by_host"), (3, SUM_A));
    assert_eq!(
        core.continuous_agg_mgr.cut_status(0, TENANT, "by_host", 1),
        CutStatus::Complete
    );
    assert_eq!(
        apply(&mut core, 1),
        Status::Ok,
        "a re-delivered cut is a no-op"
    );
    core.fold_pending_cagg_partitions(0);
    assert_eq!(totals(&core, "by_host"), (3, SUM_A));
}

/// The fold budget spreads a cut over ticks. The wait answers only once
/// the last partition folded.
#[test]
fn the_wait_answers_when_the_cut_is_folded() {
    let dir = tempfile::tempdir().expect("tempdir");
    let (mut core, _tx, _rx) = make_core_with_dir(dir.path());
    core.ts_tuning.cagg_fold_partitions_per_tick = 1;
    register(&mut core, host_def("by_host", RefreshPolicy::Manual));
    core.fold_pending_cagg_partitions(0);
    assert_eq!(ingest(&mut core, ROWS_A, 1), Status::Ok);
    flush(&mut core);
    assert_eq!(ingest(&mut core, ROWS_B, 2), Status::Ok);
    assert_eq!(apply(&mut core, 4), Status::Ok);

    let task = task_at(10);
    assert!(
        core.cagg_refresh_answer(&task, COLLECTION, "by_host", 4)
            .is_none()
    );
    core.fold_pending_cagg_partitions(0);
    assert!(
        core.cagg_refresh_answer(&task, COLLECTION, "by_host", 4)
            .is_none()
    );
    core.fold_pending_cagg_partitions(0);
    let answer = core
        .cagg_refresh_answer(&task, COLLECTION, "by_host", 4)
        .expect("the cut is folded");
    assert_eq!(answer.status, Status::Ok);
    assert_eq!(totals(&core, "by_host"), (5, SUM_AB));
}

fn await_task(refresh_id: u64) -> crate::data::executor::task::ExecutionTask {
    crate::data::executor::core_loop::CoreLoop::replay_task(
        crate::types::TenantId::new(TENANT),
        crate::types::DatabaseId::DEFAULT,
        crate::types::VShardId::new(0),
        crate::bridge::envelope::PhysicalPlan::Meta(
            nodedb_physical::physical_plan::MetaOp::AwaitContinuousAggregateRefresh {
                collection: nodedb_types::QualifiedCollection::new(
                    crate::types::DatabaseId::DEFAULT,
                    COLLECTION,
                ),
                name: "by_host".into(),
                refresh_id,
            },
        ),
        None,
    )
}

/// A held wait completes from the tick's drive alone. No maintenance
/// pass runs, as in a core loop that only calls `tick()`.
#[test]
fn a_held_wait_folds_from_the_tick() {
    let dir = tempfile::tempdir().expect("tempdir");
    let (mut core, _tx, mut rx) = make_core_with_dir(dir.path());
    core.ts_tuning.cagg_fold_partitions_per_tick = 1;
    register(&mut core, host_def("by_host", RefreshPolicy::Manual));
    core.fold_pending_cagg_partitions(0);
    assert_eq!(ingest(&mut core, ROWS_A, 1), Status::Ok);
    flush(&mut core);
    assert_eq!(ingest(&mut core, ROWS_B, 2), Status::Ok);
    assert_eq!(apply(&mut core, 4), Status::Ok);

    assert!(core.hold_cagg_refresh_await(await_task(4)).is_none());
    assert!(rx.try_pop().is_err(), "the cut still folds");
    core.drive_cagg_waiters();
    assert!(rx.try_pop().is_err(), "one partition folds per pass");
    core.drive_cagg_waiters();
    let resp = rx.try_pop().expect("the wait is answered").inner;
    assert_eq!(resp.status, Status::Ok);
    assert_eq!(totals(&core, "by_host"), (5, SUM_AB));
    assert!(core.maintenance.cagg_refresh_waiters.is_empty());
}

/// An armed install fence stops the tick's fold of a held wait. The
/// release lets the same ticks fold and answer it.
#[test]
fn the_tick_does_not_fold_a_held_wait_while_an_install_is_fenced() {
    let dir = tempfile::tempdir().expect("tempdir");
    let (mut core, _tx, mut rx) = make_core_with_dir(dir.path());
    core.ts_tuning.cagg_fold_partitions_per_tick = 1;
    register(&mut core, host_def("by_host", RefreshPolicy::Manual));
    core.fold_pending_cagg_partitions(0);
    assert_eq!(ingest(&mut core, ROWS_A, 1), Status::Ok);
    flush(&mut core);
    assert_eq!(ingest(&mut core, ROWS_B, 2), Status::Ok);
    assert_eq!(apply(&mut core, 4), Status::Ok);
    assert!(core.hold_cagg_refresh_await(await_task(4)).is_none());

    core.arm_install_fence(std::collections::BTreeSet::new());
    core.tick();
    core.tick();
    core.tick();
    assert!(rx.try_pop().is_err(), "no fold pass runs while fenced");
    assert_eq!(totals(&core, "by_host"), (0, 0), "nothing folded");
    assert_eq!(core.maintenance.cagg_refresh_waiters.len(), 1);

    core.release_install_fence();
    core.tick();
    core.tick();
    let resp = rx.try_pop().expect("the wait is answered").inner;
    assert_eq!(resp.status, Status::Ok);
    assert!(core.maintenance.cagg_refresh_waiters.is_empty());
}

/// A wait that reaches a core not owning the root answers at once: only
/// the owning core applies the cut.
#[test]
fn a_wait_on_a_core_not_owning_the_root_answers_at_once() {
    let dir = tempfile::tempdir().expect("tempdir");
    let (mut core, _tx, _rx) = make_core_with_dir(dir.path());
    core.set_num_cores(2);
    let foreign = (0..64)
        .map(|i| format!("root_{i}"))
        .find(|root| !core.owns_cagg_root(0, root))
        .expect("a root the other core owns");
    let answer = core
        .cagg_refresh_answer(&task_at(10), &foreign, "by_host", 4)
        .expect("answered at once");
    assert_eq!(answer.status, Status::Ok);
}
