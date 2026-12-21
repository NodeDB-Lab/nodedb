use nodedb_cluster::calvin::types::SchedulerInput;

use super::*;
use crate::control::cluster::calvin::scheduler::driver::core::test_support::{
    build_test_scheduler, make_validate_only_txn, test_coll_vshard,
};

/// A cut whose watermark is now, so its window is open.
fn fresh_cut(scheduler: &Scheduler) -> OrderedCut {
    OrderedCut {
        hlc: scheduler.shared.hlc_clock.now().wall_ns,
        restore_point: 0,
        capture: None,
        mirror: None,
    }
}

fn marker(cut: &OrderedCut) -> SchedulerInput {
    SchedulerInput::CutMarker {
        hlc: cut.hlc,
        restore_point: cut.restore_point,
        barrier: Some(Arc::new(cut.to_wire())),
    }
}

/// Only a transaction delivered after a barrier-carrying marker waits,
/// and the marker still passes once the earlier ones finished.
#[tokio::test]
async fn a_marker_with_a_barrier_holds_only_later_redo() {
    let (mut scheduler, _dir) = build_test_scheduler(test_coll_vshard());
    scheduler.process_scheduler_input(SchedulerInput::Txn(Box::new(make_validate_only_txn(4, 0))));
    let cut = fresh_cut(&scheduler);
    scheduler.process_scheduler_input(marker(&cut));

    assert!(!scheduler.held_for_cut(4), "epoch 4 came before the marker");
    assert!(scheduler.held_for_cut(5), "epoch 5 came after it");
    assert!(
        scheduler
            .shared
            .calvin
            .cut_barriers
            .cut(cut.key())
            .is_some(),
        "the cut's driver tracks it"
    );
}

/// The hold ends once this node applied the cut's barrier in the
/// vShard's group, and not before. A barrier of another group ends
/// nothing.
#[tokio::test]
async fn the_hold_ends_when_the_group_applied_the_barrier() {
    let (mut scheduler, _dir) = build_test_scheduler(test_coll_vshard());
    let cut = fresh_cut(&scheduler);
    scheduler.process_scheduler_input(marker(&cut));
    assert!(
        scheduler.held_for_cut(0),
        "a marker before any epoch holds all"
    );
    let group_id = scheduler
        .data_group()
        .expect("the fixture routes every vShard");

    assert!(!scheduler.release_cut_holds());
    scheduler
        .shared
        .calvin
        .cut_barriers
        .note_applied(&cut, group_id.wrapping_add(1), 9);
    assert!(!scheduler.release_cut_holds(), "another group's barrier");
    assert!(scheduler.held_for_cut(0));

    scheduler
        .shared
        .calvin
        .cut_barriers
        .note_applied(&cut, group_id, 12);
    assert!(scheduler.release_cut_holds());
    assert!(!scheduler.held_for_cut(0));
    assert!(!scheduler.release_cut_holds(), "nothing left to end");
}

/// A scheduler holding for a cut whose barrier a snapshot install carried
/// is woken by the install and releases its hold at once.
#[tokio::test]
async fn an_installed_barrier_ends_the_hold() {
    use futures::FutureExt;

    let (mut scheduler, _dir) = build_test_scheduler(test_coll_vshard());
    let cut = fresh_cut(&scheduler);
    scheduler.process_scheduler_input(marker(&cut));
    assert!(scheduler.held_for_cut(0));
    let group_id = scheduler
        .data_group()
        .expect("the fixture routes every vShard");
    assert!(!scheduler.release_cut_holds());

    let shared = Arc::clone(&scheduler.shared);
    let woken = shared.calvin.cut_barriers.notified();
    tokio::pin!(woken);
    woken.as_mut().enable();
    crate::control::cluster::calvin_snapshot::cut_barriers::install_cut_barriers(
        &shared,
        group_id,
        &[cut.covered_at(12)],
        &[],
    )
    .expect("the install records the barrier");
    assert!(
        woken.now_or_never().is_some(),
        "the install wakes the run loop"
    );
    assert!(scheduler.release_cut_holds());
    assert!(!scheduler.held_for_cut(0));
}

/// A second copy of the marker keeps the first copy's place, and a copy
/// of a cut whose barrier applied holds nothing for long.
#[tokio::test]
async fn a_marker_copy_keeps_the_first_place() {
    let (mut scheduler, _dir) = build_test_scheduler(test_coll_vshard());
    scheduler.process_scheduler_input(SchedulerInput::Txn(Box::new(make_validate_only_txn(4, 0))));
    let cut = fresh_cut(&scheduler);
    scheduler.process_scheduler_input(marker(&cut));
    scheduler.process_scheduler_input(SchedulerInput::Txn(Box::new(make_validate_only_txn(6, 0))));
    scheduler.process_scheduler_input(marker(&cut));
    assert!(
        scheduler.held_for_cut(5),
        "epoch 5 came after the first copy, so it waits"
    );
    assert_eq!(scheduler.cut_holds.cuts().count(), 1);

    let group_id = scheduler
        .data_group()
        .expect("the fixture routes every vShard");
    scheduler
        .shared
        .calvin
        .cut_barriers
        .note_applied(&cut, group_id, 30);
    assert!(scheduler.release_cut_holds());
    scheduler.process_scheduler_input(marker(&cut));
    assert!(
        scheduler.release_cut_holds(),
        "a late copy finds the barrier applied"
    );
    assert!(!scheduler.held_for_cut(7));
}

/// A marker received long after its cut's window closed holds nothing:
/// a replay after a restart never blocks redo on a cut that ended.
#[tokio::test]
async fn a_stale_marker_holds_nothing() {
    let (mut scheduler, _dir) = build_test_scheduler(test_coll_vshard());
    let stale = OrderedCut {
        hlc: 1,
        restore_point: 0,
        capture: None,
        mirror: None,
    };
    scheduler.process_scheduler_input(marker(&stale));
    assert!(!scheduler.held_for_cut(0));
    assert!(scheduler.cut_holds.is_empty());
}

/// A cut whose window closes with no barrier ends its hold.
#[tokio::test]
async fn a_closed_window_ends_the_hold() {
    let (mut scheduler, _dir) = build_test_scheduler(test_coll_vshard());
    let cut = fresh_cut(&scheduler);
    scheduler.process_scheduler_input(marker(&cut));
    assert!(scheduler.held_for_cut(1));
    let past_window = CutWindow::on(&scheduler.shared, cut.hlc)
        .hold_until
        .saturating_add(1);
    scheduler
        .shared
        .hlc_clock
        .update(nodedb_types::Hlc::new(past_window, 0));
    assert!(scheduler.release_cut_holds());
    assert!(!scheduler.held_for_cut(1));
}
