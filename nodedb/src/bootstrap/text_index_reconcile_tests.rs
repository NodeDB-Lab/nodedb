use std::sync::Arc;
use std::sync::atomic::{AtomicBool, Ordering};

use super::*;
use crate::control::server::shared::ddl::neutral::collection::index::text_drop::tests::{
    answer_failing_rebuilds, record, seed_collection, seed_record,
};

/// A `Building` record gets its build and flips to `Ready`. A `Dropping`
/// record gets its drop and leaves the catalog. A pass whose rebuilds
/// fail leaves both owed and changes neither.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn the_boot_reconcile_finishes_every_owed_full_text_step() {
    let fail = Arc::new(AtomicBool::new(true));
    let core_fail = Arc::clone(&fail);
    let cluster = crate::control::cluster::test_one_node::boot_with_core(
        |_| {},
        move |state, side| tokio::spawn(answer_failing_rebuilds(state, side, core_fail)),
    )
    .await;
    let state = Arc::clone(&cluster.state);
    seed_collection(&state);
    seed_record(&state, "ft_building", IndexRecordState::Building);
    seed_record(&state, "ft_dropping", IndexRecordState::Dropping);
    seed_record(&state, "ft_ready", IndexRecordState::Ready);

    let still_owed = reconcile_text_indexes(&state)
        .await
        .expect("the registry reads");
    assert_eq!(still_owed, 2, "both owed steps fail with the rebuild");
    assert_eq!(
        record(&state, "ft_building").map(|r| r.state),
        Some(IndexRecordState::Building)
    );
    assert_eq!(
        record(&state, "ft_dropping").map(|r| r.state),
        Some(IndexRecordState::Dropping)
    );

    fail.store(false, Ordering::Release);
    let still_owed = reconcile_text_indexes(&state)
        .await
        .expect("the registry reads");
    assert_eq!(still_owed, 0);
    assert_eq!(
        record(&state, "ft_building").map(|r| r.state),
        Some(IndexRecordState::Ready),
        "the build ran and the record is Ready"
    );
    assert!(
        record(&state, "ft_dropping").is_none(),
        "the drop ran and the record is gone"
    );
    assert_eq!(
        record(&state, "ft_ready").map(|r| r.state),
        Some(IndexRecordState::Ready),
        "a Ready record is left alone"
    );

    drop(state);
    cluster.shutdown().await;
}

/// The leader's periodic finish runs a step a boot left owed.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn the_leader_finish_runs_a_step_left_owed() {
    let fail = Arc::new(AtomicBool::new(false));
    let cluster = crate::control::cluster::test_one_node::boot_with_core(
        |_| {},
        move |state, side| tokio::spawn(answer_failing_rebuilds(state, side, fail)),
    )
    .await;
    let state = Arc::clone(&cluster.state);
    seed_collection(&state);
    seed_record(&state, "ft_building", IndexRecordState::Building);

    let still_owed = finish_owed_text_steps(&state)
        .await
        .expect("the registry reads");
    assert_eq!(still_owed, 0);
    assert_eq!(
        record(&state, "ft_building").map(|r| r.state),
        Some(IndexRecordState::Ready)
    );

    drop(state);
    cluster.shutdown().await;
}
