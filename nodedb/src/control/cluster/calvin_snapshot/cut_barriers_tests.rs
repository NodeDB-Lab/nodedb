use std::collections::HashSet;
use std::sync::{Arc, RwLock};
use std::time::Duration;

use nodedb_cluster::RoutingTable;

use super::*;
use crate::bridge::dispatch::Dispatcher;
use crate::control::backup::cut_order::wait::await_group_barriers;
use crate::control::cluster::calvin_snapshot::{capture_calvin_cut, install_calvin_cut};
use crate::wal::WalManager;

const NODE: u64 = 1;

/// A fresh node that hosts every group of its routing table, and one
/// of those groups.
fn node() -> (Arc<SharedState>, u64, tempfile::TempDir) {
    let dir = tempfile::tempdir().unwrap();
    let wal = Arc::new(WalManager::open_for_testing(&dir.path().join("test.wal")).unwrap());
    let (dispatcher, _sides) = Dispatcher::new(1, 8);
    let mut state = SharedState::new(dispatcher, wal).unwrap();
    let routing = RoutingTable::uniform(1, &[NODE], 1);
    let group_id = routing.group_ids()[0];
    let shared = Arc::get_mut(&mut state).unwrap();
    shared.node_id = NODE;
    shared.cluster_routing = Some(Arc::new(RwLock::new(routing)));
    (state, group_id, dir)
}

fn open_cut(state: &SharedState) -> OrderedCut {
    OrderedCut {
        hlc: state.hlc_clock.now().wall_ns,
        restore_point: 0,
        capture: None,
        mirror: None,
    }
}

#[test]
fn a_snapshot_carries_the_barriers_at_or_below_its_cut() {
    let (leader, group_id, _dir) = node();
    let cut = open_cut(&leader);
    let closed = OrderedCut {
        hlc: 1,
        ..cut.clone()
    };
    let later = OrderedCut {
        hlc: cut.hlc + 1,
        ..cut.clone()
    };
    leader.calvin.cut_barriers.note_applied(&cut, group_id, 40);
    leader
        .calvin
        .cut_barriers
        .note_applied(&closed, group_id, 30);
    leader
        .calvin
        .cut_barriers
        .note_applied(&later, group_id, 60);
    crate::control::pitr::restore_point::persist_cut_floor(&leader, group_id, 40, cut.hlc).unwrap();
    crate::control::pitr::restore_point::persist_cut_floor(&leader, group_id, 60, later.hlc)
        .unwrap();

    let captured = capture_calvin_cut(&leader, group_id, &HashSet::new(), 7, 50).unwrap();
    assert_eq!(
        captured.cut_barriers,
        [cut.covered_at(40)],
        "a closed window and a barrier above the cut stay behind"
    );
    assert_eq!(
        captured.cut_floors,
        [CutFloor {
            index: 40,
            watermark: cut.hlc
        }]
    );
}

#[tokio::test]
async fn an_installed_barrier_ends_a_pending_cut_wait() {
    let (leader, group_id, _leader_dir) = node();
    let cut = open_cut(&leader);
    leader.calvin.cut_barriers.note_applied(&cut, group_id, 40);
    crate::control::pitr::restore_point::persist_cut_floor(&leader, group_id, 40, cut.hlc).unwrap();
    let captured = capture_calvin_cut(&leader, group_id, &HashSet::new(), 7, 50).unwrap();

    let (follower, follower_group, _follower_dir) = node();
    assert_eq!(follower_group, group_id);
    let waiting = {
        let follower = Arc::clone(&follower);
        let cut = cut.clone();
        tokio::spawn(async move {
            let deadline = tokio::time::Instant::now() + Duration::from_secs(10);
            await_group_barriers(&follower, &cut, &[group_id], deadline).await
        })
    };
    tokio::task::yield_now().await;
    assert!(!waiting.is_finished(), "no barrier applied on the follower");

    // The install raises the follower's applied index past the snapshot.
    follower.group_watchers.bump(group_id, 50);
    install_calvin_cut(&follower, group_id, &HashSet::new(), captured).unwrap();
    assert_eq!(
        follower.calvin.cut_barriers.applied(cut.key(), group_id),
        Some(40)
    );
    assert_eq!(
        follower.pitr.recorded_cuts().watermark_below(group_id, 51),
        Some(cut.hlc),
        "the apply loop raises later entries above the cut"
    );
    assert_eq!(
        follower
            .credentials
            .catalog()
            .group_cut_floors(group_id)
            .unwrap()
            .len(),
        1,
        "the floor outlives a restart"
    );
    tokio::time::timeout(Duration::from_secs(5), waiting)
        .await
        .expect("the install wakes the wait")
        .expect("the wait runs")
        .expect("the cut wait succeeds");
}
