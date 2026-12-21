use std::sync::{Arc, RwLock};
use std::time::Duration;

use nodedb_cluster::RoutingTable;

use super::*;
use crate::bridge::dispatch::Dispatcher;
use crate::control::cluster::snapshot_applier::DataPlaneSnapshotApplier;
use crate::control::state::SharedState;
use crate::types::TenantDataSnapshot;
use crate::wal::WalManager;

/// Wait up to five seconds until core 0's ring holds `len` requests.
async fn core_ring_holds(sides: &[crate::bridge::dispatch::CoreChannelDataSide], len: usize) {
    let deadline = std::time::Instant::now() + Duration::from_secs(5);
    while sides[0].request_rx.len() < len {
        assert!(
            std::time::Instant::now() < deadline,
            "core 0's ring holds {} requests, expected {len}",
            sides[0].request_rx.len()
        );
        tokio::time::sleep(Duration::from_millis(5)).await;
    }
}

/// A purge that ends its hold with a core still able to run it stays safe
/// only while an install dispatched later runs behind it on that core.
/// That order holds while both take one priority and one database, so the
/// WFQ, the ring and the core's queue all keep them in dispatch order. A
/// change to either request's priority or database fails this test.
#[tokio::test(flavor = "multi_thread")]
async fn an_install_dispatched_after_a_purge_stays_behind_it_on_the_core() {
    let dir = tempfile::tempdir().expect("tempdir");
    let wal =
        Arc::new(WalManager::open_for_testing(&dir.path().join("order.wal")).expect("test WAL"));
    let (dispatcher, mut sides) = Dispatcher::new(1, 64);
    let shared = SharedState::new(dispatcher, wal).expect("shared state");

    let purging = {
        let shared = Arc::clone(&shared);
        tokio::spawn(async move {
            super::super::purge::purge_on_every_core(
                &shared,
                &BTreeSet::from([3]),
                &BTreeSet::from([1]),
                &[],
            )
            .await
        })
    };
    core_ring_holds(&sides, 1).await;

    let installing = {
        let shared = Arc::clone(&shared);
        tokio::spawn(async move {
            crate::control::cluster::snapshot_install::install_on_every_core(
                &shared,
                1,
                vec![nodedb_physical::physical_plan::PhysicalPlan::Meta(
                    nodedb_physical::physical_plan::MetaOp::RestoreTenantSnapshot {
                        tenant_id: 0,
                        snapshot: Vec::new(),
                        replace_mode: true,
                        collections_to_clear: Vec::new(),
                        group_vshards: vec![3],
                    },
                )],
                Duration::from_secs(60),
            )
            .await
        })
    };
    core_ring_holds(&sides, 2).await;

    let purge = sides[0]
        .request_rx
        .try_pop()
        .expect("the purge is first on the ring")
        .inner;
    let install = sides[0]
        .request_rx
        .try_pop()
        .expect("the install is second on the ring")
        .inner;
    assert!(
        matches!(
            purge.plan,
            nodedb_physical::physical_plan::PhysicalPlan::Meta(
                nodedb_physical::physical_plan::MetaOp::PurgeDepartedVShards { .. }
            )
        ),
        "the purge runs first"
    );
    assert!(
        matches!(
            install.plan,
            nodedb_physical::physical_plan::PhysicalPlan::Meta(
                nodedb_physical::physical_plan::MetaOp::RestoreTenantSnapshot { .. }
            )
        ),
        "the install runs second"
    );
    assert_eq!(
        purge.priority, install.priority,
        "one priority keeps both on one tier of the core's queue"
    );
    assert_eq!(
        purge.database_id, install.database_id,
        "one database keeps both on one WFQ sub-queue"
    );

    purging.abort();
    installing.abort();
}

#[test]
fn a_purge_and_an_install_of_a_vshard_outside_its_residency_exclude_each_other() {
    let fence = DepartureFence::default();
    let resident = BTreeSet::from([1, 2]);
    let install = futures::executor::block_on(fence.begin_install(&HashSet::from([3])));
    assert!(
        fence.try_purge(&resident).is_none(),
        "no purge starts while an install of a vShard it purges runs"
    );
    drop(install);
    let purge = fence.try_purge(&resident).expect("the install ended");
    assert!(fence.try_purge(&resident).is_none(), "one purge at a time");
    let resident_install = futures::executor::block_on(fence.begin_install(&HashSet::from([1, 2])));
    drop(resident_install);
    drop(purge);
    assert!(fence.state().installing.is_empty());
    assert!(fence.state().purge.is_none());
}

/// Wait up to five seconds for core 0 to receive a request.
async fn core_receives(sides: &mut [crate::bridge::dispatch::CoreChannelDataSide]) -> bool {
    let deadline = std::time::Instant::now() + Duration::from_secs(5);
    loop {
        if sides[0].request_rx.try_pop().is_ok() {
            return true;
        }
        if std::time::Instant::now() > deadline {
            return false;
        }
        tokio::time::sleep(Duration::from_millis(20)).await;
    }
}

/// A group mounts here again while a purge of its vShards runs. Its
/// snapshot install reaches no core until the purge ends, and a purge
/// that finds the install running does not start.
#[tokio::test(flavor = "multi_thread")]
async fn a_rehost_install_waits_for_an_in_flight_purge() {
    let dir = tempfile::tempdir().expect("tempdir");
    let wal =
        Arc::new(WalManager::open_for_testing(&dir.path().join("fence.wal")).expect("test WAL"));
    let (dispatcher, mut sides) = Dispatcher::new(1, 64);
    let mut shared = SharedState::new(dispatcher, wal).expect("shared state");
    let routing = RoutingTable::uniform(2, &[1], 1);
    // `group_ids` lists metadata group 0 too, which homes no vShard.
    let groups: Vec<u64> = routing
        .group_ids()
        .into_iter()
        .filter(|&group_id| group_id != nodedb_cluster::METADATA_GROUP_ID)
        .collect();
    let (rehosted, kept) = (groups[0], groups[1]);
    let resident: BTreeSet<u32> = routing.vshards_for_group(kept).into_iter().collect();
    assert!(
        !routing.vshards_for_group(rehosted).is_empty(),
        "the re-hosted group homes vShards the purge covers"
    );
    Arc::get_mut(&mut shared)
        .expect("unshared state")
        .cluster_routing = Some(Arc::new(RwLock::new(routing)));

    let snapshot = TenantDataSnapshot {
        group_calvin: Some(crate::types::GroupCalvinCut::default()),
        ..Default::default()
    };
    let bytes = zerompk::to_msgpack_vec(&snapshot).expect("encode snapshot");
    let applier = Arc::new(DataPlaneSnapshotApplier::new(Arc::clone(&shared)));

    // The departure pass read a residency without the group, and purges.
    let purge = shared
        .departure_fence
        .try_purge(&resident)
        .expect("no install runs");
    let installing = {
        let applier = Arc::clone(&applier);
        let bytes = bytes.clone();
        tokio::spawn(async move { applier.install(rehosted, &bytes).await })
    };
    tokio::time::sleep(Duration::from_millis(300)).await;
    assert!(
        sides[0].request_rx.try_pop().is_err(),
        "no core receives the install while the purge runs"
    );

    drop(purge);
    assert!(
        core_receives(&mut sides).await,
        "the install reaches the core once the purge ended"
    );
    assert!(
        shared.departure_fence.try_purge(&resident).is_none(),
        "no purge starts while the install of a vShard it purges runs"
    );

    installing.abort();
    let _ = installing.await;
    assert!(
        shared.departure_fence.try_purge(&resident).is_some(),
        "a purge starts once the install ended"
    );
}
