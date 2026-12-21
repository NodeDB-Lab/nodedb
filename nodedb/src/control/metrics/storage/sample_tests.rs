use std::sync::RwLock;

use nodedb_cluster::RoutingTable;
use nodedb_types::{DatabaseId, TenantId};

use super::*;
use crate::bridge::dispatch::Dispatcher;
use crate::wal::WalManager;

/// The led set of node 1 in two data groups that it both leads by hint.
fn two_group_led() -> (LedSet, u64, u64) {
    let dir = tempfile::tempdir().expect("tempdir");
    let wal = Arc::new(WalManager::open_for_testing(&dir.path().join("s.wal")).expect("wal"));
    let (dispatcher, _sides) = Dispatcher::new(1, 64);
    let mut state = SharedState::new(dispatcher, wal).expect("shared state");
    let mut table = RoutingTable::uniform(2, &[1, 2], 2);
    for group_id in table.group_ids() {
        table.set_leader(group_id, 1);
    }
    let even = table.group_for_vshard(0).expect("vShard 0 group");
    let odd = table.group_for_vshard(1).expect("vShard 1 group");
    let shared = Arc::get_mut(&mut state).expect("sole owner of fresh state");
    shared.cluster_routing = Some(Arc::new(RwLock::new(table)));
    shared.node_id = 1;
    (led_vshards(&state), even, odd)
}

fn key(d: u64, t: u64) -> (DatabaseId, TenantId) {
    (DatabaseId::new(d), TenantId::new(t))
}

/// Each vShard's bytes land in its own group, and a led group with no
/// bytes still appears.
#[test]
fn bytes_split_by_the_group_of_each_vshard() {
    let (led, even, odd) = two_group_led();
    assert_ne!(even, odd);
    let mut totals = VShardTotals::new();
    totals.insert((0, DatabaseId::new(1), TenantId::new(1)), 10);
    totals.insert((2, DatabaseId::new(1), TenantId::new(1)), 5);
    totals.insert((1, DatabaseId::new(1), TenantId::new(1)), 7);
    let groups = split_by_group(&led, totals).expect("split");
    assert_eq!(groups[&even].totals[&key(1, 1)], 15);
    assert_eq!(groups[&odd].totals[&key(1, 1)], 7);

    let groups = split_by_group(&led, VShardTotals::new()).expect("split");
    assert_eq!(groups.len(), 2, "every led group appears: {groups:?}");
    assert!(groups.values().all(|group| group.totals.is_empty()));
}

/// A row for a vShard this node does not lead fails the sample.
#[test]
fn a_row_outside_the_led_set_fails() {
    let led = LedSet::default();
    let mut totals = VShardTotals::new();
    totals.insert((3, DatabaseId::new(0), TenantId::new(1)), 1);
    let err = split_by_group(&led, totals).expect_err("unled vShard");
    assert!(err.to_string().contains("vShard 3"), "{err}");
}
