use std::sync::{Arc, RwLock};

use nodedb_cluster::RoutingTable;

use super::*;
use crate::bridge::dispatch::Dispatcher;
use crate::wal::WalManager;

fn state(dir: &std::path::Path) -> Arc<SharedState> {
    let wal = Arc::new(WalManager::open_for_testing(&dir.join("graph.wal")).expect("wal"));
    let (dispatcher, _sides) = Dispatcher::new(1, 64);
    SharedState::new(dispatcher, wal).expect("shared state")
}

/// A node with no cluster routing hosts every vShard.
#[test]
fn a_single_node_hosts_every_vshard() {
    let dir = tempfile::tempdir().expect("tempdir");
    let state = state(dir.path());
    let expected: Vec<u32> = (0..VShardId::COUNT).collect();
    assert_eq!(hosted_vshards(&state), expected);
}

/// In a cluster a node hosts only the vShards of the groups it is a
/// member of.
#[test]
fn a_cluster_node_hosts_only_its_groups_vshards() {
    let dir = tempfile::tempdir().expect("tempdir");
    let mut state = state(dir.path());
    // Two data groups at RF 1: node 1 holds group 1, node 2 holds group 2.
    // Group 1 holds the even vShards.
    let routing = Arc::new(RwLock::new(RoutingTable::uniform(2, &[1, 2], 1)));
    let shared = Arc::get_mut(&mut state).expect("sole owner of fresh state");
    shared.cluster_routing = Some(routing);
    shared.node_id = 1;

    let expected: Vec<u32> = (0..VShardId::COUNT).filter(|v| v % 2 == 0).collect();
    assert_eq!(hosted_vshards(&state), expected);
}
