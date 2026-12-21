use std::sync::{Arc, RwLock};

use nodedb_cluster::RoutingTable;

use super::*;
use crate::bridge::dispatch::Dispatcher;
use crate::engine::graph::edge_store::Direction;
use crate::wal::WalManager;

const THIS_NODE: u64 = 1;
const OTHER_NODE: u64 = 2;

/// A node that replicates every group except `foreign_group`, which only
/// `OTHER_NODE` holds.
fn state_with_routing(foreign_group: u64) -> (Arc<SharedState>, tempfile::TempDir) {
    let directory = tempfile::tempdir().expect("temporary WAL directory");
    let wal = Arc::new(
        WalManager::open_for_testing(&directory.path().join("graph.wal")).expect("test WAL"),
    );
    let (dispatcher, _sides) = Dispatcher::new(1, 8);
    let mut state = SharedState::new(dispatcher, wal).expect("shared state");
    let mut routing = RoutingTable::uniform(4, &[THIS_NODE, OTHER_NODE], 2);
    for group_id in routing.group_ids() {
        let members = if group_id == foreign_group {
            vec![OTHER_NODE]
        } else {
            vec![THIS_NODE, OTHER_NODE]
        };
        routing.set_group_members(group_id, members);
    }
    let shared = Arc::get_mut(&mut state).expect("sole owner of fresh state");
    shared.node_id = THIS_NODE;
    shared.cluster_routing = Some(Arc::new(RwLock::new(routing)));
    (state, directory)
}

fn group_of_key(state: &SharedState, key: &str) -> u64 {
    let routing = state
        .cluster_routing
        .as_ref()
        .expect("routing")
        .read()
        .expect("lock");
    routing
        .group_for_vshard(VShardId::from_key(key.as_bytes()).as_u32())
        .expect("group of key")
}

fn neighbors_multi(node_ids: &[&str]) -> PhysicalPlan {
    PhysicalPlan::Graph(GraphOp::NeighborsMulti {
        collection: None,
        node_ids: node_ids.iter().map(|id| (*id).to_owned()).collect(),
        edge_labels: Vec::new(),
        direction: Direction::Out,
        max_results: 0,
        rls_filters: Vec::new(),
        edge_predicate: Vec::new(),
        with_properties: false,
        with_weights: false,
        scope: nodedb_physical::physical_plan::GraphReadScope::default(),
    })
}

#[test]
fn a_one_hop_lookup_reads_only_the_key_groups_of_its_nodes() {
    let (state, _dir) = state_with_routing(u64::MAX);
    let key_group = group_of_key(&state, "alice");
    let groups = graph_read_groups(&state, DatabaseId::DEFAULT, &neighbors_multi(&["alice"]))
        .expect("read groups");
    assert_eq!(groups, vec![key_group]);
    assert!(groups_hosted_here(&state).len() > 1);
}

#[test]
fn a_key_group_held_elsewhere_is_left_out() {
    let (probe, _dir) = state_with_routing(u64::MAX);
    let key_group = group_of_key(&probe, "alice");
    let (state, _dir) = state_with_routing(key_group);
    let groups = graph_read_groups(&state, DatabaseId::DEFAULT, &neighbors_multi(&["alice"]))
        .expect("read groups");
    assert!(groups.is_empty());
}

#[test]
fn a_walking_plan_reads_every_group_held_here() {
    let (state, _dir) = state_with_routing(u64::MAX);
    let plan = PhysicalPlan::Graph(GraphOp::Match {
        query: Vec::new(),
        frontier_bitmap: None,
        cluster_mode: true,
        scope: nodedb_physical::physical_plan::GraphReadScope::default(),
    });
    let mut groups = graph_read_groups(&state, DatabaseId::DEFAULT, &plan).expect("read groups");
    let mut hosted = groups_hosted_here(&state);
    groups.sort_unstable();
    hosted.sort_unstable();
    assert_eq!(groups, hosted);
}
