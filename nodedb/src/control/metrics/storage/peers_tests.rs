use std::sync::{Arc, RwLock};

use nodedb_cluster::storage_share::ShareSample;
use nodedb_cluster::{ClusterTopology, NodeInfo, RoutingTable};

use super::*;
use crate::bridge::dispatch::Dispatcher;
use crate::wal::WalManager;

fn fresh_state(dir: &std::path::Path) -> Arc<SharedState> {
    let wal = Arc::new(WalManager::open_for_testing(&dir.join("p.wal")).expect("wal"));
    let (dispatcher, _sides) = Dispatcher::new(1, 64);
    SharedState::new(dispatcher, wal).expect("shared state")
}

fn topology_of(nodes: &[(u64, NodeState)]) -> Arc<RwLock<ClusterTopology>> {
    let mut topology = ClusterTopology::new();
    for (i, (node_id, node_state)) in nodes.iter().enumerate() {
        let addr = format!("127.0.0.1:{}", 9000 + i).parse().expect("addr");
        topology.add_node(NodeInfo::new(*node_id, addr, *node_state));
    }
    Arc::new(RwLock::new(topology))
}

/// No routing, or a topology of this node alone, is alone. Routing with
/// no topology, or a topology without this node, is unknown. Active and draining peers are asked, and only
/// active peers are required.
#[test]
fn membership_follows_routing_and_topology() {
    let dir = tempfile::tempdir().expect("tempdir");
    let mut state = fresh_state(dir.path());
    assert_eq!(membership(&state), Membership::Alone);

    let shared = Arc::get_mut(&mut state).expect("sole owner of fresh state");
    shared.node_id = 1;
    shared.cluster_routing = Some(Arc::new(RwLock::new(RoutingTable::uniform(1, &[1], 1))));
    shared.cluster_topology = None;
    assert_eq!(membership(&state), Membership::Unknown);

    let shared = Arc::get_mut(&mut state).expect("sole owner of fresh state");
    shared.cluster_topology = Some(topology_of(&[(1, NodeState::Active)]));
    assert_eq!(membership(&state), Membership::Alone);

    let shared = Arc::get_mut(&mut state).expect("sole owner of fresh state");
    shared.cluster_topology = Some(topology_of(&[(2, NodeState::Active)]));
    assert_eq!(membership(&state), Membership::Unknown);

    let shared = Arc::get_mut(&mut state).expect("sole owner of fresh state");
    shared.cluster_topology = Some(topology_of(&[
        (1, NodeState::Active),
        (2, NodeState::Active),
        (3, NodeState::Draining),
        (4, NodeState::Learner),
        (5, NodeState::Decommissioned),
    ]));
    assert_eq!(
        membership(&state),
        Membership::Peers {
            asked: vec![2, 3],
            required: vec![2],
        }
    );
}

/// With no transport every peer errors, and the round skips them.
#[tokio::test]
async fn no_transport_errors_every_peer() {
    let dir = tempfile::tempdir().expect("tempdir");
    let state = fresh_state(dir.path());
    let answers = fetch_peer_shares(&state, &[2, 3], Duration::from_millis(10)).await;
    assert_eq!(answers.len(), 2);
    assert!(answers.iter().all(|(_, answer)| answer.is_err()));
}

/// An answer that names another node is refused.
#[test]
fn an_answer_from_another_node_is_refused() {
    let response = StorageShareResponse {
        node_id: 4,
        sample: Some(ShareSample {
            sample_age_ms: 0,
            groups: Vec::new(),
        }),
    };
    assert!(accept(3, response.clone(), Instant::now()).is_err());
    assert!(
        accept(4, response, Instant::now())
            .expect("own answer")
            .is_some()
    );
}
