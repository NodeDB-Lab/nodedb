use super::*;
use nodedb_cluster::ClusterTopology;

#[tokio::test]
async fn empty_topology_returns_empty_report() {
    let transport = test_transport();
    let topo = ClusterTopology::new();
    let report = warm_known_peers(&transport, &topo, 1, Duration::from_secs(1)).await;
    assert_eq!(report.attempted, 0);
    assert!(report.is_complete());
    assert_eq!(report.elapsed, Duration::ZERO);
}

#[tokio::test]
async fn self_only_topology_skips_self() {
    let transport = test_transport();
    let mut topo = ClusterTopology::new();
    topo.add_node(nodedb_cluster::NodeInfo::new(
        1,
        "127.0.0.1:65530".parse().unwrap(),
        nodedb_cluster::NodeState::Active,
    ));
    let report = warm_known_peers(&transport, &topo, 1, Duration::from_secs(1)).await;
    assert_eq!(report.attempted, 0);
}

#[tokio::test]
async fn dead_peer_is_reported_as_failure() {
    let transport = test_transport();
    let mut topo = ClusterTopology::new();
    topo.add_node(nodedb_cluster::NodeInfo::new(
        1,
        "127.0.0.1:65530".parse().unwrap(),
        nodedb_cluster::NodeState::Active,
    ));
    // 127.0.0.1:1 — reserved port, guaranteed to fail.
    topo.add_node(nodedb_cluster::NodeInfo::new(
        2,
        "127.0.0.1:1".parse().unwrap(),
        nodedb_cluster::NodeState::Active,
    ));
    let report = warm_known_peers(&transport, &topo, 1, Duration::from_millis(500)).await;
    assert_eq!(report.attempted, 1);
    assert_eq!(report.succeeded.len(), 0);
    assert_eq!(report.failed.len(), 1);
    assert_eq!(report.failed[0].0, 2);
    assert!(report.elapsed <= Duration::from_millis(700));
}

fn test_transport() -> NexarTransport {
    NexarTransport::new(
        999,
        "127.0.0.1:0".parse().unwrap(),
        nodedb_cluster::TransportCredentials::Insecure,
    )
    .expect("test transport bind")
}
