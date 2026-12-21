use super::*;
use nodedb_cluster::{NodeInfo, NodeState};

fn node(id: u64, v: u16) -> NodeInfo {
    NodeInfo::new(
        id,
        format!("10.0.0.{id}:9400").parse().unwrap(),
        NodeState::Active,
    )
    .with_wire_version(v)
}

#[test]
fn empty_topology_falls_back_to_local() {
    let topo = ClusterTopology::new();
    let v = compute_from_topology(&topo);
    assert_eq!(v.node_count, 0);
    assert_eq!(v.min_version, WIRE_FORMAT_VERSION);
    assert_eq!(v.max_version, WIRE_FORMAT_VERSION);
    assert!(!v.is_mixed_version());
    assert!(v.all_upgraded());
}

#[test]
fn single_version_cluster() {
    let mut topo = ClusterTopology::new();
    topo.add_node(node(1, WIRE_FORMAT_VERSION));
    topo.add_node(node(2, WIRE_FORMAT_VERSION));
    topo.add_node(node(3, WIRE_FORMAT_VERSION));
    let v = compute_from_topology(&topo);
    assert_eq!(v.node_count, 3);
    assert!(!v.is_mixed_version());
    assert!(v.all_upgraded());
    assert!(v.is_supported_spread());
}

#[test]
fn mixed_version_n_minus_1() {
    if WIRE_FORMAT_VERSION < 2 {
        return;
    }
    let mut topo = ClusterTopology::new();
    topo.add_node(node(1, WIRE_FORMAT_VERSION));
    topo.add_node(node(2, WIRE_FORMAT_VERSION));
    topo.add_node(node(3, WIRE_FORMAT_VERSION - 1));
    let v = compute_from_topology(&topo);
    assert!(v.is_mixed_version());
    assert!(!v.all_upgraded());
    assert!(v.is_supported_spread());
    assert_eq!(v.min_version, WIRE_FORMAT_VERSION - 1);
}

#[test]
fn unsupported_spread_detected() {
    if WIRE_FORMAT_VERSION < 3 {
        return;
    }
    let mut topo = ClusterTopology::new();
    topo.add_node(node(1, WIRE_FORMAT_VERSION));
    topo.add_node(node(2, WIRE_FORMAT_VERSION - 2));
    let v = compute_from_topology(&topo);
    assert_eq!(v.version_spread(), 2);
    assert!(!v.is_supported_spread());
}

#[test]
fn feature_gated_on_min_version() {
    let mut topo = ClusterTopology::new();
    topo.add_node(node(1, 2));
    topo.add_node(node(2, 2));
    topo.add_node(node(3, 1));
    let v = compute_from_topology(&topo);
    assert!(!v.can_activate_feature(2));

    let mut topo = ClusterTopology::new();
    topo.add_node(node(1, 2));
    topo.add_node(node(2, 2));
    topo.add_node(node(3, 2));
    let v = compute_from_topology(&topo);
    assert!(v.can_activate_feature(2));
}

#[test]
fn node_removal_recomputes() {
    let mut topo = ClusterTopology::new();
    topo.add_node(node(1, 2));
    topo.add_node(node(2, 1));
    let v = compute_from_topology(&topo);
    assert!(v.is_mixed_version());

    topo.remove_node(2);
    let v = compute_from_topology(&topo);
    assert!(!v.is_mixed_version());
    assert_eq!(v.min_version, 2);
}
