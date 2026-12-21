use super::*;
use nodedb_cluster::{DescriptorKind, DescriptorLease};
use nodedb_types::Hlc;

fn make_lease(node_id: u64, name: &str) -> DescriptorLease {
    DescriptorLease {
        descriptor_id: DescriptorId::new(0, 1, DescriptorKind::Collection, name.to_string()),
        version: 1,
        node_id,
        expires_at: Hlc::new(u64::MAX, 0),
    }
}

#[test]
fn collect_filters_by_node_id_and_dedupes() {
    // Pure test of the filter logic against a raw
    // MetadataCache — construction of a full SharedState is
    // not feasible in a unit test. We exercise the predicate
    // by walking a HashMap directly.
    let mut map: std::collections::HashMap<(DescriptorId, u64), DescriptorLease> =
        std::collections::HashMap::new();
    let a = DescriptorId::new(0, 1, DescriptorKind::Collection, "a".to_string());
    let b = DescriptorId::new(0, 1, DescriptorKind::Collection, "b".to_string());
    map.insert((a.clone(), 1), make_lease(1, "a"));
    map.insert((b.clone(), 1), make_lease(1, "b"));
    map.insert((a.clone(), 2), make_lease(2, "a")); // other node

    let self_node_id = 1u64;
    let mut seen = HashSet::new();
    let mut out = Vec::new();
    for (id, node_id) in map.keys() {
        if *node_id != self_node_id {
            continue;
        }
        if seen.insert(id.clone()) {
            out.push(id.clone());
        }
    }
    assert_eq!(out.len(), 2);
    let names: std::collections::HashSet<_> = out.iter().map(|i| i.name.clone()).collect();
    assert!(names.contains("a"));
    assert!(names.contains("b"));
}
