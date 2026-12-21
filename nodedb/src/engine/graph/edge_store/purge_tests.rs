use super::*;
use crate::engine::graph::edge_store::temporal::{EdgeValuePayload, versioned_edge_key};
use crate::types::VShardId;

/// Two node keys whose key vShards differ.
fn two_homes() -> (String, String) {
    let a = "n0".to_string();
    let home = VShardId::from_key(a.as_bytes());
    let b = (1..4096)
        .map(|i| format!("n{i}"))
        .find(|k| VShardId::from_key(k.as_bytes()) != home)
        .expect("a second home in 4096 keys");
    (a, b)
}

/// A tenant's group purge takes that tenant's edges with an endpoint home
/// in the group. Another tenant's edge and an edge homed elsewhere stay.
#[test]
fn a_tenant_homed_purge_keeps_other_tenants_and_other_homes() {
    let dir = tempfile::tempdir().expect("tempdir");
    let store = EdgeStore::open(&dir.path().join("graph.redb")).expect("open");
    let (a, b) = two_homes();
    let value = EdgeValuePayload::new(0, i64::MAX, Vec::new())
        .encode()
        .expect("payload");
    let tenant = TenantId::new(5);
    let other = TenantId::new(6);
    for (tid, src, dst) in [(tenant, &a, &b), (tenant, &b, &b), (other, &a, &b)] {
        let key = versioned_edge_key("g", src, "L", dst, 1).expect("key");
        store.put_edge_raw(0, tid, &key, &value).expect("put");
    }

    let group: HashSet<u32> = [VShardId::from_key(a.as_bytes()).as_u32()].into();
    assert_eq!(
        store.purge_tenant_homed(0, tenant, &group).expect("purge"),
        1
    );
    assert_eq!(store.export_edges().expect("export").len(), 2);
}

/// A group install purges exactly the edges with an endpoint home in the
/// group, in every collection: an edge whose collection homes in the
/// group but whose endpoints do not stays.
#[test]
fn purge_homed_takes_exactly_the_group_edges() {
    let dir = tempfile::tempdir().expect("tempdir");
    let store = EdgeStore::open(&dir.path().join("graph.redb")).expect("open");
    let (a, b) = two_homes();
    let value = EdgeValuePayload::new(0, i64::MAX, Vec::new())
        .encode()
        .expect("payload");
    let tid = TenantId::new(1);
    for (src, dst) in [(&a, &a), (&a, &b), (&b, &b)] {
        let key = versioned_edge_key("g", src, "L", dst, 1).expect("key");
        store.put_edge_raw(0, tid, &key, &value).expect("put");
    }

    let group: HashSet<u32> = [VShardId::from_key(a.as_bytes()).as_u32()].into();
    assert_eq!(store.purge_homed(&group).expect("purge"), 2);

    let left: Vec<String> = store
        .export_edges()
        .expect("export")
        .into_iter()
        .map(|(_, _, key, _)| key)
        .collect();
    let kept = versioned_edge_key("g", &b, "L", &b, 1).expect("key");
    assert_eq!(left, vec![kept]);
    assert_eq!(store.purge_homed(&HashSet::new()).expect("purge"), 0);
}

/// A departure purge takes the edges whose every endpoint home left: an
/// edge with one endpoint on a vShard this node still hosts stays.
#[test]
fn purge_departed_keeps_an_edge_a_resident_vshard_holds() {
    let dir = tempfile::tempdir().expect("tempdir");
    let store = EdgeStore::open(&dir.path().join("graph.redb")).expect("open");
    let (a, b) = two_homes();
    let value = EdgeValuePayload::new(0, i64::MAX, Vec::new())
        .encode()
        .expect("payload");
    let tid = TenantId::new(1);
    for (src, dst) in [(&a, &a), (&a, &b), (&b, &b)] {
        let key = versioned_edge_key("g", src, "L", dst, 1).expect("key");
        store.put_edge_raw(0, tid, &key, &value).expect("put");
    }

    let departed: HashSet<u32> = [VShardId::from_key(a.as_bytes()).as_u32()].into();
    let resident: HashSet<u32> = [VShardId::from_key(b.as_bytes()).as_u32()].into();
    assert_eq!(
        store.purge_departed(&departed, &resident).expect("purge"),
        1
    );

    let mut left: Vec<String> = store
        .export_edges()
        .expect("export")
        .into_iter()
        .map(|(_, _, key, _)| key)
        .collect();
    left.sort();
    let mut kept = vec![
        versioned_edge_key("g", &a, "L", &b, 1).expect("key"),
        versioned_edge_key("g", &b, "L", &b, 1).expect("key"),
    ];
    kept.sort();
    assert_eq!(left, kept);
    assert_eq!(
        store
            .purge_departed(&departed, &resident)
            .expect("a second purge"),
        0,
        "the purge is idempotent"
    );
}

/// A homed label purge takes the versions of the nodes the vShards home,
/// and nothing else.
#[test]
fn a_homed_label_purge_takes_only_the_group_nodes_versions() {
    use nodedb_types::DatabaseId;
    const DB: DatabaseId = DatabaseId::DEFAULT;
    let t = TenantId::new(1);
    let labels = vec!["L".to_string()];
    let dir = tempfile::tempdir().expect("tempdir");
    let store = EdgeStore::open(&dir.path().join("graph.redb")).expect("open");
    let (moved, kept) = two_homes();
    for (node, ordinal) in [(&moved, 100), (&moved, 200), (&kept, 150)] {
        store
            .put_node_label_version(DB, t, node, ordinal, None, &labels)
            .expect("put");
    }
    let group: HashSet<u32> = [VShardId::from_key(moved.as_bytes()).as_u32()].into();
    assert_eq!(store.purge_homed_node_labels(&group).expect("purge"), 2);
    assert_eq!(
        store.scan_node_label_versions(DB, t).expect("scan"),
        vec![(kept.clone(), 150, labels.clone())]
    );
    assert_eq!(
        store
            .purge_homed_node_labels(&HashSet::new())
            .expect("purge"),
        0
    );
}
