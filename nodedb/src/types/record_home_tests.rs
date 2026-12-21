use super::*;
use nodedb_types::DatabaseId;

/// Two node keys whose key vShards differ.
fn cross_shard_pair() -> (String, String) {
    let src = "n0".to_string();
    let home = VShardId::from_key(src.as_bytes());
    let dst = (1..4096)
        .map(|i| format!("n{i}"))
        .find(|k| VShardId::from_key(k.as_bytes()) != home)
        .expect("a key on another vShard");
    (src, dst)
}

#[test]
fn a_row_lives_on_its_collection_home() {
    let key = CollectionKey::from_bare(DatabaseId::new(1025), "orders");
    let homes = RecordHomes::of(HomedRecord::Row(key));
    assert_eq!(homes.owner(), key.vshard());
    assert!(homes.is_single());
    assert_eq!(homes.second(), key.vshard());
    assert_eq!(homes.iter().collect::<Vec<_>>(), vec![key.vshard()]);
}

#[test]
fn a_cross_shard_edge_lives_on_both_endpoint_homes() {
    let (src, dst) = cross_shard_pair();
    let src_home = VShardId::from_key(src.as_bytes());
    let dst_home = VShardId::from_key(dst.as_bytes());

    let homes = RecordHomes::of(HomedRecord::Edge {
        src: &src,
        dst: &dst,
    });
    assert_eq!(homes, RecordHomes::edge(&src, &dst));
    assert_eq!(homes.owner(), src_home);
    assert_eq!(homes.second(), dst_home);
    assert!(!homes.is_single());
    assert_eq!(homes.iter().collect::<Vec<_>>(), vec![src_home, dst_home]);
}

#[test]
fn a_same_shard_edge_lives_on_one_home() {
    let homes = RecordHomes::edge("a", "a");
    assert!(homes.is_single());
    assert_eq!(homes.iter().count(), 1);
    assert_eq!(homes.write_homes(true).count(), 1);
}

#[test]
fn write_homes_drop_the_peer_without_dual_homing() {
    let (src, dst) = cross_shard_pair();
    let homes = RecordHomes::edge(&src, &dst);
    assert_eq!(homes.write_homes(true).count(), 2);
    assert_eq!(
        homes.write_homes(false).collect::<Vec<_>>(),
        vec![homes.owner()]
    );
}

#[test]
fn a_bind_in_an_edge_collection_also_lives_on_its_key_home() {
    let collection = CollectionKey::from_bare(DatabaseId::DEFAULT, "follows");
    let key = (0..4096)
        .map(|i| format!("n{i}"))
        .find(|k| VShardId::from_key(k.as_bytes()) != collection.vshard())
        .expect("a key off the collection home");
    let bind = |holds_edges| {
        RecordHomes::of(HomedRecord::Bind {
            collection,
            key: key.as_bytes(),
            holds_edges,
        })
    };
    let edges = bind(true);
    assert_eq!(edges.owner(), collection.vshard());
    assert_eq!(edges.second(), VShardId::from_key(key.as_bytes()));
    assert_eq!(
        edges.second(),
        RecordHomes::edge(&key, "x").owner(),
        "the bind home is the home a live edge write binds the endpoint on"
    );
    let rows_only = bind(false);
    assert!(rows_only.is_single());
    assert_eq!(rows_only.owner(), collection.vshard());
}

#[test]
fn node_labels_live_on_the_node_key_home() {
    let (node, other) = cross_shard_pair();
    let homes = RecordHomes::of(HomedRecord::NodeLabels { node: &node });
    assert!(homes.is_single());
    assert_eq!(homes.owner(), VShardId::from_key(node.as_bytes()));
    assert_eq!(
        homes.owner(),
        RecordHomes::edge(&node, &other).owner(),
        "a node's labels live where its outgoing edges are owned"
    );
    let home: HashSet<u32> = [homes.owner().as_u32()].into();
    assert!(homes.owned_by(&home));
    let elsewhere: HashSet<u32> = [VShardId::from_key(other.as_bytes()).as_u32()].into();
    assert!(!homes.owned_by(&elsewhere));
}

#[test]
fn membership_checks_use_every_home_or_the_owner() {
    let (src, dst) = cross_shard_pair();
    let homes = RecordHomes::edge(&src, &dst);
    let dst_only: HashSet<u32> = [homes.second().as_u32()].into_iter().collect();
    let src_only: HashSet<u32> = [homes.owner().as_u32()].into_iter().collect();
    assert!(homes.intersects(&dst_only));
    assert!(!homes.owned_by(&dst_only));
    assert!(homes.intersects(&src_only));
    assert!(homes.owned_by(&src_only));
    assert!(!homes.intersects(&HashSet::new()));
}
