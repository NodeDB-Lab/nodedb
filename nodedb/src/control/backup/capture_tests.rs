use super::*;
use nodedb_types::{CollectionKey, QualifiedCollection};

const DB: DatabaseId = DatabaseId::new(1025);

fn captured(names: &[&str]) -> BTreeSet<String> {
    names.iter().map(|n| (*n).to_string()).collect()
}

#[test]
fn a_captured_collection_keeps_its_home_vshard() {
    let names = captured(&["orders"]);
    let stored = QualifiedCollection::new(DB, "orders");
    let expected = CollectionKey::from_bare(DB, "orders").vshard();
    let collection = stored.as_str();
    let homes = homes_if_captured(DB, &names, StoredRecord::Row { collection })
        .unwrap()
        .expect("captured collection");
    assert_eq!(homes.owner(), expected);
    assert!(homes.is_single());
}

#[test]
fn a_bare_name_outside_the_default_database_is_refused() {
    let names = captured(&["orders"]);
    let row = StoredRecord::Row {
        collection: "orders",
    };
    assert!(homes_if_captured(DB, &names, row).is_err());
}

#[test]
fn an_uncaptured_collection_has_no_homes() {
    let names = captured(&["orders"]);
    let stored = QualifiedCollection::new(DB, "invoices");
    let row = StoredRecord::Row {
        collection: stored.as_str(),
    };
    assert!(homes_if_captured(DB, &names, row).unwrap().is_none());
    let edge = StoredRecord::Edge {
        collection: stored.as_str(),
        src: "a",
        dst: "b",
    };
    assert!(homes_if_captured(DB, &names, edge).unwrap().is_none());
}

#[test]
fn a_captured_edge_is_homed_on_its_endpoints() {
    let names = captured(&["follows"]);
    let stored = QualifiedCollection::new(DB, "follows");
    let edge = StoredRecord::Edge {
        collection: stored.as_str(),
        src: "a",
        dst: "b",
    };
    assert_eq!(
        homes_if_captured(DB, &names, edge).unwrap(),
        Some(RecordHomes::edge("a", "b"))
    );
}

/// Four nodes, four RF=3 groups. Each node holds the edges homed on the
/// groups it replicates and is the source of the group it leads. Every
/// edge of a captured collection is captured exactly once, and no edge of
/// an uncaptured collection is captured.
#[test]
fn every_edge_is_captured_once_when_nodes_outnumber_rf() {
    const NODES: u32 = 4;
    const RF: u32 = 3;
    const TID: u64 = 7;
    let group_of = |vshard: crate::types::VShardId| vshard.as_u32() % NODES;
    let replicates = |node: u32, group: u32| (0..RF).any(|i| (group + i) % NODES == node);

    let names = captured(&["follows"]);
    let follows = QualifiedCollection::new(DB, "follows");
    let other = QualifiedCollection::new(DB, "likes");
    let key = |collection: &str, i: u32| {
        crate::engine::graph::edge_store::versioned_edge_key(
            collection,
            &format!("u{i}"),
            "L",
            &format!("v{}", i * 7 + 3),
            1,
        )
        .expect("edge key")
    };
    let edges: Vec<String> = (0..256).map(|i| key(follows.as_str(), i)).collect();
    let uncaptured: Vec<String> = (0..16).map(|i| key(other.as_str(), i)).collect();
    let cross = edges
        .iter()
        .filter_map(|k| StoredRecord::from_edge_key(k))
        .filter(|r| !homes_of_stored(DB, *r).unwrap().is_single())
        .count();
    assert!(cross > 0, "the fixture holds cross-shard edges");

    let mut seen: std::collections::BTreeMap<String, usize> = Default::default();
    for node in 0..NODES {
        let held: Vec<(String, Vec<u8>)> = edges
            .iter()
            .chain(&uncaptured)
            .filter(|k| {
                StoredRecord::from_edge_key(k).is_some_and(|r| {
                    homes_of_stored(DB, r)
                        .unwrap()
                        .iter()
                        .any(|home| replicates(node, group_of(home)))
                })
            })
            .map(|k| (k.clone(), vec![]))
            .collect();
        let body = zerompk::to_msgpack_vec(&TenantDataSnapshot {
            edges: held,
            ..Default::default()
        })
        .expect("encode");
        let source: HashSet<u32> = (0..nodedb_cluster::routing::VSHARD_COUNT)
            .filter(|v| v % NODES == node)
            .collect();
        let kept = decode_owned(&body, u64::from(node), TID, DB, &source, &names).expect("decode");
        for (k, _) in kept.edges {
            *seen.entry(k).or_default() += 1;
        }
    }
    for k in &edges {
        assert_eq!(seen.get(k), Some(&1), "edge {k:?} captured once");
    }
    assert_eq!(seen.len(), edges.len(), "no uncaptured edge is kept");
}

#[test]
fn the_filter_drops_every_entry_of_an_uncaptured_collection() {
    let names = captured(&["orders"]);
    let all: HashSet<u32> = (0..nodedb_cluster::routing::VSHARD_COUNT).collect();
    let kept = QualifiedCollection::new(DB, "orders");
    let dropped = QualifiedCollection::new(DB, "invoices");
    let mut snap = TenantDataSnapshot {
        kv_tables: vec![
            (format!("1025:7:{}", kept.as_str()), vec![1]),
            (format!("1025:7:{}", dropped.as_str()), vec![2]),
        ],
        ..Default::default()
    };
    retain_tenant_data_for_vshards(&mut snap, 7, &all, |record| {
        homes_if_captured(DB, &names, record)
    })
    .unwrap();
    assert_eq!(
        snap.kv_tables,
        vec![(format!("1025:7:{}", kept.as_str()), vec![1])]
    );
}
