use super::{
    StoredRecord, extract_db_scoped_collection, extract_db_tenant_scoped_collection,
    homes_of_stored, vshard_of_stored,
};
use nodedb_types::DatabaseId;

/// A qualified Data-Plane name in a named database routes to the vShard
/// of its bare catalog key, never to the vShard of the qualified string.
#[test]
fn a_stored_name_routes_by_its_bare_key() {
    use nodedb_types::{CollectionKey, DatabaseId, QualifiedCollection};

    let db = DatabaseId::new(1025);
    let stored = QualifiedCollection::new(db, "orders");
    let expected =
        nodedb_cluster::routing::vshard_for_collection(CollectionKey::from_bare(db, "orders"));
    assert_eq!(
        super::vshard_of_stored(db, stored.as_str()).expect("stored name"),
        expected
    );
    assert_eq!(
        super::vshard_of_stored(DatabaseId::DEFAULT, "orders").expect("bare default name"),
        nodedb_cluster::routing::vshard_for_collection(CollectionKey::from_bare(
            DatabaseId::DEFAULT,
            "orders"
        ))
    );
}

/// A bare name outside the default database is not a stored name.
#[test]
fn a_bare_name_outside_the_default_database_is_refused() {
    assert!(super::vshard_of_stored(DatabaseId::new(1025), "orders").is_err());
    assert!(super::stored_collection_key(DatabaseId::new(1025), "orders").is_err());
}

#[test]
fn extract_db_tenant_scoped_collection_parses_key() {
    // Documents / indexes: collection is the 3rd token, suffix follows.
    assert_eq!(
        extract_db_tenant_scoped_collection("0:1:snap_rt_docs:abcd1234", 1),
        Some("snap_rt_docs")
    );
    // '\0'-delimited per-row suffix.
    assert_eq!(
        extract_db_tenant_scoped_collection("0:1:users\u{0}doc1", 1),
        Some("users")
    );
    // Vectors / timeseries: no suffix — collection is the whole remainder.
    assert_eq!(
        extract_db_tenant_scoped_collection("0:1:metrics", 1),
        Some("metrics")
    );
    // Tenant mismatch → None.
    assert_eq!(extract_db_tenant_scoped_collection("0:2:x:y", 1), None);
    // Empty collection → None.
    assert_eq!(extract_db_tenant_scoped_collection("0:1:", 1), None);
    // Too few parts → None.
    assert_eq!(extract_db_tenant_scoped_collection("0:1", 1), None);
}

#[test]
fn extract_db_scoped_collection_parses_db_prefixed_key() {
    // "{db}:{tid}:{collection}" — first two ':' are structural.
    assert_eq!(
        extract_db_scoped_collection("0:7:metrics", 7),
        Some("metrics")
    );
    // Collection can itself contain ':'.
    assert_eq!(
        extract_db_scoped_collection("0:7:a:b", 7),
        Some("a:b"),
        "collection retains embedded ':'"
    );
    // Tenant mismatch → None.
    assert_eq!(extract_db_scoped_collection("0:8:metrics", 7), None);
    // Missing collection part → None.
    assert_eq!(extract_db_scoped_collection("0:7", 7), None);
    // Empty collection → None.
    assert_eq!(extract_db_scoped_collection("0:7:", 7), None);
}

/// The vshard-ownership filter must keep a section iff its collection routes
/// into the node's assigned source vshards — and, across the three replicas
/// of an RF=3 group, the UNION of retained columnar/timeseries sections must
/// cover the data exactly once (no replica multiplication, no loss).
#[test]
fn retain_filters_append_sections_to_owning_vshard_only() {
    use super::retain_tenant_data_for_vshards;
    use crate::types::{TenantDataSnapshot, TsFlushedCollectionBlob};
    use std::collections::HashSet;

    const TID: u64 = 1;
    let homes_of = |r: StoredRecord<'_>| homes_of_stored(DatabaseId::DEFAULT, r).map(Some);
    let va = vshard_of_stored(DatabaseId::DEFAULT, "alpha").unwrap();
    let vb = vshard_of_stored(DatabaseId::DEFAULT, "beta").unwrap();
    assert_ne!(va, vb);

    let template = || TenantDataSnapshot {
        timeseries: vec![
            (format!("0:{TID}:alpha"), b"a".to_vec()),
            (format!("0:{TID}:beta"), b"b".to_vec()),
        ],
        columnar_engines: vec![
            (format!("0:{TID}:alpha"), b"a".to_vec()),
            (format!("0:{TID}:beta"), b"b".to_vec()),
        ],
        flushed_ts_segments: vec![
            TsFlushedCollectionBlob {
                collection_key: format!("0:{TID}:alpha"),
                partitions: vec![],
                cagg_image: Vec::new(),
                cagg_copy_image: Vec::new(),
            },
            TsFlushedCollectionBlob {
                collection_key: format!("0:{TID}:beta"),
                partitions: vec![],
                cagg_image: Vec::new(),
                cagg_copy_image: Vec::new(),
            },
        ],
        kv_tables: vec![(format!("0:{TID}:alpha"), b"a".to_vec())],
        ..Default::default()
    };

    // Node owning only vshard(alpha) keeps alpha sections, drops beta.
    let mut node_a = template();
    let only_a: HashSet<u32> = [va].into_iter().collect();
    retain_tenant_data_for_vshards(&mut node_a, TID, &only_a, homes_of).unwrap();
    assert_eq!(node_a.timeseries.len(), 1);
    assert_eq!(node_a.timeseries[0].0, format!("0:{TID}:alpha"));
    assert_eq!(node_a.columnar_engines.len(), 1);
    assert_eq!(node_a.flushed_ts_segments.len(), 1);
    assert_eq!(node_a.kv_tables.len(), 1);

    // Node owning only vshard(beta) keeps beta sections, drops alpha.
    let mut node_b = template();
    let only_b: HashSet<u32> = [vb].into_iter().collect();
    retain_tenant_data_for_vshards(&mut node_b, TID, &only_b, homes_of).unwrap();
    assert_eq!(node_b.timeseries.len(), 1);
    assert_eq!(node_b.timeseries[0].0, format!("0:{TID}:beta"));
    assert_eq!(node_b.kv_tables.len(), 0, "alpha kv not owned by beta node");

    // Third replica owns neither → contributes nothing for these vshards.
    let mut node_c = template();
    let none: HashSet<u32> = HashSet::new();
    retain_tenant_data_for_vshards(&mut node_c, TID, &none, homes_of).unwrap();
    assert!(node_c.timeseries.is_empty());
    assert!(node_c.columnar_engines.is_empty());

    // Union over the three replicas = each collection's append section
    // exactly once, with no ~3× multiplication.
    let union_ts = node_a.timeseries.len() + node_b.timeseries.len() + node_c.timeseries.len();
    assert_eq!(
        union_ts, 2,
        "each timeseries collection captured exactly once"
    );
}

/// A single source node owning ALL vshards (single-node / single-replica)
/// must retain every section — the filter is a no-op there.
#[test]
fn retain_is_noop_when_node_owns_all_vshards() {
    use super::retain_tenant_data_for_vshards;
    use crate::types::TenantDataSnapshot;
    use std::collections::HashSet;

    let homes_of = |r: StoredRecord<'_>| homes_of_stored(DatabaseId::DEFAULT, r).map(Some);
    let mut snap = TenantDataSnapshot {
        timeseries: vec![("0:1:alpha".into(), b"a".to_vec())],
        columnar_engines: vec![("0:1:beta".into(), b"b".to_vec())],
        kv_tables: vec![("0:1:gamma".into(), b"g".to_vec())],
        ..Default::default()
    };
    let all: HashSet<u32> = ["alpha", "beta", "gamma"]
        .iter()
        .map(|c| vshard_of_stored(DatabaseId::DEFAULT, c).unwrap())
        .collect();
    retain_tenant_data_for_vshards(&mut snap, 1, &all, homes_of).unwrap();
    assert_eq!(snap.timeseries.len(), 1);
    assert_eq!(snap.columnar_engines.len(), 1);
    assert_eq!(snap.kv_tables.len(), 1);
}

/// An edge is kept by the source of its `from_key(src)` home, never by the
/// source of its collection's home.
#[test]
fn an_edge_is_kept_by_the_source_of_its_src_home() {
    use super::retain_tenant_data_for_vshards;
    use crate::types::{TenantDataSnapshot, VShardId};
    use std::collections::HashSet;

    let collection_home = vshard_of_stored(DatabaseId::DEFAULT, "follows").unwrap();
    let src = (0..4096)
        .map(|i| format!("n{i}"))
        .find(|k| VShardId::from_key(k.as_bytes()).as_u32() != collection_home)
        .expect("a node key off the collection home");
    let src_home = VShardId::from_key(src.as_bytes()).as_u32();
    let key = format!("follows\x00{src}\x00L\x00{src}\x00{:020}", 1);
    let homes_of = |r: StoredRecord<'_>| homes_of_stored(DatabaseId::DEFAULT, r).map(Some);
    let template = || TenantDataSnapshot {
        edges: vec![(key.clone(), vec![])],
        ..Default::default()
    };

    let mut by_collection = template();
    let collection_only: HashSet<u32> = [collection_home].into_iter().collect();
    retain_tenant_data_for_vshards(&mut by_collection, 1, &collection_only, homes_of).unwrap();
    assert!(by_collection.edges.is_empty());

    let mut by_src = template();
    let src_only: HashSet<u32> = [src_home].into_iter().collect();
    retain_tenant_data_for_vshards(&mut by_src, 1, &src_only, homes_of).unwrap();
    assert_eq!(by_src.edges.len(), 1);
}

/// Array cells are kept by the source of the vShard they route to.
#[test]
fn array_cells_are_kept_by_the_source_of_their_vshard() {
    use super::retain_tenant_data_for_vshards;
    use crate::types::{ArrayCellsBlob, TenantDataSnapshot};
    use std::collections::HashSet;

    let blob = |vshard: u32| ArrayCellsBlob {
        database_id: 0,
        tenant_id: 1,
        array: "grid".into(),
        vshard,
        cells: vec![vshard as u8],
    };
    let mut snap = TenantDataSnapshot {
        arrays: vec![blob(3), blob(9)],
        ..Default::default()
    };
    let homes_of = |r: StoredRecord<'_>| homes_of_stored(DatabaseId::DEFAULT, r).map(Some);
    let source: HashSet<u32> = [9].into_iter().collect();
    retain_tenant_data_for_vshards(&mut snap, 1, &source, homes_of).unwrap();
    assert_eq!(snap.arrays, vec![blob(9)]);
}

#[test]
fn a_stored_edge_key_names_its_endpoints() {
    let key = format!("1025/follows\x00a\x00L\x00b\x00{:020}", 7);
    let record = StoredRecord::from_edge_key(&key).expect("versioned edge key");
    assert_eq!(record.collection(), "1025/follows");
    assert_eq!(
        homes_of_stored(DatabaseId::new(1025), record).unwrap(),
        crate::types::RecordHomes::edge("a", "b")
    );
    assert!(StoredRecord::from_edge_key("not-an-edge-key").is_none());
}
