use super::*;
use crate::engine::graph::edge_store::versioned_edge_key;
use crate::types::snapshot::CrdtConstraintEntry;
use nodedb_types::QualifiedCollection;

const NUM_CORES: usize = 4;
const GROUP: u64 = 3;

fn cores() -> CoreMap {
    CoreMap::from_router(&VShardRouter::round_robin(NUM_CORES))
}

/// The core a live write to `collection` in `db` routes to.
fn home(db: u64, collection: &str) -> usize {
    let key = nodedb_types::CollectionKey::from_bare(DatabaseId::new(db), collection);
    VShardRouter::round_robin(NUM_CORES)
        .resolve(key.vshard())
        .unwrap()
}

fn endpoint_core(node: &str) -> usize {
    VShardRouter::round_robin(NUM_CORES)
        .resolve(VShardId::from_key(node.as_bytes()))
        .unwrap()
}

/// Collections whose homes cover more than one core, so a one-core
/// install is caught.
fn spread_collections() -> Vec<String> {
    let names: Vec<String> = (0..32).map(|i| format!("coll_{i}")).collect();
    let homes: std::collections::HashSet<usize> = names.iter().map(|n| home(0, n)).collect();
    assert!(homes.len() > 1, "test collections must span several cores");
    names
}

#[test]
fn rows_of_many_vshards_land_on_their_owning_cores() {
    let names = spread_collections();
    let mut snap = TenantDataSnapshot::default();
    for name in &names {
        for doc in 0..3 {
            snap.documents_versioned
                .push((format!("0:1:{name}:doc{doc}\x00{:020}", 1), b"v".to_vec()));
        }
        snap.indexes_versioned
            .push((format!("0:1:{name}:f:x:doc0\x00{:020}", 1), Vec::new()));
        snap.kv_tables.push((format!("0:1:{name}"), b"kv".to_vec()));
        snap.vectors
            .push((format!("0:1:{name}:emb"), b"vec".to_vec()));
        snap.crdt_state.push((0, 1, name.clone(), b"loro".to_vec()));
        snap.crdt_constraints.push(CrdtConstraintEntry {
            database_id: 0,
            tenant_id: 1,
            collection: name.clone(),
            version: 1,
            constraints: Vec::new(),
        });
        snap.synced_text.push(crate::types::SyncedTextEntry {
            database_id: 0,
            tenant_id: 1,
            collection: name.clone(),
            surrogate: 4,
            ordinal: 1,
            fields: vec![("title".into(), "alpha".into())],
        });
    }

    let shares = split_by_core(GROUP, snap, &cores()).unwrap();
    assert_eq!(shares.per_core.len(), NUM_CORES);

    let mut documents = 0;
    for (core, share) in shares.per_core.iter().enumerate() {
        for (key, _) in &share.documents_versioned {
            let (_, coll) = db_tenant_scoped(key).unwrap();
            assert_eq!(home(0, coll), core, "document {key} on core {core}");
            documents += 1;
        }
        for (key, _) in &share.indexes_versioned {
            assert_eq!(home(0, db_tenant_scoped(key).unwrap().1), core);
        }
        for (key, _) in &share.kv_tables {
            assert_eq!(home(0, db_scoped(key).unwrap().1), core);
        }
        for (key, _) in &share.vectors {
            assert_eq!(home(0, db_tenant_scoped(key).unwrap().1), core);
        }
        for (_, _, coll, _) in &share.crdt_state {
            assert_eq!(home(0, coll), core);
        }
        for entry in &share.crdt_constraints {
            assert_eq!(home(0, &entry.collection), core);
        }
        for entry in &share.synced_text {
            assert_eq!(home(0, &entry.collection), core);
        }
    }
    assert_eq!(documents, names.len() * 3, "no document lost or duplicated");
    let frames: usize = shares.per_core.iter().map(|s| s.synced_text.len()).sum();
    assert_eq!(frames, names.len(), "no frame lost or duplicated");
}

#[test]
fn a_named_database_routes_by_its_bare_collection_key() {
    let db = 1025;
    let stored = QualifiedCollection::new(DatabaseId::new(db), "orders");
    let snap = TenantDataSnapshot {
        documents_versioned: vec![(
            format!("{db}:1:{}:doc0\x00{:020}", stored.as_str(), 1),
            b"v".to_vec(),
        )],
        kv_tables: vec![(format!("{db}:1:{}", stored.as_str()), b"kv".to_vec())],
        ..Default::default()
    };
    let shares = split_by_core(GROUP, snap, &cores()).unwrap();
    let core = home(db, "orders");
    assert_eq!(shares.per_core[core].documents_versioned.len(), 1);
    assert_eq!(shares.per_core[core].kv_tables.len(), 1);
}

#[test]
fn an_edge_lands_on_both_endpoint_homes() {
    let (src, dst) = (0..64)
        .map(|i| (format!("a{i}"), format!("b{i}")))
        .find(|(s, d)| endpoint_core(s) != endpoint_core(d))
        .unwrap();
    let key = versioned_edge_key("g", &src, "L", &dst, 7).unwrap();
    let snap = TenantDataSnapshot {
        tenant_edges: vec![(0, 1, key.clone(), b"p".to_vec())],
        ..Default::default()
    };
    let shares = split_by_core(GROUP, snap, &cores()).unwrap();
    for (core, share) in shares.per_core.iter().enumerate() {
        let expected = usize::from(core == endpoint_core(&src) || core == endpoint_core(&dst));
        assert_eq!(share.tenant_edges.len(), expected, "core {core}");
    }
}

#[test]
fn a_nodes_labels_land_on_its_home_core() {
    let node = "a7";
    let snap = TenantDataSnapshot {
        node_labels: vec![(0, 1, node.into(), vec!["L".into()])],
        node_label_versions: vec![(0, 1, node.into(), 5, vec!["L".into()])],
        ..Default::default()
    };
    let shares = split_by_core(GROUP, snap, &cores()).unwrap();
    for (core, share) in shares.per_core.iter().enumerate() {
        let expected = usize::from(core == endpoint_core(node));
        assert_eq!(share.node_labels.len(), expected, "core {core}");
        assert_eq!(share.node_label_versions.len(), expected, "core {core}");
    }
}

#[test]
fn control_plane_sections_stay_off_the_cores() {
    let snap = TenantDataSnapshot {
        surrogate_pk: vec![SurrogateBindEntry {
            database_id: 0,
            tenant_id: 1,
            collection: "c".into(),
            pk: b"k".to_vec(),
            surrogate: 9,
        }],
        group_write_marks: vec![(1, 2, 0, "c".into(), 0)],
        group_proposal_keys: vec![(5, 0xab)],
        group_proposal_keys_complete_from: 4,
        ..Default::default()
    };
    let shares = split_by_core(GROUP, snap, &cores()).unwrap();
    assert_eq!(shares.surrogate_pk.len(), 1);
    assert_eq!(shares.group_write_marks.len(), 1);
    assert_eq!(shares.proposal_keys, vec![(5, 0xab)]);
    assert_eq!(shares.proposal_keys_complete_from, 4);
    assert!(shares.per_core.iter().all(|s| s.surrogate_pk.is_empty()
        && s.group_write_marks.is_empty()
        && s.group_proposal_keys.is_empty()));
}

#[test]
fn an_unroutable_key_fails_the_split() {
    let snap = TenantDataSnapshot {
        documents_versioned: vec![("not-a-scoped-key".into(), b"v".to_vec())],
        ..Default::default()
    };
    let err = split_by_core(GROUP, snap, &cores())
        .err()
        .expect("an unroutable key must fail");
    assert!(matches!(
        err,
        SnapshotInstallError::UnroutableKey {
            section: "documents_versioned",
            ..
        }
    ));
    assert!(!err.is_retryable());
}
