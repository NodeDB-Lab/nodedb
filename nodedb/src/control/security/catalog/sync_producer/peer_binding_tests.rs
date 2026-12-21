use super::*;

fn open() -> (tempfile::TempDir, SystemCatalog) {
    let dir = tempfile::tempdir().unwrap();
    let cat = SystemCatalog::open(&dir.path().join("system.redb")).unwrap();
    (dir, cat)
}

fn binding(producer_id: u64) -> StoredPeerBinding {
    StoredPeerBinding {
        producer_id,
        bound_ms: 1_700_000_000_000,
    }
}

#[test]
fn first_writer_owns_the_peer_id() {
    let (_dir, cat) = open();
    let key = PeerBindingKey::new(1, 2, "docs", 7).encode();
    assert_eq!(
        cat.bind_peer_if_absent(&key, &binding(10))
            .unwrap()
            .producer_id,
        10
    );
    // A second producer claiming the same peer id is told who owns it and
    // does not take it over.
    assert_eq!(
        cat.bind_peer_if_absent(&key, &binding(11))
            .unwrap()
            .producer_id,
        10
    );
    assert_eq!(cat.get_peer_binding(&key).unwrap().unwrap().producer_id, 10);
}

#[test]
fn a_peer_id_is_scoped_to_one_collection() {
    // The same peer id in a different collection is a different LoroDoc and
    // cannot collide, so it must not be refused.
    let (_dir, cat) = open();
    let docs = PeerBindingKey::new(1, 2, "docs", 7).encode();
    let notes = PeerBindingKey::new(1, 2, "notes", 7).encode();
    assert_eq!(
        cat.bind_peer_if_absent(&docs, &binding(10))
            .unwrap()
            .producer_id,
        10
    );
    assert_eq!(
        cat.bind_peer_if_absent(&notes, &binding(11))
            .unwrap()
            .producer_id,
        11
    );
}

#[test]
fn keys_with_shifted_boundaries_do_not_collide() {
    // Ambiguous key encoding would silently merge two distinct documents'
    // bindings, so the collection name is pinned to the tail.
    let a = PeerBindingKey::new(1, 2, "ab", 7);
    let b = PeerBindingKey::new(1, 2, "b", 7);
    assert_ne!(a.encode(), b.encode());
}

#[test]
fn every_binding_round_trips_through_the_listing() {
    let (_dir, cat) = open();
    let key = PeerBindingKey::new(3, 4, "orders", 99);
    cat.bind_peer_if_absent(&key.encode(), &binding(12))
        .unwrap();
    let listed = cat.list_peer_bindings().unwrap();
    assert_eq!(listed.len(), 1);
    assert_eq!(listed[0].0, key);
    assert_eq!(listed[0].1.producer_id, 12);
}

#[test]
fn bindings_survive_reopen() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("system.redb");
    let key = PeerBindingKey::new(1, 1, "docs", 5).encode();
    {
        let cat = SystemCatalog::open(&path).unwrap();
        cat.bind_peer_if_absent(&key, &binding(21)).unwrap();
    }
    let cat = SystemCatalog::open(&path).unwrap();
    assert_eq!(cat.get_peer_binding(&key).unwrap().unwrap().producer_id, 21);
}
