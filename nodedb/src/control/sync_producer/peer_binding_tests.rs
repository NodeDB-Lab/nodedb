use std::sync::Arc;

use super::*;
use crate::control::security::catalog::SystemCatalog;

fn open_registry() -> (tempfile::TempDir, SyncProducerRegistry) {
    let dir = tempfile::tempdir().unwrap();
    let catalog = Arc::new(SystemCatalog::open(&dir.path().join("system.redb")).unwrap());
    let registry = SyncProducerRegistry::open(catalog).unwrap();
    (dir, registry)
}

fn key(collection: &str, peer_id: u64) -> PeerBindingKey {
    PeerBindingKey::new(1, 2, collection, peer_id)
}

#[test]
fn an_unclaimed_peer_id_is_owned_by_its_first_producer() {
    let (_dir, registry) = open_registry();
    assert_eq!(
        registry.bind_peer(&key("docs", 7), 10, 0).unwrap(),
        PeerBindOutcome::Owned
    );
    // The same producer reconnecting keeps its own peer id.
    assert_eq!(
        registry.bind_peer(&key("docs", 7), 10, 1).unwrap(),
        PeerBindOutcome::Owned
    );
}

#[test]
fn a_second_producer_claiming_the_same_peer_id_is_refused() {
    let (_dir, registry) = open_registry();
    registry.bind_peer(&key("docs", 7), 10, 0).unwrap();
    assert_eq!(
        registry.bind_peer(&key("docs", 7), 11, 0).unwrap(),
        PeerBindOutcome::Conflict {
            owner_producer_id: 10
        }
    );
}

#[test]
fn a_peer_id_reused_in_another_collection_is_not_a_collision() {
    // Different collections are different LoroDocs, so their counter ranges
    // never meet. Refusing here would break every client that derives one
    // peer id per collection from a single base.
    let (_dir, registry) = open_registry();
    registry.bind_peer(&key("docs", 7), 10, 0).unwrap();
    assert_eq!(
        registry.bind_peer(&key("notes", 7), 11, 0).unwrap(),
        PeerBindOutcome::Owned
    );
}

#[test]
fn replicated_apply_converges_on_the_lower_producer_id() {
    // Two nodes each claimed the peer id locally before proposing. Whatever
    // order the entries arrive in, both must end up naming one owner.
    let (_dir_a, node_a) = open_registry();
    let (_dir_b, node_b) = open_registry();
    let k = key("docs", 7);

    node_a.bind_peer(&k, 10, 100).unwrap();
    node_b.bind_peer(&k, 11, 101).unwrap();

    node_a.apply_bind_peer(&k, 10, 100).unwrap();
    node_a.apply_bind_peer(&k, 11, 101).unwrap();
    node_b.apply_bind_peer(&k, 11, 101).unwrap();
    node_b.apply_bind_peer(&k, 10, 100).unwrap();

    assert_eq!(node_a.peer_owner(&k).unwrap(), Some(10));
    assert_eq!(
        node_b.peer_owner(&k).unwrap(),
        Some(10),
        "the node that lost the race must be corrected, not left diverged"
    );
}

#[test]
fn replicated_apply_is_idempotent() {
    let (_dir, registry) = open_registry();
    let k = key("docs", 7);
    registry.apply_bind_peer(&k, 10, 100).unwrap();
    registry.apply_bind_peer(&k, 10, 100).unwrap();
    assert_eq!(registry.peer_owner(&k).unwrap(), Some(10));
}

#[test]
fn bindings_are_answered_from_memory_after_reopen() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("system.redb");
    let k = key("docs", 7);
    {
        let catalog = Arc::new(SystemCatalog::open(&path).unwrap());
        let registry = SyncProducerRegistry::open(catalog).unwrap();
        registry.bind_peer(&k, 10, 0).unwrap();
    }
    let catalog = Arc::new(SystemCatalog::open(&path).unwrap());
    let registry = SyncProducerRegistry::open(catalog).unwrap();
    assert_eq!(registry.peer_owner(&k).unwrap(), Some(10));
    assert_eq!(
        registry.bind_peer(&k, 11, 0).unwrap(),
        PeerBindOutcome::Conflict {
            owner_producer_id: 10
        },
        "a binding must survive restart or the collision returns"
    );
}
