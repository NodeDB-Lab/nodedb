use std::collections::BTreeMap;
use std::sync::Arc;

use super::*;
use crate::control::cluster::calvin::scheduler::lock_manager::{
    LockKey, LockManager, LockMode, TxnId,
};

fn guard(lock_manager: &Arc<Mutex<LockManager>>, position: u32) -> WriteAdmissionGuard {
    let txn = TxnId::new(TxnId::AUTOCOMMIT_EPOCH, position);
    let key = LockKey::Surrogate {
        collection: Arc::from("c"),
        surrogate: position,
    };
    assert!(
        lock_manager
            .lock()
            .expect("table")
            .try_acquire(txn, BTreeMap::from([(key, LockMode::Exclusive)]))
    );
    WriteAdmissionGuard::new(Arc::clone(lock_manager), txn, None)
}

fn held_keys(lock_manager: &Arc<Mutex<LockManager>>) -> usize {
    lock_manager.lock().expect("table").lock_count()
}

/// A write's keys stay held until its entry starts, and no longer.
#[test]
fn keys_release_when_their_entry_starts() {
    let lock_manager = Arc::new(Mutex::new(LockManager::new()));
    let holds = AdmissionHolds::new();
    holds.hold(4, 10, VShardId::new(1), guard(&lock_manager, 1));
    holds.hold(4, 11, VShardId::new(1), guard(&lock_manager, 2));
    assert_eq!(held_keys(&lock_manager), 2);
    holds.release_through(4, 10);
    assert_eq!(held_keys(&lock_manager), 1);
    assert_eq!(holds.held_entries(), 1);
    holds.release_through(4, 11);
    assert_eq!(held_keys(&lock_manager), 0);
}

/// An entry that started before its proposer registered the hold
/// releases the keys at once.
#[test]
fn a_hold_on_a_started_entry_releases_at_once() {
    let lock_manager = Arc::new(Mutex::new(LockManager::new()));
    let holds = AdmissionHolds::new();
    holds.release_through(4, 12);
    holds.hold(4, 12, VShardId::new(1), guard(&lock_manager, 1));
    assert_eq!(held_keys(&lock_manager), 0);
    assert_eq!(holds.held_entries(), 0);
}

/// Another group's start releases nothing.
#[test]
fn groups_release_apart() {
    let lock_manager = Arc::new(Mutex::new(LockManager::new()));
    let holds = AdmissionHolds::new();
    holds.hold(4, 10, VShardId::new(1), guard(&lock_manager, 1));
    holds.release_through(5, 20);
    assert_eq!(held_keys(&lock_manager), 1);
}

/// A write's ordinal reservation stays open until its entry's apply
/// starts, and one landing after the start releases at once.
#[test]
fn a_reservation_releases_when_its_entry_starts() {
    let registry = crate::control::read_cut::OrdinalReservations::new();
    let holds = AdmissionHolds::new();
    let (_, first) = registry.reserve_with(|| Some(10));
    let (_, second) = registry.reserve_with(|| Some(20));
    holds.hold_reservation(4, 10, VShardId::new(1), first.expect("reserved"));
    holds.hold_reservation(4, 11, VShardId::new(1), second.expect("reserved"));
    holds.release_through(4, 10);
    assert!(
        registry.blocking(10).is_none(),
        "the started entry released"
    );
    assert!(registry.blocking(20).is_some(), "the next entry holds");
    holds.release_vshard(VShardId::new(1));
    assert!(
        registry.blocking(20).is_none(),
        "a departed vShard releases"
    );
    let (_, late) = registry.reserve_with(|| Some(30));
    holds.hold_reservation(4, 9, VShardId::new(1), late.expect("reserved"));
    assert!(
        registry.blocking(30).is_none(),
        "a started entry releases at once"
    );
}

/// A stopped scheduler drops the holds on its table.
#[test]
fn a_stopped_vshard_drops_its_holds() {
    let lock_manager = Arc::new(Mutex::new(LockManager::new()));
    let holds = AdmissionHolds::new();
    holds.hold(4, 10, VShardId::new(1), guard(&lock_manager, 1));
    holds.hold(4, 10, VShardId::new(2), guard(&lock_manager, 2));
    holds.release_vshard(VShardId::new(1));
    assert_eq!(held_keys(&lock_manager), 1);
    assert_eq!(holds.held_entries(), 1);
}
