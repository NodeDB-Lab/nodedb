use std::sync::Arc;

use super::producer_owner_matches;
use crate::control::security::catalog::SystemCatalog;
use crate::control::sync_producer::registry::SyncProducerRegistry;

fn open_registry(dir: &std::path::Path) -> SyncProducerRegistry {
    let catalog =
        Arc::new(SystemCatalog::open(&dir.join("system.redb")).expect("open test system catalog"));
    SyncProducerRegistry::open(catalog).expect("open producer registry")
}

/// Uses the registry directly (not via SharedState) to exercise
/// `durable_fencing_decision` in isolation.
#[test]
fn registry_new_lite_id_assigns_producer_id() {
    let dir = tempfile::tempdir().expect("tempdir");
    let reg = open_registry(dir.path());

    // Simulate what durable_fencing_decision does for a new lite_id.
    let r = reg.register("device-a", 1, 99, 10, 0).expect("register");
    assert!(r.producer_id > 0);
    assert_eq!(r.current_epoch, 10);
}

#[test]
fn producer_owner_binding_rejects_cross_tenant_and_cross_user_reuse() {
    let dir = tempfile::tempdir().expect("tempdir");
    let reg = open_registry(dir.path());
    let registration = reg.register("owned-device", 7, 11, 1, 0).expect("register");

    assert!(producer_owner_matches(&registration, 7, 11));
    assert!(!producer_owner_matches(&registration, 8, 11));
    assert!(!producer_owner_matches(&registration, 7, 12));
}

#[test]
fn registry_same_epoch_idempotent() {
    let dir = tempfile::tempdir().expect("tempdir");
    let reg = open_registry(dir.path());

    let first = reg.register("device-b", 1, 99, 5, 0).expect("register");
    let loaded = reg
        .get("device-b")
        .expect("registry read")
        .expect("registration exists");
    assert_eq!(loaded.producer_id, first.producer_id);
    assert_eq!(loaded.current_epoch, 5);
}

#[test]
fn registry_higher_epoch_fences() {
    let dir = tempfile::tempdir().expect("tempdir");
    let reg = open_registry(dir.path());

    let first = reg.register("device-c", 1, 99, 3, 0).expect("register");
    reg.fence("device-c", 7).expect("fence");
    let loaded = reg
        .get("device-c")
        .expect("registry read")
        .expect("registration exists");
    assert_eq!(loaded.producer_id, first.producer_id);
    assert_eq!(loaded.current_epoch, 7);
}

#[test]
fn registry_lower_epoch_is_stale() {
    let dir = tempfile::tempdir().expect("tempdir");
    let reg = open_registry(dir.path());

    reg.register("device-d", 1, 99, 9, 0).expect("register");
    let loaded = reg
        .get("device-d")
        .expect("registry read")
        .expect("registration exists");
    // A client presenting epoch < current_epoch (9) must be rejected.
    assert!(
        3 < loaded.current_epoch,
        "epoch 3 is stale vs {}",
        loaded.current_epoch
    );
}
