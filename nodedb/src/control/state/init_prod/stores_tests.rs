use super::*;
use crate::control::security::catalog::SystemCatalog;
use crate::control::security::catalog::emergency::StoredEmergencyLockdown;

fn catalog() -> (SystemCatalog, tempfile::TempDir) {
    let dir = tempfile::tempdir().expect("create test directory");
    let catalog = SystemCatalog::open(&dir.path().join("system.redb")).expect("open catalog");
    (catalog, dir)
}

#[test]
fn a_stored_lockdown_locks_the_node_at_boot() {
    let (catalog, _dir) = catalog();
    catalog
        .put_emergency_lockdown(&StoredEmergencyLockdown {
            reason: "incident".into(),
            set_by: "root".into(),
            set_at_ms: 7,
        })
        .expect("put");
    let emergency = EmergencyState::default();
    restore_persisted_lockdown(&emergency, &catalog, false);
    assert!(emergency.is_locked_down());
    assert!(emergency.lockdown_info().expect("info").persistent);
}

#[test]
fn no_stored_lockdown_leaves_the_node_open() {
    let (catalog, _dir) = catalog();
    let emergency = EmergencyState::default();
    restore_persisted_lockdown(&emergency, &catalog, false);
    assert!(!emergency.is_locked_down());
}

#[test]
fn the_one_boot_override_leaves_the_node_open_and_keeps_the_row() {
    let (catalog, _dir) = catalog();
    catalog
        .put_emergency_lockdown(&StoredEmergencyLockdown {
            reason: "incident".into(),
            set_by: "root".into(),
            set_at_ms: 7,
        })
        .expect("put");
    let emergency = EmergencyState::default();
    restore_persisted_lockdown(&emergency, &catalog, true);
    assert!(!emergency.is_locked_down());
    assert!(emergency.boot_override());
    assert!(catalog.load_emergency_lockdown().expect("load").is_some());

    let next_boot = EmergencyState::default();
    restore_persisted_lockdown(&next_boot, &catalog, false);
    assert!(next_boot.is_locked_down());
}

#[test]
fn the_override_with_no_stored_lockdown_marks_nothing() {
    let (catalog, _dir) = catalog();
    let emergency = EmergencyState::default();
    restore_persisted_lockdown(&emergency, &catalog, true);
    assert!(!emergency.boot_override());
}
