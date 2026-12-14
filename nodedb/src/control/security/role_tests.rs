// SPDX-License-Identifier: BUSL-1.1

use super::*;

#[test]
fn create_custom_role() {
    let store = RoleStore::new();
    store
        .create_role("analyst", TenantId::new(1), None, None)
        .unwrap();
    assert!(store.get_role("analyst").is_some());
}

#[test]
fn role_cache_remains_usable_after_panic_while_write_locked() {
    let store = RoleStore::new();
    store
        .create_role("analyst", TenantId::new(1), None, None)
        .expect("create role");

    let outcome = std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| {
        let _guard = store.roles.write();
        panic!("simulated interrupted role cache update");
    }));
    assert!(outcome.is_err());
    assert!(store.get_role("analyst").is_some());
    assert!(store.drop_role("analyst", None).expect("drop role"));
    assert!(store.get_role("analyst").is_none());
}

#[test]
fn create_with_builtin_parent() {
    let store = RoleStore::new();
    store
        .create_role("senior_analyst", TenantId::new(1), Some("readonly"), None)
        .unwrap();
    let role = store.get_role("senior_analyst").unwrap();
    assert_eq!(role.parent.as_deref(), Some("readonly"));
}

#[test]
fn create_with_custom_parent() {
    let store = RoleStore::new();
    store
        .create_role("base", TenantId::new(1), None, None)
        .unwrap();
    store
        .create_role("child", TenantId::new(1), Some("base"), None)
        .unwrap();
    assert!(store.get_role("child").is_some());
}

#[test]
fn reject_builtin_name() {
    let store = RoleStore::new();
    assert!(
        store
            .create_role("superuser", TenantId::new(1), None, None)
            .is_err()
    );
}

#[test]
fn reject_duplicate() {
    let store = RoleStore::new();
    store
        .create_role("analyst", TenantId::new(1), None, None)
        .unwrap();
    assert!(
        store
            .create_role("analyst", TenantId::new(1), None, None)
            .is_err()
    );
}

#[test]
fn reject_nonexistent_parent() {
    let store = RoleStore::new();
    assert!(
        store
            .create_role("child", TenantId::new(1), Some("nonexistent"), None)
            .is_err()
    );
}

#[test]
fn drop_role() {
    let store = RoleStore::new();
    store
        .create_role("temp", TenantId::new(1), None, None)
        .unwrap();
    assert!(store.drop_role("temp", None).unwrap());
    assert!(store.get_role("temp").is_none());
}

#[test]
fn drop_role_with_catalog_removes_role_permissions() {
    use crate::control::security::catalog::StoredPermission;

    let catalog = SystemCatalog::open_in_memory().expect("open catalog");
    let store = RoleStore::new();
    store
        .create_role("temp", TenantId::new(1), None, Some(&catalog))
        .unwrap();
    catalog
        .put_permission(&StoredPermission {
            target: "collection:0:1:docs".to_string(),
            grantee: "temp".to_string(),
            permission: "write".to_string(),
            granted_by: "admin".to_string(),
            granted_at: 1,
        })
        .unwrap();

    assert!(store.drop_role("temp", Some(&catalog)).unwrap());
    assert!(catalog.load_all_permissions().unwrap().is_empty());
}

#[test]
fn drop_builtin_rejected() {
    let store = RoleStore::new();
    assert!(store.drop_role("readonly", None).is_err());
}

#[test]
fn drop_with_children_rejected() {
    let store = RoleStore::new();
    store
        .create_role("parent", TenantId::new(1), None, None)
        .unwrap();
    store
        .create_role("child", TenantId::new(1), Some("parent"), None)
        .unwrap();
    assert!(store.drop_role("parent", None).is_err());
}

#[test]
fn resolve_inheritance_chain() {
    let store = RoleStore::new();
    store
        .create_role("base", TenantId::new(1), Some("readonly"), None)
        .unwrap();
    store
        .create_role("mid", TenantId::new(1), Some("base"), None)
        .unwrap();
    store
        .create_role("leaf", TenantId::new(1), Some("mid"), None)
        .unwrap();

    let chain = store
        .resolve_inheritance(&Role::Custom("leaf".into()))
        .unwrap();
    assert_eq!(chain.len(), 4); // leaf → mid → base → readonly
}

#[test]
fn resolve_builtin_no_chain() {
    let store = RoleStore::new();
    let chain = store.resolve_inheritance(&Role::ReadOnly).unwrap();
    assert_eq!(chain.len(), 1);
}

/// A chain of 8 custom roles (each inheriting from the previous) must
/// succeed at grant time and resolve cleanly.
#[test]
fn role_inheritance_depth_8_succeeds() {
    let store = RoleStore::new();
    // Create roles r1 … r8 where r1 has no parent, r2→r1, …, r8→r7.
    store
        .create_role("r1", TenantId::new(1), None, None)
        .unwrap();
    for i in 2..=8usize {
        let name = format!("r{i}");
        let parent = format!("r{}", i - 1);
        store
            .create_role(&name, TenantId::new(1), Some(&parent), None)
            .expect("depth-8 chain should be accepted");
    }
    // resolve_inheritance for r8 should return 8 entries.
    let chain = store
        .resolve_inheritance(&Role::Custom("r8".into()))
        .unwrap();
    assert_eq!(chain.len(), 8);
}

/// Adding a 9th ancestor must be rejected with `RoleInheritanceDepthExceeded`.
#[test]
fn role_inheritance_depth_9_rejected() {
    let store = RoleStore::new();
    store
        .create_role("r1", TenantId::new(1), None, None)
        .unwrap();
    for i in 2..=8usize {
        let name = format!("r{i}");
        let parent = format!("r{}", i - 1);
        store
            .create_role(&name, TenantId::new(1), Some(&parent), None)
            .unwrap();
    }
    // r9 → r8 would create a 9-node chain — must be rejected.
    let err = store
        .create_role("r9", TenantId::new(1), Some("r8"), None)
        .unwrap_err();
    assert!(
        matches!(err, crate::Error::RoleInheritanceDepthExceeded { .. }),
        "expected RoleInheritanceDepthExceeded, got: {err:?}"
    );
}

/// A→B→C, then attempting to grant C a parent of A must return
/// `RoleInheritanceCycle`.
#[test]
fn role_inheritance_cycle_rejected() {
    let store = RoleStore::new();
    store
        .create_role("a", TenantId::new(1), None, None)
        .unwrap();
    store
        .create_role("b", TenantId::new(1), Some("a"), None)
        .unwrap();
    store
        .create_role("c", TenantId::new(1), Some("b"), None)
        .unwrap();
    // Now try to create a new role "d" with parent "c" that would make a→b→c→d and
    // then try to make "a" a child of "c" (a cycle): create_role("a2", parent=c)
    // won't cycle, but creating any role with parent chain looping back is what we test.
    // Simulate by directly trying to insert a role whose parent chain leads back to itself.
    // The simplest test: try to create role "loop" with parent "c" AND
    // separately verify we can't create a role whose ancestor is itself.
    // Direct cycle: create role "x" with parent "x" is caught by existence check first.
    // Real test: A→B→C exists. Now drop C and re-create with parent A (not a cycle).
    // The canonical test: A inherits B, B inherits C. Try to make C's parent = A.
    // We can't mutate existing parents in this API, so test via prepare_role:
    // a has no parent, b→a, c→b. Making a role "d" with parent "c" is fine.
    // Cycle test: simulate A→B→C and try making A's chain go through C by
    // adding role "cycle_root" with parent="c" where "cycle_root" is also
    // somewhere above c — but since parents are immutable after creation,
    // we use check_inheritance_chain directly.
    //
    // Real observable cycle via public API: create roles in reverse to force a
    // cycle attempt at write time.
    let store2 = RoleStore::new();
    store2
        .create_role("roleA", TenantId::new(1), None, None)
        .unwrap();
    store2
        .create_role("roleB", TenantId::new(1), Some("roleA"), None)
        .unwrap();
    store2
        .create_role("roleC", TenantId::new(1), Some("roleB"), None)
        .unwrap();
    // Now try to create "roleA_child" with parent "roleC" — no cycle.
    store2
        .create_role("roleA_child", TenantId::new(1), Some("roleC"), None)
        .unwrap();
    // Cycle: call check_inheritance_chain directly for roleA → roleC (roleA is ancestor).
    let roles_guard = store2.roles.read();
    let err = check_inheritance_chain("roleA", "roleC", &roles_guard).unwrap_err();
    drop(roles_guard);
    assert!(
        matches!(err, crate::Error::RoleInheritanceCycle { .. }),
        "expected RoleInheritanceCycle, got: {err:?}"
    );
}

/// `resolve_inheritance` must return at most `MAX_ROLE_INHERITANCE_DEPTH`
/// entries and never spin infinitely.
#[test]
fn resolve_inheritance_bounded() {
    let store = RoleStore::new();
    // Build a valid chain of exactly MAX_ROLE_INHERITANCE_DEPTH roles.
    store
        .create_role("root", TenantId::new(1), None, None)
        .unwrap();
    let mut prev = "root".to_string();
    for i in 1..MAX_ROLE_INHERITANCE_DEPTH {
        let name = format!("node{i}");
        store
            .create_role(&name, TenantId::new(1), Some(&prev), None)
            .unwrap();
        prev = name;
    }
    let chain = store.resolve_inheritance(&Role::Custom(prev)).unwrap();
    assert!(
        chain.len() <= MAX_ROLE_INHERITANCE_DEPTH,
        "chain length {} exceeds MAX_ROLE_INHERITANCE_DEPTH {}",
        chain.len(),
        MAX_ROLE_INHERITANCE_DEPTH
    );
}
