use super::*;
use crate::types::DatabaseId;

const S1: TreeScope = TreeScope {
    database_id: DatabaseId::DEFAULT,
    tenant_id: 1,
};

#[test]
fn every_mutator_bumps_the_tenant_version() {
    let mut cache = PermissionCache::new();
    assert_eq!(cache.tenant_version(1), 0);

    let grant = PermissionGrant {
        resource_id: "doc-1".into(),
        grantee: "user-1".into(),
        level: "editor".into(),
        inherited: false,
    };
    on_grant_upsert(&mut cache, S1, &grant);
    assert_eq!(cache.tenant_version(1), 1);

    on_grant_delete(&mut cache, S1, "doc-1", "user-1");
    assert_eq!(cache.tenant_version(1), 2);

    on_edge_upsert(&mut cache, S1, "doc-1", "folder-a");
    assert_eq!(cache.tenant_version(1), 3);

    on_edge_delete(&mut cache, S1, "doc-1");
    assert_eq!(cache.tenant_version(1), 4);

    full_reload(&mut cache, S1, &[], &[]);
    assert_eq!(cache.tenant_version(1), 5);

    // An unrelated tenant is never touched.
    assert_eq!(cache.tenant_version(2), 0);
}

#[test]
fn grant_upsert_and_delete() {
    let mut cache = PermissionCache::new();

    let grant = PermissionGrant {
        resource_id: "doc-1".into(),
        grantee: "user-1".into(),
        level: "editor".into(),
        inherited: false,
    };
    on_grant_upsert(&mut cache, S1, &grant);
    assert_eq!(
        cache.get_grant(S1, "doc-1", "user-1").map(|(l, _)| l),
        Some("editor")
    );

    on_grant_delete(&mut cache, S1, "doc-1", "user-1");
    assert!(cache.get_grant(S1, "doc-1", "user-1").is_none());
}

#[test]
fn edge_upsert_replaces_old_parent() {
    let mut cache = PermissionCache::new();

    on_edge_upsert(&mut cache, S1, "doc-1", "folder-a");
    assert_eq!(cache.get_parent(S1, "doc-1"), Some("folder-a"));

    // Move doc-1 to folder-b.
    on_edge_upsert(&mut cache, S1, "doc-1", "folder-b");
    assert_eq!(cache.get_parent(S1, "doc-1"), Some("folder-b"));
    // Old parent no longer has doc-1 as child.
    assert!(cache.get_children(S1, "folder-a").is_empty());
}

#[test]
fn full_reload_populates_cache() {
    let mut cache = PermissionCache::new();

    let edges = vec![
        ("folder-1".into(), "workspace".into()),
        ("doc-1".into(), "folder-1".into()),
    ];
    let grants = vec![PermissionGrant {
        resource_id: "workspace".into(),
        grantee: "user-1".into(),
        level: "owner".into(),
        inherited: false,
    }];

    full_reload(&mut cache, S1, &edges, &grants);

    assert_eq!(cache.get_parent(S1, "doc-1"), Some("folder-1"));
    assert_eq!(cache.get_parent(S1, "folder-1"), Some("workspace"));
    assert_eq!(
        cache.get_grant(S1, "workspace", "user-1").map(|(l, _)| l),
        Some("owner")
    );
}
