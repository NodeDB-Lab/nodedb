use super::*;
use crate::types::DatabaseId;

const S1: TreeScope = TreeScope {
    database_id: DatabaseId::DEFAULT,
    tenant_id: 1,
};
const S2: TreeScope = TreeScope {
    database_id: DatabaseId::DEFAULT,
    tenant_id: 2,
};

fn def() -> PermissionTreeDef {
    sonic_rs::from_str(
        r#"{"resource_column":"id","graph_index":"tree","permission_table":"grants"}"#,
    )
    .expect("tree def")
}

fn grant(resource: &str, grantee: &str, level: &str) -> PermissionGrant {
    PermissionGrant {
        resource_id: resource.into(),
        grantee: grantee.into(),
        level: level.into(),
        inherited: false,
    }
}

#[test]
fn edge_hierarchy() {
    let mut cache = PermissionCache::new();
    // workspace → folder → doc
    cache.put_edge(S1, "folder-1", "workspace-1");
    cache.put_edge(S1, "doc-1", "folder-1");

    assert_eq!(cache.get_parent(S1, "doc-1"), Some("folder-1"));
    assert_eq!(cache.get_parent(S1, "folder-1"), Some("workspace-1"));
    assert_eq!(cache.get_parent(S1, "workspace-1"), None); // Root.

    let children = cache.get_children(S1, "workspace-1");
    assert_eq!(children, vec!["folder-1"]);
}

#[test]
fn grant_lookup() {
    let mut cache = PermissionCache::new();
    cache.put_grant(S1, &grant("folder-1", "user-42", "editor"));

    let (level, inherited) = cache.get_grant(S1, "folder-1", "user-42").unwrap();
    assert_eq!(level, "editor");
    assert!(!inherited);

    assert!(cache.get_grant(S1, "folder-1", "user-99").is_none());
}

#[test]
fn remove_edge() {
    let mut cache = PermissionCache::new();
    cache.put_edge(S1, "doc-1", "folder-1");
    assert_eq!(cache.get_parent(S1, "doc-1"), Some("folder-1"));

    cache.remove_edge(S1, "doc-1");
    assert_eq!(cache.get_parent(S1, "doc-1"), None);
    assert!(cache.get_children(S1, "folder-1").is_empty());
}

#[test]
fn remove_grant() {
    let mut cache = PermissionCache::new();
    cache.put_grant(S1, &grant("doc-1", "user-1", "viewer"));
    assert!(cache.get_grant(S1, "doc-1", "user-1").is_some());
    cache.remove_grant(S1, "doc-1", "user-1");
    assert!(cache.get_grant(S1, "doc-1", "user-1").is_none());
}

#[test]
fn tenant_isolation() {
    let mut cache = PermissionCache::new();
    cache.put_edge(S1, "doc-1", "folder-1");
    cache.put_edge(S2, "doc-1", "folder-2");

    assert_eq!(cache.get_parent(S1, "doc-1"), Some("folder-1"));
    assert_eq!(cache.get_parent(S2, "doc-1"), Some("folder-2"));
}

/// One tenant's hierarchy, grants, and trees in one database are
/// invisible from another database.
#[test]
fn database_isolation() {
    let db1 = TreeScope::new(DatabaseId::new(7), 1);
    let db2 = TreeScope::new(DatabaseId::new(8), 1);
    let mut cache = PermissionCache::new();
    cache.register_tree_def(db1.collection("docs"), def());
    cache.put_edge(db1, "doc-1", "folder-1");
    cache.put_grant(db1, &grant("folder-1", "user-1", "viewer"));

    assert!(cache.get_tree_def(&db1.collection("docs")).is_some());
    assert!(cache.get_tree_def(&db2.collection("docs")).is_none());
    assert!(cache.tree_defs_using_graph(&db1.collection("docs")));
    assert!(!cache.tree_defs_using_graph(&db2.collection("docs")));
    assert!(cache.tree_defs_using_permission_table(&db1.collection("grants")));
    assert!(!cache.tree_defs_using_permission_table(&db2.collection("grants")));
    assert_eq!(cache.get_parent(db2, "doc-1"), None);
    assert!(cache.get_grant(db2, "folder-1", "user-1").is_none());
    assert!(cache.all_resource_ids(db2).is_empty());
}

#[test]
fn tenant_version_bumps_and_is_isolated_per_tenant() {
    let mut cache = PermissionCache::new();
    assert_eq!(cache.tenant_version(1), 0);
    assert_eq!(cache.bump_tenant_version(1), 1);
    assert_eq!(cache.bump_tenant_version(1), 2);
    assert_eq!(cache.tenant_version(1), 2);
    // A different tenant's bumps do not affect this one's version.
    assert_eq!(cache.bump_tenant_version(2), 1);
    assert_eq!(cache.tenant_version(1), 2);
}

#[test]
fn tree_def_registration() {
    let mut cache = PermissionCache::new();
    let def = PermissionTreeDef {
        resource_column: "id".into(),
        graph_index: "tree".into(),
        permission_table: "perms".into(),
        levels: vec!["none".into(), "viewer".into(), "editor".into()],
        read_level: "viewer".into(),
        write_level: "editor".into(),
        delete_level: "editor".into(),
    };
    cache.register_tree_def(S1.collection("documents"), def.clone());
    assert!(cache.get_tree_def(&S1.collection("documents")).is_some());
    assert!(cache.get_tree_def(&S1.collection("other")).is_none());
    assert!(cache.get_tree_def(&S2.collection("documents")).is_none());

    // The DDL node and the metadata applier both apply one change.
    let version = cache.tenant_version(1);
    cache.register_tree_def(S1.collection("documents"), def);
    assert_eq!(cache.tenant_version(1), version);

    cache.unregister_tree_def(&S1.collection("documents"));
    assert!(cache.get_tree_def(&S1.collection("documents")).is_none());
    let version = cache.tenant_version(1);
    cache.unregister_tree_def(&S1.collection("documents"));
    assert_eq!(cache.tenant_version(1), version);
}

#[test]
fn a_reload_replaces_the_scope_state_and_bumps_its_version() {
    let mut cache = PermissionCache::new();
    cache.put_edge(S1, "doc-1", "folder-1");
    cache.put_grant(S1, &grant("doc-1", "user-1", "viewer"));
    let before = cache.bump_tenant_version(1);

    cache.replace_scope_state(S1, &[("doc-2".into(), "folder-2".into())], &[]);

    assert_eq!(cache.get_parent(S1, "doc-1"), None);
    assert_eq!(cache.get_parent(S1, "doc-2"), Some("folder-2"));
    assert!(cache.get_grant(S1, "doc-1", "user-1").is_none());
    assert!(cache.tenant_version(1) > before);
}

#[test]
fn retaining_scopes_drops_the_rest_and_bumps_their_tenant() {
    let mut cache = PermissionCache::new();
    cache.put_grant(S1, &grant("doc-1", "user-1", "viewer"));
    cache.put_grant(S2, &grant("doc-1", "user-1", "viewer"));
    let before = cache.tenant_version(2);

    cache.retain_scopes(&HashSet::from([S1]));

    assert!(cache.get_grant(S1, "doc-1", "user-1").is_some());
    assert!(cache.get_grant(S2, "doc-1", "user-1").is_none());
    assert!(cache.tenant_version(2) > before);
}

#[test]
fn tree_sources_name_the_governed_collection_and_the_permission_table() {
    let scope = TreeScope::new(DatabaseId::new(7), 1);
    let mut cache = PermissionCache::new();
    cache.register_tree_def(scope.collection("docs"), def());
    let mut sources = cache.tree_sources();
    sources.sort_by(|a, b| a.key.collection.cmp(&b.key.collection));
    assert_eq!(
        sources,
        vec![
            TreeSource {
                key: scope.collection("docs"),
                kind: TreeSourceKind::Hierarchy,
            },
            TreeSource {
                key: scope.collection("grants"),
                kind: TreeSourceKind::Grants,
            },
        ]
    );
    assert!(cache.progress().needs_reload_for(&[]));
}
