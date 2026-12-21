use super::*;
use crate::control::security::permission_tree::types::PermissionGrant;
use crate::types::DatabaseId;

const S1: TreeScope = TreeScope {
    database_id: DatabaseId::DEFAULT,
    tenant_id: 1,
};

fn setup() -> (PermissionCache, PermissionTreeDef) {
    let mut cache = PermissionCache::new();
    let def = PermissionTreeDef {
        resource_column: "id".into(),
        graph_index: "resource_tree".into(),
        permission_table: "permissions".into(),
        levels: vec![
            "none".into(),
            "viewer".into(),
            "commenter".into(),
            "editor".into(),
            "owner".into(),
        ],
        read_level: "viewer".into(),
        write_level: "editor".into(),
        delete_level: "owner".into(),
    };

    // Hierarchy: workspace → folder-design → doc-mockup
    cache.put_edge(S1, "folder-design", "workspace-acme");
    cache.put_edge(S1, "doc-mockup", "folder-design");

    // Grant: user-42 is editor on folder-design.
    cache.put_grant(
        S1,
        &PermissionGrant {
            resource_id: "folder-design".into(),
            grantee: "user-42".into(),
            level: "editor".into(),
            inherited: false,
        },
    );

    // Grant: user-99 is viewer on workspace-acme.
    cache.put_grant(
        S1,
        &PermissionGrant {
            resource_id: "workspace-acme".into(),
            grantee: "user-99".into(),
            level: "viewer".into(),
            inherited: false,
        },
    );

    (cache, def)
}

#[test]
fn resolve_inherits_from_parent() {
    let (cache, def) = setup();

    // user-42 has editor on folder-design → doc-mockup inherits editor.
    let level = resolve_permission(&cache, &def, S1, "user-42", &[], "doc-mockup");
    assert_eq!(level, "editor");
}

#[test]
fn resolve_direct_grant() {
    let (cache, def) = setup();

    // user-42 has direct editor on folder-design.
    let level = resolve_permission(&cache, &def, S1, "user-42", &[], "folder-design");
    assert_eq!(level, "editor");
}

#[test]
fn resolve_no_access() {
    let (cache, def) = setup();

    // user-unknown has no grants anywhere.
    let level = resolve_permission(&cache, &def, S1, "user-unknown", &[], "doc-mockup");
    assert_eq!(level, "none");
}

#[test]
fn resolve_via_role() {
    let (mut cache, def) = setup();

    // Grant role "design-team" editor on folder-design.
    cache.put_grant(
        S1,
        &PermissionGrant {
            resource_id: "folder-design".into(),
            grantee: "design-team".into(),
            level: "editor".into(),
            inherited: false,
        },
    );

    // user-77 is in role "design-team".
    let level = resolve_permission(
        &cache,
        &def,
        S1,
        "user-77",
        &["design-team".into()],
        "doc-mockup",
    );
    assert_eq!(level, "editor");
}

#[test]
fn resolve_workspace_level_grant() {
    let (cache, def) = setup();

    // user-99 has viewer on workspace → inherits to folder and doc.
    let level = resolve_permission(&cache, &def, S1, "user-99", &[], "doc-mockup");
    assert_eq!(level, "viewer");
}

#[test]
fn accessible_resources_filters_correctly() {
    let (cache, def) = setup();

    // user-42 can access folder-design (editor) and doc-mockup (inherited editor).
    // user-42 cannot access workspace-acme (no grant).
    let accessible = accessible_resources(&cache, &def, S1, "user-42", &[], "viewer");
    assert!(accessible.contains(&"folder-design".to_owned()));
    assert!(accessible.contains(&"doc-mockup".to_owned()));
    assert!(!accessible.contains(&"workspace-acme".to_owned()));
}

#[test]
fn check_permission_threshold() {
    let (cache, def) = setup();

    // user-42 is editor on doc-mockup (inherited).
    assert!(check_permission(
        &cache,
        &def,
        S1,
        "user-42",
        &[],
        "doc-mockup",
        "viewer"
    ));
    assert!(check_permission(
        &cache,
        &def,
        S1,
        "user-42",
        &[],
        "doc-mockup",
        "editor"
    ));
    assert!(!check_permission(
        &cache,
        &def,
        S1,
        "user-42",
        &[],
        "doc-mockup",
        "owner"
    ));
}

#[test]
fn override_at_lower_level() {
    let (mut cache, def) = setup();

    // Override: user-99 is viewer at workspace, but editor at doc-mockup.
    cache.put_grant(
        S1,
        &PermissionGrant {
            resource_id: "doc-mockup".into(),
            grantee: "user-99".into(),
            level: "editor".into(),
            inherited: false,
        },
    );

    // Direct grant at doc-mockup takes precedence (short-circuits before walking up).
    let level = resolve_permission(&cache, &def, S1, "user-99", &[], "doc-mockup");
    assert_eq!(level, "editor");
}

/// A tree and its grants in one database resolve nothing in another
/// database of the same tenant.
#[test]
fn grants_in_one_database_do_not_resolve_in_another() {
    let (cache, def) = setup();
    let other = TreeScope::new(DatabaseId::new(9), 1);

    let level = resolve_permission(&cache, &def, other, "user-42", &[], "doc-mockup");
    assert_eq!(level, "none");
    assert!(accessible_resources(&cache, &def, other, "user-42", &[], "viewer").is_empty());
    assert_eq!(
        resolve_permission(&cache, &def, S1, "user-42", &[], "doc-mockup"),
        "editor"
    );
}
