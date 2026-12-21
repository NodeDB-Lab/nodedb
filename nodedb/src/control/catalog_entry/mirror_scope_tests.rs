use super::*;

#[test]
fn a_qualified_name_carries_its_database() {
    assert_eq!(
        qualified_database("1024/users"),
        Some(DatabaseId::new(1024))
    );
}

#[test]
fn a_bare_name_names_no_mirror() {
    assert_eq!(qualified_database("users"), None);
}

#[test]
fn a_collection_drop_is_scoped_to_its_database() {
    let entry = CatalogEntry::DeactivateCollection {
        database_id: 7,
        tenant_id: 1,
        name: "c".into(),
        descriptor_version: 0,
        modification_hlc: nodedb_types::Hlc::ZERO,
    };
    assert_eq!(entry.mirror_scope(), [Some(DatabaseId::new(7)), None]);
}

#[test]
fn a_policy_drop_is_scoped_by_its_qualified_collection() {
    let entry = CatalogEntry::DeleteRlsPolicy {
        tenant_id: 1,
        collection: "7/users".into(),
        name: "p".into(),
    };
    assert_eq!(entry.mirror_scope(), [Some(DatabaseId::new(7)), None]);
}

#[test]
fn a_tenant_move_names_both_databases() {
    let entry = CatalogEntry::MoveTenantCutover {
        tenant_id: 1,
        source_db_id: 7,
        target_db_id: 8,
        collections: Vec::new(),
    };
    assert_eq!(
        entry.mirror_scope(),
        [Some(DatabaseId::new(7)), Some(DatabaseId::new(8))]
    );
}

#[test]
fn the_database_lifecycle_is_unscoped() {
    assert_eq!(
        CatalogEntry::DeleteDatabase { db_id: 7 }.mirror_scope(),
        UNSCOPED
    );
    assert_eq!(
        CatalogEntry::PutDatabaseGrant {
            db_id: 7,
            user_id: 1,
            privilege: "read".into(),
        }
        .mirror_scope(),
        UNSCOPED
    );
}

#[test]
fn a_permission_grant_is_unscoped() {
    let entry = CatalogEntry::DeletePermission {
        target: "collection:1:users".into(),
        grantee: "alice".into(),
        permission: "read".into(),
    };
    assert_eq!(entry.mirror_scope(), UNSCOPED);
}
