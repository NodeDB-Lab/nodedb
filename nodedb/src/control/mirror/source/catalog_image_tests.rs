use super::*;
use crate::control::security::catalog::StoredOwner;

const DB: u64 = 1700;

fn owner(database_id: u64, name: &str) -> StoredOwner {
    StoredOwner {
        database_id,
        object_type: "collection".to_string(),
        object_name: name.to_string(),
        tenant_id: 1,
        owner_username: "admin".to_string(),
    }
}

/// Another database's objects never leave.
#[test]
fn the_image_holds_only_its_database() {
    let dir = tempfile::tempdir().expect("tempdir");
    let catalog = SystemCatalog::open(&dir.path().join("system.redb")).expect("catalog");
    catalog.put_owner(&owner(DB, "ours")).expect("put");
    catalog.put_owner(&owner(DB + 1, "theirs")).expect("put");

    let payloads = catalog_image(&catalog, DatabaseId::new(DB)).expect("image");
    let names: Vec<String> = payloads
        .iter()
        .map(
            |payload| match catalog_entry::decode(payload).expect("decode") {
                CatalogEntry::PutOwner(owner) => owner.object_name,
                other => panic!("an unexpected entry left: {other:?}"),
            },
        )
        .collect();
    assert_eq!(names, vec!["ours".to_string()]);
}

/// A cluster object is out of scope, so a push drops it.
#[test]
fn a_cluster_object_stays_out() {
    let mut image = Image {
        database: DatabaseId::new(DB),
        entries: Vec::new(),
    };
    image.push(CatalogEntry::DeleteRole {
        name: "reader".to_string(),
    });
    assert!(image.entries.is_empty());
}
