use super::*;
use crate::control::planner::wasm::store::store_wasm_binary;
use crate::control::security::catalog::{StoredFunction, StoredOwner};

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

/// A mirror has no copy of the module, so the entry brings it. Another
/// database's function neither leaves nor needs its module.
#[test]
fn a_wasm_function_leaves_with_its_module() {
    let catalog = SystemCatalog::open_in_memory().expect("catalog");
    let hash = store_wasm_binary(&catalog, b"\0asmimage", 1024).expect("store");
    let mut ours = StoredFunction::wasm_for_test("ours", Some(hash), None);
    ours.database_id = DatabaseId::new(DB);
    catalog.put_function(&ours).expect("put");
    let mut theirs = StoredFunction::wasm_for_test("theirs", Some("absent".into()), None);
    theirs.database_id = DatabaseId::new(DB + 1);
    catalog.put_function(&theirs).expect("put");

    let payloads = catalog_image(&catalog, DatabaseId::new(DB)).expect("image");
    let modules: Vec<Option<Vec<u8>>> = payloads
        .iter()
        .filter_map(
            |payload| match catalog_entry::decode(payload).expect("decode") {
                CatalogEntry::PutFunction(function) => {
                    Some(function.wasm_module.map(|module| module.into_vec()))
                }
                _ => None,
            },
        )
        .collect();
    assert_eq!(modules, vec![Some(b"\0asmimage".to_vec())]);
}
