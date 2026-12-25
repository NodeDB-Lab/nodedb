// SPDX-License-Identifier: BUSL-1.1

use super::{committed_before_image, reverse_create};
use crate::control::catalog_entry::{self, CatalogEntry};
use crate::control::security::catalog::{
    IndexKind, IndexRecordState, StoredCollection, StoredFunction, StoredIndexRecord, StoredOwner,
    SystemCatalog,
};
use crate::engine::timeseries::retention_policy::RetentionPolicyDef;
use crate::types::DatabaseId;

fn test_catalog() -> (SystemCatalog, tempfile::TempDir) {
    let dir = tempfile::tempdir().expect("create test dir");
    let cat = SystemCatalog::open(&dir.path().join("system.redb")).expect("open catalog");
    (cat, dir)
}

#[test]
fn committed_before_image_captures_prior_for_deactivate_and_deletes() {
    let (catalog, _dir) = test_catalog();
    let coll = StoredCollection::stamped_for_test(7, "orders", "alice");
    catalog
        .put_collection(DatabaseId::DEFAULT, &coll)
        .expect("put collection");

    let rec = StoredIndexRecord {
        database_id: 0,
        tenant_id: 7,
        name: "idx_loc".into(),
        kind: IndexKind::Spatial,
        collection: "orders".into(),
        fields: vec!["loc".into()],
        is_active: true,
        state: IndexRecordState::Ready,
        analyzer: None,
        fuzzy_default: None,
    };
    catalog.put_index_record(&rec).expect("put index record");

    let owner = StoredOwner {
        object_type: "spatial_index".into(),
        database_id: 0,
        tenant_id: 7,
        object_name: "idx_loc".into(),
        owner_username: "alice".into(),
    };
    catalog.put_owner(&owner).expect("put owner");

    let before_coll = committed_before_image(
        &CatalogEntry::DeactivateCollection {
            database_id: 0,
            tenant_id: 7,
            name: "orders".into(),
            descriptor_version: 0,
            modification_hlc: nodedb_types::Hlc::ZERO,
        },
        &catalog,
    )
    .expect("capture deactivate before-image")
    .expect("committed collection prior must exist");
    assert!(matches!(
        catalog_entry::decode(&before_coll).expect("decode"),
        CatalogEntry::PutCollection(c) if c.is_active && c.name == "orders"
    ));

    let before_idx = committed_before_image(
        &CatalogEntry::DeleteIndexRecord {
            database_id: 0,
            tenant_id: 7,
            name: "idx_loc".into(),
            collection: "orders".into(),
            kind: IndexKind::Spatial,
        },
        &catalog,
    )
    .expect("capture delete index before-image")
    .expect("committed index prior must exist");
    assert!(matches!(
        catalog_entry::decode(&before_idx).expect("decode"),
        CatalogEntry::PutIndexRecord(r) if r.name == "idx_loc"
    ));

    let before_owner = committed_before_image(
        &CatalogEntry::DeleteOwner {
            object_type: "spatial_index".into(),
            database_id: 0,
            tenant_id: 7,
            object_name: "idx_loc".into(),
        },
        &catalog,
    )
    .expect("capture delete owner before-image")
    .expect("committed owner prior must exist");
    assert!(matches!(
        catalog_entry::decode(&before_owner).expect("decode"),
        CatalogEntry::PutOwner(o) if o.object_name == "idx_loc" && o.owner_username == "alice"
    ));
}

#[test]
fn reverse_create_handles_owner_and_retention_policy() {
    let owner = StoredOwner {
        object_type: "spatial_index".into(),
        database_id: 0,
        tenant_id: 7,
        object_name: "idx_loc".into(),
        owner_username: "alice".into(),
    };
    assert!(matches!(
        reverse_create(&CatalogEntry::PutOwner(Box::new(owner))).expect("reverse PutOwner"),
        CatalogEntry::DeleteOwner { object_name, .. } if object_name == "idx_loc"
    ));

    let policy = RetentionPolicyDef {
        database_id: 0,
        tenant_id: 7,
        name: "rp_orders".into(),
        collection: "orders".into(),
        tiers: vec![],
        auto_tier: false,
        enabled: true,
        eval_interval_ms: RetentionPolicyDef::DEFAULT_EVAL_INTERVAL_MS,
        owner: "alice".into(),
        created_at: 1,
    };
    assert!(matches!(
        reverse_create(&CatalogEntry::PutRetentionPolicy(Box::new(policy)))
            .expect("reverse PutRetentionPolicy"),
        CatalogEntry::DeleteRetentionPolicy { name, collection, .. }
            if name == "rp_orders" && collection == "orders"
    ));
}

/// A dropped function's module leaves with its last reference, so the image
/// restores both.
#[test]
fn a_dropped_wasm_function_comes_back_with_its_module() {
    use crate::control::catalog_entry::apply::function;
    use crate::control::planner::wasm::store::{load_wasm_binary, validate_wasm_binary};

    let (catalog, _dir) = test_catalog();
    let module = b"\0asmreversal".to_vec();
    let hash = validate_wasm_binary(&module, 1024).expect("hash");
    let stored = StoredFunction::wasm_for_test("f", Some(hash.clone()), Some(module.clone()));
    function::put(&stored, &catalog).expect("create");

    let drop = CatalogEntry::DeleteFunction {
        database_id: DatabaseId::DEFAULT,
        tenant_id: 1,
        name: "f".into(),
        target_descriptor_version: 0,
        target_hlc: nodedb_types::Hlc::ZERO,
    };
    let image = committed_before_image(&drop, &catalog)
        .expect("capture")
        .expect("a committed row");
    function::delete(DatabaseId::DEFAULT, 1, "f", &catalog).expect("drop");
    assert!(load_wasm_binary(&catalog, &hash).is_err());

    let CatalogEntry::PutFunction(prior) = catalog_entry::decode(&image).expect("decode") else {
        panic!("the image of a function is a function");
    };
    function::put(&prior, &catalog).expect("restore");
    assert_eq!(load_wasm_binary(&catalog, &hash).expect("module"), module);
}
