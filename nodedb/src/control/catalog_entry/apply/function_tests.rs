use super::*;
use crate::control::planner::wasm::store::{load_wasm_binary, validate_wasm_binary};

fn catalog() -> SystemCatalog {
    let dir = tempfile::tempdir().unwrap();
    SystemCatalog::open(&dir.path().join("system.redb")).unwrap()
}

fn wasm_function(name: &str, bytes: Option<Vec<u8>>) -> StoredFunction {
    let hash = bytes
        .as_deref()
        .map(|module| validate_wasm_binary(module, WasmConfig::default().max_binary_size).unwrap());
    StoredFunction::wasm_for_test(name, hash, bytes)
}

#[test]
fn follower_apply_installs_module_but_not_metadata_payload() {
    let catalog = catalog();
    let bytes = b"\0asmfollower".to_vec();
    let stored = wasm_function("f", Some(bytes.clone()));
    let hash = stored.wasm_hash.clone().unwrap();

    put(&stored, &catalog).expect("apply put");

    assert_eq!(load_wasm_binary(&catalog, &hash).unwrap(), bytes);
    assert!(
        catalog
            .get_function(1, "f")
            .unwrap()
            .unwrap()
            .wasm_module
            .is_none()
    );
}

#[test]
fn missing_or_mismatched_module_never_installs_metadata() {
    let catalog = catalog();
    let mut missing = wasm_function("missing", None);
    missing.wasm_hash =
        Some(validate_wasm_binary(b"\0asmmissing", WasmConfig::default().max_binary_size).unwrap());
    assert!(put(&missing, &catalog).is_err());
    assert!(catalog.get_function(1, "missing").unwrap().is_none());

    let mut mismatched = wasm_function("mismatched", Some(b"\0asmone".to_vec()));
    mismatched.wasm_hash = Some("not-the-module-hash".into());
    assert!(put(&mismatched, &catalog).is_err());
    assert!(catalog.get_function(1, "mismatched").unwrap().is_none());
}

#[test]
fn deleting_one_shared_hash_keeps_the_blob() {
    let catalog = catalog();
    let bytes = b"\0asmshared".to_vec();
    let first = wasm_function("first", Some(bytes.clone()));
    let hash = first.wasm_hash.clone().unwrap();
    put(&first, &catalog).expect("apply put");
    let mut second = wasm_function("second", None);
    second.wasm_hash = Some(hash.clone());
    put(&second, &catalog).expect("apply put");

    delete(nodedb_types::DatabaseId::DEFAULT, 1, "first", &catalog).expect("apply delete");
    assert_eq!(load_wasm_binary(&catalog, &hash).unwrap(), bytes);

    delete(nodedb_types::DatabaseId::DEFAULT, 1, "second", &catalog).expect("apply delete");
    assert!(load_wasm_binary(&catalog, &hash).is_err());
}

#[test]
fn failed_atomic_replacement_rolls_back_metadata_and_blobs() {
    let catalog = catalog();
    let first = wasm_function("replace", Some(b"\0asmold".to_vec()));
    let old_hash = first.wasm_hash.clone().unwrap();
    put(&first, &catalog).expect("apply put");

    let replacement = wasm_function("replace", Some(b"\0asmnew".to_vec()));
    let new_hash = replacement.wasm_hash.clone().unwrap();
    catalog.fail_next_function_wasm_write_for_test();
    let result = put(&replacement, &catalog);

    assert!(result.is_err());
    assert_eq!(
        catalog
            .get_function(1, "replace")
            .unwrap()
            .unwrap()
            .wasm_hash,
        Some(old_hash.clone())
    );
    assert_eq!(load_wasm_binary(&catalog, &old_hash).unwrap(), b"\0asmold");
    assert!(load_wasm_binary(&catalog, &new_hash).is_err());
}

#[test]
fn replacement_removes_old_unreferenced_blob() {
    let catalog = catalog();
    let first = wasm_function("replace", Some(b"\0asmold".to_vec()));
    let old_hash = first.wasm_hash.clone().unwrap();
    put(&first, &catalog).expect("apply put");
    let replacement = wasm_function("replace", Some(b"\0asmnew".to_vec()));
    let new_hash = replacement.wasm_hash.clone().unwrap();
    put(&replacement, &catalog).expect("apply put");

    assert!(load_wasm_binary(&catalog, &old_hash).is_err());
    assert_eq!(
        load_wasm_binary(&catalog, &new_hash).unwrap(),
        b"\0asmnew".to_vec()
    );
}
