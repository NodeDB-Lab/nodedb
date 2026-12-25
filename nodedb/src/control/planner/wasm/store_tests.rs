use super::*;

const MODULE: &[u8] = b"\0asmattach";

fn catalog_with_module() -> (SystemCatalog, StoredFunction) {
    let catalog = SystemCatalog::open_in_memory().expect("catalog");
    let hash = store_wasm_binary(&catalog, MODULE, 1024).expect("store");
    (
        catalog,
        StoredFunction::wasm_for_test("f", Some(hash), None),
    )
}

#[test]
fn attach_loads_the_module_of_a_row() {
    let (catalog, mut function) = catalog_with_module();
    attach_module(&mut function, &catalog).expect("attach");
    assert_eq!(function.wasm_module.as_deref(), Some(MODULE));
}

/// A function created in an open transaction has its module only in its entry.
#[test]
fn attach_keeps_a_module_the_catalog_does_not_hold() {
    let catalog = SystemCatalog::open_in_memory().expect("catalog");
    let mut function =
        StoredFunction::wasm_for_test("f", Some("pending".into()), Some(MODULE.to_vec()));
    attach_module(&mut function, &catalog).expect("attach");
    assert_eq!(function.wasm_module.as_deref(), Some(MODULE));
}

#[test]
fn attach_refuses_a_row_with_no_module() {
    let catalog = SystemCatalog::open_in_memory().expect("catalog");
    for hash in [None, Some("absent".to_string())] {
        let mut function = StoredFunction::wasm_for_test("f", hash, None);
        assert!(attach_module(&mut function, &catalog).is_err());
    }
}
