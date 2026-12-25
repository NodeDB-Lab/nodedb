use super::*;
use crate::control::planner::wasm::store::store_wasm_binary;
use crate::control::security::catalog::StoredFunction;

#[test]
fn a_reowned_wasm_function_carries_its_module() {
    let catalog = SystemCatalog::open_in_memory().expect("catalog");
    let hash = store_wasm_binary(&catalog, b"\0asmowned", 1024).expect("store");
    catalog
        .put_function(&StoredFunction::wasm_for_test("f", Some(hash), None))
        .expect("put");

    let database = nodedb_types::DatabaseId::DEFAULT;
    let entry = reowned_function(&catalog, database, 1, "f", "new_owner").expect("entry");
    let CatalogEntry::PutFunction(function) = entry else {
        panic!("a function entry");
    };
    assert_eq!(function.owner, "new_owner");
    assert_eq!(function.wasm_module.as_deref(), Some(&b"\0asmowned"[..]));
}
