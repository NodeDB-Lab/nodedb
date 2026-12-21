use super::*;
use crate::control::security::catalog::dependencies::Dependency;
use crate::control::security::catalog::function_types::{
    FunctionLanguage, FunctionParam, FunctionSecurity, FunctionVolatility,
};

fn catalog() -> SystemCatalog {
    let dir = tempfile::tempdir().unwrap();
    SystemCatalog::open(&dir.path().join("system.redb")).unwrap()
}

fn function(database_id: DatabaseId, body_sql: &str) -> StoredFunction {
    StoredFunction {
        tenant_id: 1,
        database_id,
        name: "same_name".into(),
        parameters: vec![FunctionParam {
            name: "x".into(),
            data_type: "INT".into(),
        }],
        return_type: "INT".into(),
        body_sql: body_sql.into(),
        compiled_body_sql: None,
        volatility: FunctionVolatility::Immutable,
        security: FunctionSecurity::Invoker,
        language: FunctionLanguage::Sql,
        wasm_hash: None,
        wasm_module: None,
        dependencies: vec![],
        wasm_fuel: 1_000_000,
        wasm_memory: 16 * 1024 * 1024,
        owner: "admin".into(),
        created_at: 0,
        descriptor_version: 0,
        modification_hlc: Default::default(),
    }
}

#[test]
fn functions_are_isolated_by_database() {
    let catalog = catalog();
    let db1 = DatabaseId::new(1);
    let db2 = DatabaseId::new(2);
    catalog.put_function(&function(db1, "SELECT 1")).unwrap();
    catalog.put_function(&function(db2, "SELECT 2")).unwrap();

    assert_eq!(
        catalog
            .get_function_in_database(db1, 1, "same_name")
            .unwrap()
            .unwrap()
            .body_sql,
        "SELECT 1"
    );
    assert_eq!(
        catalog
            .get_function_in_database(db2, 1, "same_name")
            .unwrap()
            .unwrap()
            .body_sql,
        "SELECT 2"
    );
    assert_eq!(catalog.load_functions_in_database(db1, 1).unwrap().len(), 1);
    assert_eq!(catalog.load_functions_in_database(db2, 1).unwrap().len(), 1);
    assert!(
        catalog
            .delete_function_in_database(db1, 1, "same_name")
            .unwrap()
    );
    assert!(
        catalog
            .get_function_in_database(db1, 1, "same_name")
            .unwrap()
            .is_none()
    );
    assert!(
        catalog
            .get_function_in_database(db2, 1, "same_name")
            .unwrap()
            .is_some()
    );
}

#[test]
fn function_dependencies_are_replaced_and_deleted_atomically_with_metadata() {
    let catalog = catalog();
    let mut stored = function(DatabaseId::DEFAULT, "SELECT 1");
    stored.dependencies = vec![Dependency {
        target_type: "function".into(),
        target_name: "first_target".into(),
    }];
    catalog.put_function(&stored).unwrap();
    assert_eq!(
        catalog
            .find_dependents(DatabaseId::DEFAULT, 1, "function", "first_target")
            .unwrap(),
        vec![("function".into(), "same_name".into())]
    );

    stored.dependencies = vec![];
    catalog.put_function(&stored).unwrap();
    assert!(
        catalog
            .find_dependents(DatabaseId::DEFAULT, 1, "function", "first_target")
            .unwrap()
            .is_empty()
    );

    stored.dependencies = vec![Dependency {
        target_type: "function".into(),
        target_name: "second_target".into(),
    }];
    catalog.put_function(&stored).unwrap();
    catalog
        .delete_function_with_unreferenced_wasm(DatabaseId::DEFAULT, 1, "same_name")
        .unwrap();
    assert!(
        catalog
            .find_dependents(DatabaseId::DEFAULT, 1, "function", "second_target")
            .unwrap()
            .is_empty()
    );
}

#[test]
fn delete_removes_the_unreferenced_wasm_module() {
    use crate::control::planner::wasm::store::{load_wasm_binary, store_wasm_binary};

    let catalog = catalog();
    let hash = store_wasm_binary(
        &catalog,
        b"\0asmv2",
        crate::control::planner::wasm::WasmConfig::default().max_binary_size,
    )
    .unwrap();
    let mut stored = function(DatabaseId::DEFAULT, "");
    stored.language = FunctionLanguage::Wasm;
    stored.wasm_hash = Some(hash.clone());
    catalog.put_function(&stored).unwrap();

    catalog
        .delete_function_with_unreferenced_wasm(DatabaseId::DEFAULT, 1, "same_name")
        .unwrap();
    assert!(load_wasm_binary(&catalog, &hash).is_err());
}
