use super::*;
use crate::control::planner::wasm::store::{store_wasm_binary, validate_wasm_binary};
use crate::control::security::catalog::{
    FunctionLanguage, FunctionParam, FunctionSecurity, FunctionVolatility, StoredFunction,
    SystemCatalog,
};

fn wasm_function(hash: String) -> StoredFunction {
    StoredFunction {
        tenant_id: 1,
        database_id: nodedb_types::DatabaseId::DEFAULT,
        name: "f".into(),
        parameters: vec![FunctionParam {
            name: "x".into(),
            data_type: "INT".into(),
        }],
        return_type: "INT".into(),
        body_sql: String::new(),
        compiled_body_sql: None,
        volatility: FunctionVolatility::Volatile,
        security: FunctionSecurity::Invoker,
        language: FunctionLanguage::Wasm,
        wasm_hash: Some(hash),
        wasm_module: None,
        dependencies: vec![],
        wasm_fuel: 1,
        wasm_memory: 1,
        owner: "admin".into(),
        created_at: 0,
        descriptor_version: 0,
        modification_hlc: nodedb_types::Hlc::ZERO,
    }
}

#[test]
fn alter_reproposal_recovers_verified_wasm_payload() {
    let catalog = SystemCatalog::open_in_memory().unwrap();
    let bytes = b"\0asmreproposal";
    let hash = store_wasm_binary(
        &catalog,
        bytes,
        crate::control::planner::wasm::WasmConfig::default().max_binary_size,
    )
    .unwrap();
    let mut function = wasm_function(hash);

    attach_wasm_payload_for_reproposal(&mut function, &catalog).unwrap();
    assert_eq!(function.wasm_module.as_deref(), Some(&bytes[..]));
}

#[test]
fn alter_reproposal_rejects_missing_wasm_payload_before_proposal() {
    let hash = validate_wasm_binary(
        b"\0asmmissing",
        crate::control::planner::wasm::WasmConfig::default().max_binary_size,
    )
    .unwrap();
    let catalog = SystemCatalog::open_in_memory().unwrap();
    let mut function = wasm_function(hash);

    let error = attach_wasm_payload_for_reproposal(&mut function, &catalog).unwrap_err();
    assert_eq!(error.sqlstate, "55000");
    assert!(function.wasm_module.is_none());
}

#[test]
fn set_list_reads_the_limit_before_a_semicolon() {
    let limits = parse_set_list("(FUEL = 500, MEMORY = 65536);").expect("valid list");
    assert_eq!(limits.memory, Some(65_536));
}

#[test]
fn set_list_refuses_what_it_does_not_understand() {
    for list in ["FUEL = 1", "(FUEL = x)", "(SPEED = 1)", "()"] {
        assert!(parse_set_list(list).is_err(), "'{list}' must be refused");
    }
}
