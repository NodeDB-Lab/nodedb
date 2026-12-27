use super::*;
use crate::control::planner::wasm::store::{store_wasm_binary, validate_wasm_binary};
use crate::control::security::catalog::{StoredFunction, SystemCatalog};

fn wasm_function(hash: String) -> StoredFunction {
    StoredFunction::wasm_for_test("f", Some(hash), None)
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

#[test]
fn a_memory_change_refuses_a_row_with_another_module() {
    let checked = wasm_function("checked".into());
    let mut row = checked.clone();
    row.owner = "ben".into();
    assert!(refuse_other_module(&row, &checked).is_ok());

    let uploaded = wasm_function("uploaded".into());
    let mut replaced = checked.clone();
    replaced.return_type = "TEXT".into();
    for row in [uploaded, replaced] {
        let refused = refuse_other_module(&row, &checked).expect_err("another module");
        assert_eq!(refused.sqlstate, "40001");
    }
}
