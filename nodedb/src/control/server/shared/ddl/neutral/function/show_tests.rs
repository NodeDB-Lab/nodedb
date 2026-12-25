use super::*;
use crate::control::planner::wasm::wit::AGGREGATE_BODY;

#[test]
fn the_type_names_the_language_and_the_kind() {
    let mut function = StoredFunction::wasm_for_test("f", None, None);
    assert_eq!(function_type(&function), "wasm");
    function.body_sql = AGGREGATE_BODY.into();
    assert_eq!(function_type(&function), "wasm aggregate");
    function.language = FunctionLanguage::Sql;
    assert_eq!(function_type(&function), "expression");
}
