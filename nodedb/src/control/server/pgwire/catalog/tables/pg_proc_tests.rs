use super::*;
use crate::control::planner::wasm::wit::AGGREGATE_BODY;

#[test]
fn a_wasm_function_is_not_reported_as_sql() {
    let row = ProcRow::of_function(StoredFunction::wasm_for_test(
        "f",
        Some("hash".into()),
        None,
    ));
    assert_eq!((row.kind, row.language), ("f", WASM_LANG_OID));
    assert_eq!(row.source, "hash");
    assert_eq!(row.arguments.len(), 1);
}

#[test]
fn a_wasm_aggregate_has_the_aggregate_kind() {
    let mut aggregate = StoredFunction::wasm_for_test("total", Some("hash".into()), None);
    aggregate.body_sql = AGGREGATE_BODY.into();
    let row = ProcRow::of_function(aggregate);
    assert_eq!((row.kind, row.source.as_str()), ("a", "hash"));
}

#[test]
fn a_sql_function_keeps_its_language_and_body() {
    let mut function = StoredFunction::wasm_for_test("f", None, None);
    function.language = FunctionLanguage::Sql;
    function.body_sql = "x + 1".into();
    let row = ProcRow::of_function(function);
    assert_eq!((row.kind, row.language), ("f", PG_LANG_SQL_OID));
    assert_eq!(row.source, "x + 1");
}
