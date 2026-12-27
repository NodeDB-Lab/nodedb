use super::*;
use crate::control::planner::wasm::wit::AGGREGATE_BODY;
use crate::control::security::catalog::dependencies::Dependency;

fn stored(kind: FunctionKind) -> StoredFunction {
    let mut function = StoredFunction::wasm_for_test("f", Some("hash".into()), None);
    match kind {
        FunctionKind::Sql => {
            function.language = FunctionLanguage::Sql;
            function.wasm_hash = None;
            function.body_sql = "x + 1".into();
        }
        FunctionKind::WasmScalar => {}
        FunctionKind::WasmAggregate => function.body_sql = AGGREGATE_BODY.into(),
    }
    function
}

const TARGET: FunctionName<'static> = FunctionName {
    database_id: DatabaseId::DEFAULT,
    tenant_id: 1,
    name: "f",
};

/// The SQLSTATE of creating a `new` function `f`, or `None` when it goes ahead.
fn refusal(catalog: &SystemCatalog, new: FunctionKind, or_replace: bool) -> Option<String> {
    check_create(catalog, TARGET, new, or_replace)
        .err()
        .map(|error| error.sqlstate)
}

fn catalog_holding(kind: FunctionKind) -> SystemCatalog {
    let catalog = SystemCatalog::open_in_memory().expect("catalog");
    catalog.put_function(&stored(kind)).expect("put");
    catalog
}

#[test]
fn a_free_name_is_free_for_every_kind() {
    let catalog = SystemCatalog::open_in_memory().expect("catalog");
    assert_eq!(refusal(&catalog, FunctionKind::WasmAggregate, false), None);
}

#[test]
fn a_taken_name_needs_or_replace() {
    let catalog = catalog_holding(FunctionKind::WasmScalar);
    let state = refusal(&catalog, FunctionKind::WasmScalar, false);
    assert_eq!(state.as_deref(), Some("42723"));
    assert_eq!(refusal(&catalog, FunctionKind::WasmScalar, true), None);
}

#[test]
fn a_scalar_and_an_aggregate_do_not_replace_each_other() {
    use FunctionKind::{Sql, WasmAggregate, WasmScalar};
    for (held, new) in [
        (WasmScalar, WasmAggregate),
        (Sql, WasmAggregate),
        (WasmAggregate, WasmScalar),
        (WasmAggregate, Sql),
    ] {
        let state = refusal(&catalog_holding(held), new, true);
        assert_eq!(state.as_deref(), Some("42809"), "{held:?} to {new:?}");
    }
}

#[test]
fn a_called_sql_function_stays_sql() {
    let catalog = catalog_holding(FunctionKind::Sql);
    assert_eq!(refusal(&catalog, FunctionKind::WasmScalar, true), None);

    let calls_f = Dependency {
        target_type: "function".into(),
        target_name: "f".into(),
    };
    catalog
        .put_dependencies(DatabaseId::DEFAULT, "function", 1, "caller", &[calls_f])
        .expect("dependency");
    let state = refusal(&catalog, FunctionKind::WasmScalar, true);
    assert_eq!(state.as_deref(), Some("2BP01"));
    assert_eq!(refusal(&catalog, FunctionKind::Sql, true), None);

    let error = dependents_refusal(&catalog, TARGET, "drop")
        .expect("read")
        .expect("called");
    assert_eq!(error.sqlstate, "2BP01");
    assert!(error.message.contains("function 'caller'"));
}
