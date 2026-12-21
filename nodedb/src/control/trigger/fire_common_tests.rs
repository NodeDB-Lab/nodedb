use super::*;

#[test]
fn simple_condition_true() {
    assert!(evaluate_simple_condition("TRUE"));
    assert!(evaluate_simple_condition("1"));
}

#[test]
fn simple_condition_false() {
    assert!(!evaluate_simple_condition("FALSE"));
    assert!(!evaluate_simple_condition("0"));
    assert!(!evaluate_simple_condition("NULL"));
}

#[test]
fn expr_and_unbound_when_follow_3vl() {
    assert!(evaluate_simple_condition("'ord-1' IS NOT NULL"));
    assert!(!evaluate_simple_condition("NEW.total > 100"));
    let row = HashMap::from([("total".into(), nodedb_types::Value::Integer(150))]);
    let bindings = RowBindings::after_insert("orders", row);
    assert!(
        super::super::evaluate_when_condition(
            "NEW.total > 100",
            &bindings,
            &nodedb_crs::CrsContext::builtin_only()
        )
        .unwrap()
    );
}
