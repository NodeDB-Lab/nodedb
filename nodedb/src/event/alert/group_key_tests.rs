use super::*;

fn cell(value: rmpv::Value) -> AlertGroupCell {
    AlertGroupCell::from_rmpv("g", &value).expect("group cell")
}

#[test]
fn integer_text_and_null_are_three_groups() {
    let int = cell(rmpv::Value::Integer(1.into()));
    let text = cell(rmpv::Value::String("1".into()));
    let null = cell(rmpv::Value::Nil);
    assert_ne!(int, text);
    assert_ne!(int, null);
    assert_ne!(text, null);
    assert_eq!(int.to_string(), "1");
    assert_eq!(text.to_string(), "'1'");
    assert_eq!(null.to_string(), "NULL");
}

#[test]
fn text_null_is_not_sql_null() {
    let text = cell(rmpv::Value::String("NULL".into()));
    assert_ne!(text, AlertGroupCell::Null);
    assert_ne!(text.to_string(), AlertGroupCell::Null.to_string());
}

#[test]
fn a_container_cell_is_refused_by_column() {
    match AlertGroupCell::from_rmpv("zone", &rmpv::Value::Array(Vec::new())) {
        Err(crate::Error::Internal { detail }) => {
            assert!(detail.contains("'zone'"), "{detail}")
        }
        other => panic!("expected an error, got {other:?}"),
    }
}

#[test]
fn keys_render_in_column_order() {
    let key = AlertGroupKey::from_cells(vec![
        cell(rmpv::Value::String("pump-1".into())),
        cell(rmpv::Value::Integer(7.into())),
    ]);
    assert_eq!(key.to_string(), "'pump-1', 7");
    assert_eq!(AlertGroupKey::whole_window().to_string(), "__all__");
}
