use super::*;

#[test]
fn value_text_renders_integers_and_booleans_like_pk_identity() {
    assert_eq!(value_text(&Value::Integer(42)).as_deref(), Some("42"));
    assert_eq!(value_text(&Value::Integer(-9)).as_deref(), Some("-9"));
    assert_eq!(value_text(&Value::Bool(true)).as_deref(), Some("true"));
    assert_eq!(value_text(&Value::Bool(false)).as_deref(), Some("false"));
    assert_eq!(value_text(&Value::Null), None);
}
