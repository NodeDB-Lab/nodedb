use super::*;

fn text(s: &str) -> Value {
    Value::String(s.into())
}

/// Equal bytes share a key, distinct from text and from other bytes.
#[test]
fn equal_bytes_share_a_key() {
    let key = kv_index_key(&Value::Bytes(vec![1, 2]));
    assert_eq!(kv_probe_key(&Value::Bytes(vec![1, 2])), Some(key.clone()));
    assert_ne!(kv_index_key(&Value::Bytes(vec![1, 3])), key);
    assert_ne!(kv_index_key(&text("\u{1}\u{2}")), key);
}

/// An integer and the equal float share a key; numeric text is distinct.
#[test]
fn equal_numbers_share_a_key() {
    let key = kv_index_key(&Value::Integer(5));
    assert_ne!(kv_index_key(&text("5")), key);
    assert_eq!(kv_index_key(&Value::Float(5.0)), key);
    assert_eq!(kv_probe_key(&Value::Integer(5)), Some(key));
    assert_ne!(
        kv_index_key(&Value::Integer(6)),
        kv_index_key(&Value::Integer(5))
    );
}

/// A datetime and the string naming the same instant share a key.
#[test]
fn a_datetime_and_its_text_share_a_key() {
    let dt = nodedb_types::NdbDateTime::parse("2024-01-02T03:04:05").expect("instant");
    assert_eq!(
        kv_index_key(&Value::DateTime(dt)),
        kv_index_key(&text("2024-01-02T03:04:05"))
    );
    assert_eq!(
        kv_index_key(&Value::NaiveDateTime(dt)),
        kv_index_key(&text("2024-01-02 03:04:05"))
    );
}

/// Plain text keys by its bytes, apart from every other type.
#[test]
fn text_keys_apart_from_numbers_and_bools() {
    assert_ne!(kv_index_key(&text("abc")), kv_index_key(&text("abd")));
    assert_ne!(
        kv_index_key(&text("true")),
        kv_index_key(&Value::Bool(true))
    );
    assert_ne!(
        kv_index_key(&Value::Bool(false)),
        kv_index_key(&Value::Integer(0))
    );
}

/// NULL is filed but never probed.
#[test]
fn null_is_filed_but_never_probed() {
    assert_eq!(kv_index_key(&Value::Null), NULL_KEY.to_vec());
    assert_eq!(kv_probe_key(&Value::Null), None);
}

/// Number and instant keys order by value.
#[test]
fn number_and_instant_keys_order_by_value() {
    assert!(kv_index_key(&Value::Integer(-3)) < kv_index_key(&Value::Float(-2.5)));
    assert!(kv_index_key(&Value::Float(-2.5)) < kv_index_key(&Value::Integer(10)));
    assert!(kv_index_key(&text("1999-12-31")) < kv_index_key(&text("2000-01-01")));
}
