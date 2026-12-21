use std::collections::HashMap;

use super::*;

fn object(fields: &[(&str, Value)]) -> Value {
    Value::Object(
        fields
            .iter()
            .map(|(k, v)| ((*k).to_string(), v.clone()))
            .collect::<HashMap<_, _>>(),
    )
}

fn hash(value: &Value) -> [u8; 32] {
    let mut hasher = RowHasher::new(VerifiedPart::Documents, &[b"k1"]);
    hasher.value(value).expect("hash");
    hasher.finish()
}

#[test]
fn field_order_does_not_reach_the_hash() {
    let a = object(&[("x", Value::Integer(1)), ("y", Value::String("s".into()))]);
    let b = object(&[("y", Value::String("s".into())), ("x", Value::Integer(1))]);
    assert_eq!(hash(&a), hash(&b));
    let c = object(&[("x", Value::Integer(2)), ("y", Value::String("s".into()))]);
    assert_ne!(hash(&a), hash(&c));
}

#[test]
fn the_key_and_the_part_reach_the_hash() {
    let value = Value::Integer(1);
    let mut other_key = RowHasher::new(VerifiedPart::Documents, &[b"k2"]);
    other_key.value(&value).expect("hash");
    assert_ne!(hash(&value), other_key.finish());
    let mut other_part = RowHasher::new(VerifiedPart::KeyValue, &[b"k1"]);
    other_part.value(&value).expect("hash");
    assert_ne!(hash(&value), other_part.finish());
    assert_ne!(
        key_hash(VerifiedPart::Documents, &[b"ab", b"c"]),
        key_hash(VerifiedPart::Documents, &[b"a", b"bc"])
    );
}
