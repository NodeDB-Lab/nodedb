use super::*;

#[test]
fn non_utf8_field_name_is_refused() {
    assert!(utf8_field(&[0xff, 0xfe], "hset").is_err());
    assert_eq!(utf8_field(b"name", "hset").ok().as_deref(), Some("name"));
}

#[test]
fn non_utf8_value_is_refused() {
    assert!(utf8_value(&[0xff, 0xfe], "hset").is_err());
    assert_eq!(utf8_value(b"v", "hset").ok().as_deref(), Some("v"));
}
