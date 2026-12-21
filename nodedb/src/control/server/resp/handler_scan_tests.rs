use super::*;

#[test]
fn damaged_cursor_is_refused() {
    assert!(decode_cursor("not base64 !").is_err());
    assert_eq!(decode_cursor("0").ok(), Some(Vec::new()));
    assert_eq!(decode_cursor("a2V5").ok(), Some(b"key".to_vec()));
}
