use super::*;

#[test]
fn empty_payload_yields_no_rows() {
    assert!(explode_row_array(&[]).expect("empty ok").is_empty());
}

#[test]
fn explodes_each_array_element() {
    // [0x93] = fixarray(3) of three positive fixints.
    let bytes = vec![0x93, 0x01, 0x02, 0x03];
    let rows = explode_row_array(&bytes).expect("explode");
    assert_eq!(rows, vec![&[0x01u8][..], &[0x02u8][..], &[0x03u8][..]]);
}

#[test]
fn truncated_array_is_hard_error() {
    // fixarray(1) header but no body element.
    let res = explode_row_array(&[0x91]);
    assert!(
        matches!(res, Err(crate::Error::Storage { .. })),
        "a malformed chunk must surface a Storage error, never a silent drop"
    );
}

#[test]
fn non_array_header_is_hard_error() {
    // 0xc0 = msgpack NIL, not an array header.
    let res = explode_row_array(&[0xc0]);
    assert!(matches!(res, Err(crate::Error::Storage { .. })));
}
