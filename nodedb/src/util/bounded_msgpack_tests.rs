use super::*;

#[test]
fn valid_nested_value_roundtrips() {
    let bytes = [
        0x82, 0xa1, b'a', 0x92, 1, 2, 0xa1, b'b', 0x81, 0xa1, b'c', 0xc3,
    ];
    assert!(matches!(read_value(&bytes), Ok(rmpv::Value::Map(_))));
}

#[test]
fn maximum_nesting_is_accepted_for_nested_value_kinds() {
    for leaf in [vec![0xc0], vec![0xa1, b'x'], vec![0xd4, 1, 2]] {
        let mut bytes = vec![0x91; MAX_MSGPACK_DEPTH];
        bytes.extend_from_slice(&leaf);
        assert!(read_value(&bytes).is_ok());
    }
}

#[test]
fn nesting_above_maximum_is_rejected() {
    let mut bytes = vec![0x91; MAX_MSGPACK_DEPTH + 1];
    bytes.push(0xc0);
    assert!(read_value(&bytes).is_err());
}

#[test]
fn declared_lengths_cannot_allocate_from_tiny_input() {
    for bytes in [
        vec![0xdc, 0xff, 0xff],
        vec![0xdd, 0xff, 0xff, 0xff, 0xff],
        vec![0xde, 0xff, 0xff],
        vec![0xdf, 0xff, 0xff, 0xff, 0xff],
        vec![0xdb, 0xff, 0xff, 0xff, 0xff],
        vec![0xc6, 0xff, 0xff, 0xff, 0xff],
        vec![0xc9, 0xff, 0xff, 0xff, 0xff],
    ] {
        assert!(read_value(&bytes).is_err());
    }
}

#[test]
fn trailing_bytes_are_rejected() {
    assert!(read_value(&[0xc0, 0xc0]).is_err());
}
