use super::*;

#[test]
fn keys_round_trip_names_containing_delimiters() {
    let key = offset_key(DatabaseId::new(3), 9, "a:b", "g:1", 42);
    assert_eq!(
        parse_offset_key(&key),
        Some((
            DatabaseId::new(3),
            9,
            "a:b".to_string(),
            "g:1".to_string(),
            42
        ))
    );
}

#[test]
fn values_round_trip_and_reject_other_lengths() {
    let offset = CdcOffset::at(2, 77, 6);
    assert_eq!(decode_offset(&encode_offset(offset)), Some(offset));
    assert_eq!(decode_offset(&[0u8; 16]), None);
}
