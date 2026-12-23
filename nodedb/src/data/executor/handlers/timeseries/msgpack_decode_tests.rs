use super::*;
use nodedb_types::InstantKind;

/// `2020-03-05T10:00:00Z` in epoch microseconds.
const EARLY_MICROS: i64 = 1_583_402_400_000_000;

/// A row map `{"captured_at": <instant>}` for the given kind.
fn row_with_instant(kind: InstantKind) -> Vec<u8> {
    let mut payload = vec![0x91, 0x81];
    payload.extend_from_slice(&[0xAB]);
    payload.extend_from_slice(b"captured_at");
    nodedb_types::write_instant(&mut payload, kind, EARLY_MICROS);
    payload
}

/// A `fixext8` instant of either kind decodes as the typed instant.
#[test]
fn a_fixext8_instant_decodes_as_a_typed_instant() {
    for kind in [InstantKind::Naive, InstantKind::Utc] {
        let rows = decode_msgpack_rows(&row_with_instant(kind)).expect("decode");
        assert_eq!(rows.len(), 1);
        assert_eq!(rows[0].len(), 1);
        assert_eq!(rows[0][0].0, "captured_at");
        assert!(
            matches!(
                rows[0][0].1,
                MsgpackValue::Instant(micros) if micros == EARLY_MICROS
            ),
            "instant of kind {kind:?} must decode typed"
        );
    }
}

/// A `fixext8` of a non-instant type is unsupported, like every other ext.
#[test]
fn a_fixext8_of_another_type_is_rejected() {
    let mut payload = vec![0x91, 0x81, 0xA1, b'k'];
    payload.extend_from_slice(&[0xD7, 0x09, 0, 0, 0, 0, 0, 0, 0, 1]);
    assert!(matches!(
        decode_msgpack_rows(&payload),
        Err("unsupported msgpack ext type in timeseries row")
    ));
}

/// A truncated instant is an EOF error, never a partial value.
#[test]
fn a_truncated_instant_is_rejected() {
    let mut payload = row_with_instant(InstantKind::Utc);
    payload.truncate(payload.len() - 1);
    assert!(matches!(
        decode_msgpack_rows(&payload),
        Err("unexpected EOF in fixext8")
    ));
}

#[test]
fn huge_array_count_with_tiny_payload_is_rejected_without_reservation() {
    assert!(matches!(
        decode_msgpack_rows(&[0xDD, 0xFF, 0xFF, 0xFF, 0xFF]),
        Err("unexpected EOF in map header") | Err("msgpack array length exceeds usize")
    ));
}

/// The decimal ext the planner writes for a decimal literal decodes as its
/// exact text.
#[test]
fn a_decimal_ext_decodes_as_its_exact_text() {
    let decimal = Value::Decimal("1.50".parse().expect("decimal"));
    let (ext_type, bytes) = nodedb_types::json_msgpack::scalar_ext(&decimal).expect("ext");
    let mut payload = vec![0x91, 0x81, 0xA1, b'k', 0xD8, ext_type as u8];
    payload.extend_from_slice(&bytes);
    let rows = decode_msgpack_rows(&payload).expect("decode");
    assert!(matches!(&rows[0][0].1, MsgpackValue::Str(text) if text == "1.50"));
}

/// A `fixext16` of a type that is neither a decimal nor a UUID is refused.
#[test]
fn a_fixext16_of_another_type_is_rejected() {
    let mut payload = vec![0x91, 0x81, 0xA1, b'k', 0xD8, 0x09];
    payload.extend_from_slice(&[0; 16]);
    assert!(matches!(
        decode_msgpack_rows(&payload),
        Err("unsupported msgpack ext type in timeseries row")
    ));
}
