use super::*;

#[test]
fn row_to_msgpack_produces_standard_format() {
    let row = vec![
        ("count".to_string(), SqlValue::Int(1)),
        ("label".to_string(), SqlValue::String("homepage".into())),
    ];
    let bytes = row_to_msgpack(&row).unwrap();
    assert_eq!(
        bytes[0], 0x82,
        "expected fixmap(2), got 0x{:02X}. bytes={bytes:?}",
        bytes[0]
    );
    let json = nodedb_types::json_from_msgpack(&bytes).unwrap();
    let obj = json.as_object().unwrap();
    assert_eq!(obj["count"], 1);
    assert_eq!(obj["label"], "homepage");
}

#[test]
fn write_msgpack_value_int() {
    let mut buf = Vec::new();
    write_msgpack_value(&mut buf, &SqlValue::Int(42)).unwrap();
    assert_eq!(buf, vec![42]);
}

/// A literal past `i64::MAX` that fits `u64` is a msgpack `uint64` and
/// reads back as the same exact value. Any other decimal is the decimal
/// ext and reads back as the same decimal, scale included.
#[test]
fn wide_integer_decimal_is_uint64() {
    let wide = rust_decimal::Decimal::from(u64::MAX);
    let mut buf = Vec::new();
    write_msgpack_value(&mut buf, &SqlValue::Decimal(wide)).unwrap();
    assert_eq!(buf, [0xCF, 0xFF, 0xFF, 0xFF, 0xFF, 0xFF, 0xFF, 0xFF, 0xFF]);
    assert_eq!(
        nodedb_types::value_from_msgpack(&buf).unwrap(),
        nodedb_types::Value::Decimal(wide)
    );

    let mut buf = Vec::new();
    let fractional = rust_decimal::Decimal::from_str_exact("1.50").unwrap();
    write_msgpack_value(&mut buf, &SqlValue::Decimal(fractional)).unwrap();
    assert_eq!(buf.first(), Some(&0xD8));
    assert_eq!(
        nodedb_types::value_from_msgpack(&buf).unwrap(),
        nodedb_types::Value::Decimal(fractional)
    );
}

#[test]
fn write_msgpack_value_string() {
    let mut buf = Vec::new();
    write_msgpack_value(&mut buf, &SqlValue::String("hi".into())).unwrap();
    assert_eq!(buf, vec![0xA2, b'h', b'i']);
}

/// `2020-03-05T10:00:00Z` in epoch microseconds.
const EARLY_MICROS: i64 = 1_583_402_400_000_000;

/// The default form spells an instant as ISO 8601 text.
#[test]
fn an_instant_is_iso8601_text_by_default() {
    let dt = nodedb_types::NdbDateTime::from_micros(EARLY_MICROS);
    for val in [SqlValue::Timestamp(dt), SqlValue::Timestamptz(dt)] {
        let mut buf = Vec::new();
        write_msgpack_value(&mut buf, &val).unwrap();
        let mut expected = Vec::new();
        write_msgpack_str(&mut expected, "2020-03-05T10:00:00.000000Z");
        assert_eq!(buf, expected);
    }
}

/// The ext form writes the `fixext8` instant, tagged by the SQL type.
#[test]
fn an_instant_in_ext_form_is_a_typed_fixext8() {
    let dt = nodedb_types::NdbDateTime::from_micros(EARLY_MICROS);
    let cases = [
        (SqlValue::Timestamp(dt), InstantKind::Naive),
        (SqlValue::Timestamptz(dt), InstantKind::Utc),
    ];
    for (val, kind) in cases {
        let mut buf = Vec::new();
        write_msgpack_value_with(&mut buf, &val, InstantForm::Ext).unwrap();
        assert_eq!(
            nodedb_types::read_instant(&buf, 0),
            Some((kind, EARLY_MICROS)),
            "{val:?}"
        );
    }
}

#[test]
fn duration_writes_postgres_interval_text() {
    let dur = nodedb_types::NdbDuration::from_hours(2).expect("2 hours");
    let mut buf = Vec::new();
    write_msgpack_value(&mut buf, &SqlValue::Duration(dur)).expect("encodes");
    let mut expected = Vec::new();
    write_msgpack_str(&mut expected, "02:00:00");
    assert_eq!(buf, expected);
}
