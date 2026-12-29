use super::*;

fn column(declared: &str) -> DeclaredColumn {
    DeclaredColumn::from_declared("v", declared).expect("numeric declaration")
}

fn body(value: &Value) -> Vec<u8> {
    let mut map = HashMap::new();
    map.insert("id".to_string(), Value::String("a".into()));
    map.insert("v".to_string(), value.clone());
    nodedb_types::value_to_msgpack(&Value::Object(map)).expect("encode body")
}

fn field_v(body: &[u8]) -> Value {
    let row = nodedb_types::value_from_msgpack(body).expect("decode body");
    row.get("v").cloned().expect("field v")
}

#[test]
fn decimal_rounds_to_scale_and_is_stored_typed() {
    let col = column("DECIMAL(5,2)");
    for (input, expected) in [
        (Value::String("1.005".into()), "1.01"),
        (Value::Float(2.5), "2.50"),
        (Value::Integer(7), "7.00"),
    ] {
        assert_eq!(
            coerce_declared(&input, &col).expect("fits"),
            Value::Decimal(expected.parse().expect("decimal")),
            "{input:?}"
        );
    }
}

#[test]
fn decimal_past_precision_is_numeric_out_of_range() {
    let err = coerce_declared(&Value::Float(1500.0), &column("DECIMAL(5,2)"))
        .expect_err("1500 has four integer digits");
    assert!(
        matches!(err, crate::Error::NumericValueOutOfRange { .. }),
        "{err:?}"
    );
}

#[test]
fn integer_width_refuses_a_value_past_smallint() {
    let col = column("SMALLINT");
    assert_eq!(
        coerce_declared(&Value::Integer(32767), &col).expect("fits"),
        Value::Integer(32767)
    );
    let err = coerce_declared(&Value::Integer(40000), &col).expect_err("past smallint");
    assert!(
        matches!(err, crate::Error::NumericValueOutOfRange { .. }),
        "{err:?}"
    );
    let err = coerce_declared(&Value::Float(40000.0), &col).expect_err("whole float");
    assert!(
        matches!(err, crate::Error::NumericValueOutOfRange { .. }),
        "{err:?}"
    );
}

#[test]
fn real_refuses_only_an_overflow() {
    let col = column("REAL");
    assert_eq!(
        coerce_declared(&Value::Float(1.1), &col).expect("rounds"),
        Value::Float(1.1)
    );
    let err = coerce_declared(&Value::Float(1e300), &col).expect_err("overflows f32");
    assert!(
        matches!(err, crate::Error::NumericValueOutOfRange { .. }),
        "{err:?}"
    );
}

#[test]
fn null_passes_through() {
    assert_eq!(
        coerce_declared(&Value::Null, &column("SMALLINT")).expect("null"),
        Value::Null
    );
}

#[test]
fn body_rewrites_only_declared_fields() {
    let declared = [column("DECIMAL(5,2)")];
    let rewritten =
        coerce_declared_body(body(&Value::String("1.005".into())), &declared).expect("fits");
    assert_eq!(
        field_v(&rewritten),
        Value::Decimal("1.01".parse().expect("decimal"))
    );

    let rescaled = coerce_declared_body(
        body(&Value::Decimal("1.5".parse().expect("decimal"))),
        &declared,
    )
    .expect("fits");
    assert!(
        matches!(field_v(&rescaled), Value::Decimal(d) if d.to_string() == "1.50"),
        "{rescaled:?}"
    );

    let unchanged = body(&Value::Decimal("1.50".parse().expect("decimal")));
    assert_eq!(
        coerce_declared_body(unchanged.clone(), &declared).expect("fits"),
        unchanged
    );

    let err =
        coerce_declared_body(body(&Value::Integer(123456)), &declared).expect_err("past precision");
    assert!(
        matches!(err, crate::Error::NumericValueOutOfRange { .. }),
        "{err:?}"
    );
}

#[test]
fn body_without_declared_columns_is_untouched() {
    let raw = b"not a map".to_vec();
    assert_eq!(coerce_declared_body(raw.clone(), &[]).expect("noop"), raw);
    assert_eq!(
        coerce_declared_body(raw.clone(), &[column("SMALLINT")]).expect("not a map"),
        raw
    );
}

#[test]
fn row_rewrites_declared_fields_in_place() {
    let mut row = HashMap::from([
        ("id".to_string(), Value::String("a".into())),
        ("v".to_string(), Value::String("1.005".into())),
        ("other".to_string(), Value::Float(9.999)),
    ]);
    coerce_declared_row(&mut row, &[column("DECIMAL(5,2)")]).expect("fits");
    assert_eq!(
        row.get("v"),
        Some(&Value::Decimal("1.01".parse().expect("decimal")))
    );
    assert_eq!(row.get("other"), Some(&Value::Float(9.999)));

    let mut row = HashMap::from([
        ("id".to_string(), Value::String("a".into())),
        ("v".to_string(), Value::Float(1500.0)),
    ]);
    let err = coerce_declared_row(&mut row, &[column("DECIMAL(5,2)")]).expect_err("past precision");
    assert!(
        matches!(err, crate::Error::NumericValueOutOfRange { .. }),
        "{err:?}"
    );
}

#[test]
fn declared_vector_coerces_text_and_array_to_float_array() {
    let col = column("VECTOR(2)");
    assert_eq!(
        coerce_declared(&Value::String("[1.0, 2.0]".into()), &col).expect("vector text"),
        Value::Array(vec![Value::Float(1.0), Value::Float(2.0)])
    );
    assert_eq!(
        coerce_declared(
            &Value::Array(vec![Value::Integer(1), Value::Float(2.5)]),
            &col
        )
        .expect("vector array"),
        Value::Array(vec![Value::Float(1.0), Value::Float(2.5)])
    );
    assert!(coerce_declared(&Value::String("[1.0, 2.0, 3.0]".into()), &col).is_err());
}

#[test]
fn body_upgrades_plain_msgpack_to_native_for_duration_and_uuid() {
    let dur_col = DeclaredColumn::from_column_def(&nodedb_types::columnar::ColumnDef::nullable(
        "v",
        ColumnType::Duration,
    ))
    .expect("duration declared column");
    let rewritten =
        coerce_declared_body(body(&Value::String("00:45:00".into())), &[dur_col]).expect("fits");
    let decoded = crate::data::executor::doc_format::decode_document_value(&rewritten)
        .expect("decode native");
    assert_eq!(
        decoded.get("v"),
        Some(&Value::Duration(nodedb_types::NdbDuration::from_micros(
            45 * 60 * 1_000_000
        )))
    );
}
