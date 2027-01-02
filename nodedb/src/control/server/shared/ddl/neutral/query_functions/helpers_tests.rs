use super::*;

#[test]
fn value_text_renders_integers_and_booleans_like_pk_identity() {
    assert_eq!(value_text(&Value::Integer(42)).as_deref(), Some("42"));
    assert_eq!(value_text(&Value::Integer(-9)).as_deref(), Some("-9"));
    assert_eq!(value_text(&Value::Bool(true)).as_deref(), Some("true"));
    assert_eq!(value_text(&Value::Bool(false)).as_deref(), Some("false"));
    assert_eq!(value_text(&Value::Null), None);
}

/// The answer of a Data Plane read that returned no payload.
fn empty_answer(code: Option<crate::bridge::envelope::ErrorCode>) -> Response {
    use crate::bridge::envelope::{Payload, Status};
    Response {
        request_id: crate::types::RequestId::new(1),
        status: if code.is_some() {
            Status::Error
        } else {
            Status::Ok
        },
        attempt: 1,
        partial: false,
        payload: Payload::from_vec(Vec::new()),
        watermark_lsn: crate::types::Lsn::ZERO,
        error_code: code.map(Box::new),
        stage_vote: None,
        read_vshards: crate::types::ReadShards::new(),
        write_set: Vec::new(),
        read_surrogates: None,
    }
}

/// A failed read is an error. An absent row is an empty answer.
#[test]
fn an_error_status_is_not_an_empty_answer() {
    use crate::bridge::envelope::ErrorCode;
    assert!(refuse_error_status(empty_answer(Some(ErrorCode::DeadlineExceeded))).is_err());
    assert!(refuse_error_status(empty_answer(Some(ErrorCode::NotFound))).is_ok());
    assert!(refuse_error_status(empty_answer(None)).is_ok());
}

#[test]
fn value_text_and_key_canonicalization_agree_across_typed_spellings() {
    use nodedb_sql::types::SqlDataType;

    let dec = |s: &str| Value::Decimal(s.parse().expect("decimal"));
    for v in [
        Value::Integer(1),
        Value::Float(1.0),
        dec("1"),
        dec("1.0"),
        dec("1.00"),
    ] {
        assert_eq!(value_text(&v).as_deref(), Some("1"), "{v:?}");
    }
    for v in [
        Value::Integer(0),
        Value::Float(0.0),
        Value::Float(-0.0),
        dec("0.00"),
        dec("-0.00"),
    ] {
        assert_eq!(value_text(&v).as_deref(), Some("0"), "{v:?}");
    }
    assert_eq!(
        value_text(&Value::Uuid("550E8400-E29B-41D4-A716-446655440000".into())).as_deref(),
        Some("550e8400-e29b-41d4-a716-446655440000")
    );
    assert_eq!(
        value_text(&Value::Bytes(vec![0x0a, 0x0b])).as_deref(),
        Some("\\x0a0b")
    );

    assert_eq!(
        canonicalize_key_for_type(&SqlDataType::Decimal(None), "1.00"),
        "1"
    );
    assert_eq!(
        canonicalize_key_for_type(&SqlDataType::Decimal(None), "-0.00"),
        "0"
    );
    assert_eq!(canonicalize_key_for_type(&SqlDataType::Int64, "1e2"), "100");
    assert_eq!(
        canonicalize_key_for_type(&SqlDataType::Uuid, "550E8400-E29B-41D4-A716-446655440000"),
        "550e8400-e29b-41d4-a716-446655440000"
    );
    assert_eq!(
        canonicalize_key_for_type(&SqlDataType::Bytes, "\\x0A0B"),
        "\\x0a0b"
    );
    assert_eq!(
        canonicalize_key_for_type(&SqlDataType::Duration, "60 minutes"),
        "01:00:00"
    );
    assert_eq!(
        canonicalize_key_for_type(&SqlDataType::String, "1.00"),
        "1.00"
    );
}
