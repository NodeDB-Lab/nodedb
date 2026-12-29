use super::*;
use nodedb_types::NdbDateTime;

/// A byte cell renders as the same unpadded base64 the msgpack → JSON
/// transcoder emits for a `bin`, nested or not.
#[test]
fn bytes_render_as_unpadded_base64_like_the_transcoder() {
    let bytes = vec![0u8, 255, 7, 1];
    let transcoded = nodedb_types::msgpack_to_json_string(
        &nodedb_types::value_to_msgpack(&Value::Bytes(bytes.clone())).expect("encode"),
    )
    .expect("transcode");
    let expected: serde_json::Value = serde_json::from_str(&transcoded).expect("json");

    assert_eq!(value_to_wire_json(&Value::Bytes(bytes.clone())), expected);
    assert_eq!(
        value_to_wire_json(&Value::Array(vec![Value::Bytes(bytes)])),
        serde_json::Value::Array(vec![expected])
    );
}

/// An instant renders as ISO-8601 text, a number as itself, NULL as null.
#[test]
fn scalars_render_through_the_shared_from() {
    let at = NdbDateTime::from_micros(1_583_402_400_000_000);
    assert_eq!(
        value_to_wire_json(&Value::NaiveDateTime(at)),
        serde_json::Value::String("2020-03-05T10:00:00.000000Z".into())
    );
    assert_eq!(
        value_to_wire_json(&Value::Integer(7)),
        serde_json::Value::from(7i64)
    );
    assert_eq!(value_to_wire_json(&Value::Null), serde_json::Value::Null);
    assert_eq!(
        value_to_wire_json(&Value::Duration(
            nodedb_types::NdbDuration::from_days(9).expect("9 days")
        )),
        serde_json::Value::String("9 days".into())
    );
}
