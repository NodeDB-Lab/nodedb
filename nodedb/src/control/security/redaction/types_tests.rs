use nodedb_types::Value;

use super::super::apply::redacted_typed_value;
use super::*;

#[test]
fn a_hash_is_fixed_length_text() {
    for current in [
        None,
        Some(Value::Null),
        Some(Value::String("s".repeat(10_000))),
        Some(Value::Integer(-1)),
    ] {
        let Value::String(text) = redacted_typed_value(&RedactionMode::Hash, current.as_ref())
        else {
            panic!("a hash is text");
        };
        assert_eq!(text.len(), HASH_REDACTION_TEXT_BYTES);
    }
}
