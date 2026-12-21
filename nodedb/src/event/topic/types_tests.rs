use super::{MAX_TOPIC_NAME_BYTES, validate_topic_name};

#[test]
fn topic_names_follow_identifier_rules_and_byte_limit() {
    assert!(validate_topic_name("orders_2025").is_ok());
    assert!(validate_topic_name("1orders").is_err());
    assert!(validate_topic_name("orders-topic").is_err());
    assert!(validate_topic_name("é").is_err());
    assert!(validate_topic_name(&"a".repeat(MAX_TOPIC_NAME_BYTES)).is_ok());
    assert!(validate_topic_name(&"a".repeat(MAX_TOPIC_NAME_BYTES + 1)).is_err());
}
