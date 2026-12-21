use super::*;

#[test]
fn extracts_both_stamps_from_msgpack() {
    let json = serde_json::json!({
        "name": "alice",
        "_ts_system": 1_700_000_000_000_i64,
        "_ts_valid_from": 1_500_000_000_000_i64,
    });
    let bytes = nodedb_types::json_to_msgpack(&json).unwrap();
    let (sys, valid) = extract_stamps(Some(&bytes));
    assert_eq!(sys, Some(1_700_000_000_000));
    assert_eq!(valid, Some(1_500_000_000_000));
}

#[test]
fn missing_fields_return_none() {
    let json = serde_json::json!({"name": "alice"});
    let bytes = nodedb_types::json_to_msgpack(&json).unwrap();
    let (sys, valid) = extract_stamps(Some(&bytes));
    assert_eq!(sys, None);
    assert_eq!(valid, None);
}

#[test]
fn absent_payload_returns_none_pair() {
    let (sys, valid) = extract_stamps(None);
    assert_eq!(sys, None);
    assert_eq!(valid, None);
}

#[test]
fn undecodable_payload_returns_none_pair() {
    let bytes = [0xff, 0xff, 0xff, 0x00, 0x01];
    let (sys, valid) = extract_stamps(Some(&bytes));
    assert_eq!(sys, None);
    assert_eq!(valid, None);
}

#[test]
fn extracts_from_json_payload() {
    let bytes = serde_json::to_vec(&serde_json::json!({
        "_ts_system": 42_i64,
        "_ts_valid_from": 7_i64,
    }))
    .unwrap();
    let (sys, valid) = extract_stamps(Some(&bytes));
    assert_eq!(sys, Some(42));
    assert_eq!(valid, Some(7));
}
