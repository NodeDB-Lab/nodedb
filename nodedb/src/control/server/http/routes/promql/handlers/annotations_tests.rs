use super::*;

#[test]
fn range_bounds_accept_millis_and_rfc3339() {
    let body = serde_json::json!({
        "range": { "from": "1000", "to": "1970-01-01T00:00:02Z" }
    });
    assert_eq!(range_bound(&body, "/range/from", 0).unwrap(), 1000);
    assert_eq!(range_bound(&body, "/range/to", 0).unwrap(), 2000);
    assert_eq!(range_bound(&body, "/range/missing", 7).unwrap(), 7);
    let bad = serde_json::json!({ "range": { "from": "yesterday" } });
    assert!(range_bound(&bad, "/range/from", 0).is_err());
}

#[test]
fn annotation_range_rejects_reversed_bounds_and_excess_steps() {
    let reversed = serde_json::json!({
        "range": { "from": "5000", "to": "1000" }
    });
    assert!(matches!(
        parse_annotation_range(&reversed, 10_000),
        Err(PromqlError::BadParameter { .. })
    ));

    let ordered = serde_json::json!({
        "range": { "from": "0", "to": "180000" }
    });
    let (from_ms, to_ms) = parse_annotation_range(&ordered, 0).unwrap();
    assert_eq!(validate_annotation_steps(from_ms, to_ms, 4).unwrap(), 4);
    assert!(matches!(
        validate_annotation_steps(from_ms, to_ms, 3),
        Err(PromqlError::TooManyPoints { limit: 3 })
    ));
    assert!(matches!(
        validate_annotation_steps(i64::MIN, i64::MAX, 100),
        Err(PromqlError::TooManyPoints { limit: 100 })
    ));
}
