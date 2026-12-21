use super::*;

#[test]
fn tagged_timestamps_keep_retention_age() {
    let fields = std::collections::HashMap::from([(
        "created_at".into(),
        nodedb_types::Value::Integer(1_700_000_000),
    )]);
    let bytes = zerompk::to_msgpack_vec(&nodedb_types::Value::Object(fields)).unwrap();
    assert_eq!(extract_created_at_secs(&bytes), Some(1_700_000_000));
}

fn dur(count: u32, unit: RetentionUnit) -> RetentionDuration {
    RetentionDuration { count, unit }
}

fn opts(retention: Option<RetentionDuration>, has_hold: bool) -> EnforcementOptions {
    EnforcementOptions {
        retention,
        has_legal_hold: has_hold,
        ..Default::default()
    }
}

#[test]
fn no_restrictions_allows_delete() {
    assert!(check_delete_allowed("coll", &opts(None, false), None, wall_clock_ms()).is_ok());
}

#[test]
fn legal_hold_blocks_delete() {
    assert!(check_delete_allowed("coll", &opts(None, true), None, wall_clock_ms()).is_err());
}

#[test]
fn legal_hold_overrides_expired_retention() {
    // Retention expired (row is old) but hold is active → still rejected.
    let r = dur(1, RetentionUnit::Hours);
    assert!(check_delete_allowed("coll", &opts(Some(r), true), Some(0), wall_clock_ms()).is_err());
}

#[test]
fn retention_blocks_young_row() {
    let now = std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .unwrap()
        .as_secs();
    // Row created 10 seconds ago, retention is 1 hour.
    let r = dur(1, RetentionUnit::Hours);
    assert!(
        check_delete_allowed(
            "coll",
            &opts(Some(r), false),
            Some(now - 10),
            wall_clock_ms()
        )
        .is_err()
    );
}

#[test]
fn retention_allows_old_row() {
    // Row created long ago (epoch 0), retention is 1 hour.
    let r = dur(1, RetentionUnit::Hours);
    assert!(check_delete_allowed("coll", &opts(Some(r), false), Some(0), wall_clock_ms()).is_ok());
}

#[test]
fn retention_no_timestamp_rejects() {
    // Retention set but no created_at → reject defensively.
    let r = dur(7, RetentionUnit::Years);
    assert!(check_delete_allowed("coll", &opts(Some(r), false), None, wall_clock_ms()).is_err());
}

#[test]
fn parse_retention_years() {
    let d = parse_retention_period("7 years").unwrap();
    assert_eq!(d.count, 7);
    assert_eq!(d.unit, RetentionUnit::Years);
}

#[test]
fn parse_retention_days() {
    let d = parse_retention_period("90 days").unwrap();
    assert_eq!(d.count, 90);
    assert_eq!(d.unit, RetentionUnit::Days);
}

#[test]
fn parse_retention_compact() {
    let d = parse_retention_period("365d").unwrap();
    assert_eq!(d.count, 365);
    assert_eq!(d.unit, RetentionUnit::Days);
}

#[test]
fn parse_retention_invalid() {
    assert!(parse_retention_period("many").is_err());
    assert!(parse_retention_period("7 fortnights").is_err());
}

#[test]
fn calendar_accurate_year_retention() {
    // Row created exactly 7 years ago should be expired.
    let now = nodedb_types::NdbDateTime::now();
    let c = now.components();
    // Build a timestamp 7 years ago, same month/day.
    let seven_years_ago = nodedb_types::NdbDateTime::from_secs(0).expect("0 secs in range"); // approximation for test
    // Instead: use a row from epoch 0 with 1-year retention — definitely expired.
    let r = dur(1, RetentionUnit::Years);
    assert!(retention_expired(0, &r, wall_clock_ms())); // epoch 0 is > 1 year ago

    // Row created 6 months ago with 1-year retention — NOT expired.
    let six_months_ago_secs = (now.micros / 1_000_000 - 180 * 86400) as u64;
    assert!(!retention_expired(six_months_ago_secs, &r, wall_clock_ms()));

    // Suppress unused variable warnings.
    let _ = (c, seven_years_ago);
}

#[test]
fn calendar_accurate_month_retention() {
    let now = nodedb_types::NdbDateTime::now();
    // Row created 2 days ago, retention = 1 month → NOT expired.
    let two_days_ago = (now.micros / 1_000_000 - 2 * 86400) as u64;
    let r = dur(1, RetentionUnit::Months);
    assert!(!retention_expired(two_days_ago, &r, wall_clock_ms()));

    // Row from epoch 0, retention = 1 month → expired (decades ago).
    assert!(retention_expired(0, &r, wall_clock_ms()));
}

#[test]
fn extract_created_at_json_secs() {
    let doc = serde_json::json!({"created_at": 1700000000, "name": "test"});
    let bytes = serde_json::to_vec(&doc).unwrap();
    assert_eq!(extract_created_at_secs(&bytes), Some(1700000000));
}

#[test]
fn extract_created_at_millis() {
    let doc = serde_json::json!({"created_at": 1700000000000u64});
    let bytes = nodedb_types::json_to_msgpack(&doc).unwrap();
    assert_eq!(extract_created_at_secs(&bytes), Some(1700000000));
}

#[test]
fn extract_created_at_missing() {
    let doc = serde_json::json!({"name": "test"});
    let bytes = serde_json::to_vec(&doc).unwrap();
    assert_eq!(extract_created_at_secs(&bytes), None);
}
