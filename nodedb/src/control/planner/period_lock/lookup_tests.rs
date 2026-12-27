// SPDX-License-Identifier: BUSL-1.1

use super::period_key_text;

/// An integer key reads as the decimal text its reference row is bound
/// under. A value the lock holds no key in names no period.
#[test]
fn a_text_and_an_integer_hold_a_period_key() {
    let row = serde_json::json!({
        "text": "2026-01",
        "int": 202601,
        "negative": -7,
        "large": u64::MAX,
        "float": 1.5,
        "null": null,
        "flag": true,
    });
    let key = |column: &str| period_key_text(&row, column);
    assert_eq!(key("text").as_deref(), Some("2026-01"));
    assert_eq!(key("int").as_deref(), Some("202601"));
    assert_eq!(key("negative").as_deref(), Some("-7"));
    assert_eq!(key("large"), Some(u64::MAX.to_string()));
    for column in ["float", "null", "flag", "absent"] {
        assert_eq!(key(column), None, "{column}");
    }
}
