use super::*;

#[test]
fn date_only_is_midnight_utc() {
    // 2026-12-31 = 20818 days after the 1970-01-01 epoch.
    assert_eq!(parse_iso8601_to_unix("2026-12-31").unwrap(), 20818 * 86400);
}

#[test]
fn time_of_day_is_preserved() {
    let base = parse_iso8601_to_unix("2026-12-31").unwrap();
    let dt = parse_iso8601_to_unix("2026-12-31T12:30:45Z").unwrap();
    assert_eq!(dt, base + 12 * 3600 + 30 * 60 + 45);
}

#[test]
fn no_zone_is_treated_as_utc() {
    assert_eq!(
        parse_iso8601_to_unix("2026-12-31T12:30:45").unwrap(),
        parse_iso8601_to_unix("2026-12-31T12:30:45Z").unwrap(),
    );
}

#[test]
fn positive_offset_converts_to_utc() {
    // 12:30 at +05:30 is 07:00 UTC.
    let utc = parse_iso8601_to_unix("2026-12-31T12:30:00Z").unwrap();
    let off = parse_iso8601_to_unix("2026-12-31T12:30:00+05:30").unwrap();
    assert_eq!(off, utc - (5 * 3600 + 30 * 60));
}

#[test]
fn negative_offset_converts_to_utc() {
    let utc = parse_iso8601_to_unix("2026-12-31T12:30:00Z").unwrap();
    let off = parse_iso8601_to_unix("2026-12-31T12:30:00-08:00").unwrap();
    assert_eq!(off, utc + 8 * 3600);
}

#[test]
fn space_separator_and_compact_offset() {
    assert_eq!(
        parse_iso8601_to_unix("2026-12-31 12:30:00+0530").unwrap(),
        parse_iso8601_to_unix("2026-12-31T12:30:00+05:30").unwrap(),
    );
}

#[test]
fn fractional_seconds_are_truncated() {
    assert_eq!(
        parse_iso8601_to_unix("2026-12-31T12:30:45.999Z").unwrap(),
        parse_iso8601_to_unix("2026-12-31T12:30:45Z").unwrap(),
    );
}

#[test]
fn hh_mm_without_seconds() {
    let base = parse_iso8601_to_unix("2026-12-31").unwrap();
    assert_eq!(
        parse_iso8601_to_unix("2026-12-31T23:59Z").unwrap(),
        base + 23 * 3600 + 59 * 60,
    );
}

#[test]
fn unicode_and_truncated_components_are_rejected_without_panicking() {
    for input in [
        "2026-12-3",
        "2026-12-31T",
        "2026-12-31T12:3",
        "2026-12-31T12:30:00+0",
        "2026-１２-31",
        "2026-12-31T12:30:00+０5:30",
    ] {
        assert!(parse_iso8601_to_unix(input).is_err(), "input={input}");
    }
}

#[test]
fn malformed_components_are_rejected() {
    assert!(parse_iso8601_to_unix("2026-12-31T99:99:99Z").is_err());
    assert!(parse_iso8601_to_unix("2026-12-31Tbad-time").is_err());
    assert!(parse_iso8601_to_unix("2026-13-01").is_err());
    assert!(parse_iso8601_to_unix("2026-02-29").is_err()); // 2026 is not a leap year
    assert!(parse_iso8601_to_unix("2026-12-31T12:30:00+99:00").is_err());
    assert!(parse_iso8601_to_unix("not-a-date").is_err());
}

#[test]
fn leap_day_accepted_in_leap_year() {
    assert!(parse_iso8601_to_unix("2024-02-29").is_ok());
}
