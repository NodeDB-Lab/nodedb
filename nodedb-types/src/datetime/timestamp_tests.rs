// SPDX-License-Identifier: Apache-2.0

use super::*;

#[test]
fn datetime_now_roundtrip() {
    let dt = NdbDateTime::now();
    let iso = dt.to_iso8601();
    let parsed = NdbDateTime::parse(&iso).unwrap();
    // Allow 1 microsecond rounding difference.
    assert!(
        (dt.micros - parsed.micros).abs() <= 1,
        "dt={}, parsed={}",
        dt.micros,
        parsed.micros
    );
}

#[test]
fn datetime_epoch() {
    let dt = NdbDateTime::from_micros(0);
    assert_eq!(dt.to_iso8601(), "1970-01-01T00:00:00.000000Z");
    assert_eq!(dt.to_pg_timestamp(), "1970-01-01 00:00:00");
    assert_eq!(dt.to_pg_timestamptz(), "1970-01-01 00:00:00+00");
    let frac = NdbDateTime::parse("2024-01-01T05:06:07.123000Z").unwrap();
    assert_eq!(frac.to_pg_timestamp(), "2024-01-01 05:06:07.123");
    assert_eq!(frac.to_pg_timestamptz(), "2024-01-01 05:06:07.123+00");
}

#[test]
fn datetime_known_date() {
    let dt = NdbDateTime::parse("2024-03-15T10:30:00Z").unwrap();
    let c = dt.components();
    assert_eq!(c.year, 2024);
    assert_eq!(c.month, 3);
    assert_eq!(c.day, 15);
    assert_eq!(c.hour, 10);
    assert_eq!(c.minute, 30);
    assert_eq!(c.second, 0);
}

#[test]
fn datetime_fractional_seconds() {
    let dt = NdbDateTime::parse("2024-01-01T00:00:00.123456Z").unwrap();
    let c = dt.components();
    assert_eq!(c.microsecond, 123456);
}

#[test]
fn pre_epoch_fractional_roundtrips_and_components() {
    for iso in [
        "1969-07-20T20:17:40.500000Z",
        "1969-07-20T20:17:40.250000Z",
        "1969-12-31T23:59:59.999999Z",
        "1969-07-20T20:17:40.000000Z",
        "1970-01-01T00:00:00.500000Z",
    ] {
        let dt = NdbDateTime::parse(iso).unwrap();
        assert_eq!(dt.to_iso8601(), iso);
    }

    let before_epoch = NdbDateTime::from_micros(-1);
    let c = before_epoch.components();
    assert_eq!(c.year, 1969);
    assert_eq!(c.month, 12);
    assert_eq!(c.day, 31);
    assert_eq!(c.hour, 23);
    assert_eq!(c.minute, 59);
    assert_eq!(c.second, 59);
    assert_eq!(c.microsecond, 999_999);
    assert_eq!(before_epoch.to_iso8601(), "1969-12-31T23:59:59.999999Z");

    let moon = NdbDateTime::parse("1969-07-20T20:17:40.500000Z").unwrap();
    let mc = moon.components();
    assert_eq!(mc.year, 1969);
    assert_eq!(mc.month, 7);
    assert_eq!(mc.day, 20);
    assert_eq!(mc.hour, 20);
    assert_eq!(mc.minute, 17);
    assert_eq!(mc.second, 40);
    assert_eq!(mc.microsecond, 500_000);
}

#[test]
fn unix_accessors_floor_pre_epoch_fractional_values() {
    let half_sec_before = NdbDateTime::from_micros(-500_000);
    assert_eq!(half_sec_before.unix_secs(), -1);
    assert_eq!(half_sec_before.unix_millis(), -500);

    let one_us_before = NdbDateTime::from_micros(-1);
    assert_eq!(one_us_before.unix_secs(), -1);
    assert_eq!(one_us_before.unix_millis(), -1);

    let sub_ms_after_neg_sec = NdbDateTime::from_micros(-1_000_001);
    assert_eq!(sub_ms_after_neg_sec.unix_secs(), -2);
    assert_eq!(sub_ms_after_neg_sec.unix_millis(), -1_001);
}

/// A trailing offset shifts the instant to UTC; a space separator and
/// missing seconds are accepted.
#[test]
fn datetime_parse_applies_utc_offset() {
    let utc = NdbDateTime::parse("2024-06-15T06:30:00Z").unwrap();
    assert_eq!(
        NdbDateTime::parse("2024-06-15 12:00:00+05:30").unwrap(),
        utc
    );
    assert_eq!(NdbDateTime::parse("2024-06-15T12:00:00+0530").unwrap(), utc);
    assert_eq!(
        NdbDateTime::parse("2024-06-15T04:30:00-02:00").unwrap(),
        utc
    );
    assert_eq!(NdbDateTime::parse("2024-06-15T04:30-02").unwrap(), utc);
    assert_eq!(
        NdbDateTime::parse("2024-06-15T06:30:00.250+00:00").unwrap(),
        NdbDateTime::from_micros(utc.micros + 250_000)
    );
    assert_eq!(
        NdbDateTime::parse("2024-06-16+05:30").unwrap(),
        NdbDateTime::parse("2024-06-15T18:30:00Z").unwrap()
    );
}

/// Text that is not a whole timestamp is refused, never read as a
/// different instant.
#[test]
fn datetime_parse_refuses_partial_spellings() {
    for text in [
        "yesterday",
        "1583402400000000",
        "2024-06-15T12:00:00+05:30:00",
        "2024-06-15T12:00:xx",
        "2024-06-15T12:00:00.abc",
        "2024-06-15T12:00:00.",
        "2024-06-15T12:00:00.1234567890",
        "2024-06-15T12",
        "2024-06-15T12:00:00+25:00",
    ] {
        assert!(
            NdbDateTime::parse(text).is_none(),
            "{text:?} must not parse"
        );
    }
}

#[test]
fn datetime_date_only() {
    let dt = NdbDateTime::parse("2024-03-15").unwrap();
    let c = dt.components();
    assert_eq!(c.year, 2024);
    assert_eq!(c.month, 3);
    assert_eq!(c.day, 15);
    assert_eq!(c.hour, 0);
}

#[test]
fn datetime_arithmetic() {
    let dt = NdbDateTime::parse("2024-01-01T00:00:00Z").unwrap();
    let later = dt
        .add_duration(NdbDuration::from_hours(24).expect("24 hours in range"))
        .expect("add_duration in range");
    let c = later.components();
    assert_eq!(c.day, 2);
}

#[test]
fn datetime_ordering() {
    let a = NdbDateTime::parse("2024-01-01T00:00:00Z").unwrap();
    let b = NdbDateTime::parse("2024-01-02T00:00:00Z").unwrap();
    assert!(a < b);
}

#[test]
fn unix_accessors() {
    let dt = NdbDateTime::from_secs(1_700_000_000).expect("known unix timestamp in range");
    assert_eq!(dt.unix_secs(), 1_700_000_000);
    assert_eq!(dt.unix_millis(), 1_700_000_000_000);
}

#[test]
fn datetime_from_millis_overflow() {
    assert!(NdbDateTime::from_millis(i64::MAX).is_err());
    assert_eq!(
        NdbDateTime::from_millis(i64::MAX),
        Err(NdbDateTimeError::Overflow {
            input: i64::MAX,
            unit: "millis"
        })
    );
}

#[test]
fn datetime_from_secs_overflow() {
    assert!(NdbDateTime::from_secs(i64::MAX).is_err());
    assert_eq!(
        NdbDateTime::from_secs(i64::MAX),
        Err(NdbDateTimeError::Overflow {
            input: i64::MAX,
            unit: "secs"
        })
    );
}

#[test]
fn add_duration_overflow() {
    let dt = NdbDateTime::from_micros(i64::MAX);
    let one_us = NdbDuration::from_micros(1);
    assert_eq!(dt.add_duration(one_us), Err(NdbDateTimeError::AddOverflow));
}

#[test]
fn sub_duration_overflow() {
    let dt = NdbDateTime::from_micros(i64::MIN);
    let one_us = NdbDuration::from_micros(1);
    assert_eq!(dt.sub_duration(one_us), Err(NdbDateTimeError::SubOverflow));
}

#[test]
fn duration_since_overflow() {
    let a = NdbDateTime::from_micros(i64::MIN);
    let b = NdbDateTime::from_micros(i64::MAX);
    // i64::MIN - i64::MAX overflows
    assert_eq!(a.duration_since(&b), Err(NdbDateTimeError::SubOverflow));
}

#[test]
fn now_returns_positive() {
    // Sanity: current time is after epoch.
    let dt = NdbDateTime::now();
    assert!(dt.micros > 0, "now() returned non-positive: {}", dt.micros);
}

#[test]
fn datetime_parse_rejects_out_of_range_calendar_and_time() {
    for invalid in [
        "2024-03-00",
        "2024-03-00T00:00:00Z",
        "2023-02-29",
        "2023-02-29T12:00:00Z",
        "1900-02-29",
        "2024-13-01",
        "2024-13-01T00:00:00Z",
        "2024-00-15",
        "2024-01-32",
        "2024-01-32T00:00:00Z",
        "2024-04-31",
        "2024-03-15T25:00:00Z",
        "2024-03-15T24:00:00Z",
        "25:00:00",
        "2024-03-15T12:60:00Z",
        "2024-03-15T12:00:60Z",
        "12:60:00",
        "2024-+3-15T10:00:00Z",
        "2024-03-15T+10:00:00Z",
    ] {
        assert!(
            NdbDateTime::parse(invalid).is_none(),
            "{invalid:?} must be rejected"
        );
    }
}

#[test]
fn datetime_parse_accepts_valid_leap_days() {
    for valid in ["2024-02-29", "2024-02-29T23:59:59Z", "2000-02-29T00:00:00Z"] {
        let dt = NdbDateTime::parse(valid).unwrap();
        let c = dt.components();
        assert_eq!(c.month, 2);
        assert_eq!(c.day, 29);
    }
}
