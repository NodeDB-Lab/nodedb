use super::*;

#[test]
fn cron_timezone_utc_default() {
    assert_eq!(CronTimezone::utc().offset_seconds(), 0);
    assert_eq!(CronTimezone::UTC.offset_seconds(), 0);
}

#[test]
fn cron_timezone_parse_positive() {
    let tz = CronTimezone::parse("+05:30").unwrap();
    assert_eq!(tz.offset_seconds(), 5 * 3600 + 30 * 60);
}

#[test]
fn cron_timezone_parse_negative() {
    let tz = CronTimezone::parse("-05:00").unwrap();
    assert_eq!(tz.offset_seconds(), -5 * 3600);
}

#[test]
fn cron_timezone_parse_zero_positive() {
    let tz = CronTimezone::parse("+00:00").unwrap();
    assert_eq!(tz.offset_seconds(), 0);
}

#[test]
fn cron_timezone_parse_zero_negative() {
    let tz = CronTimezone::parse("-00:00").unwrap();
    assert_eq!(tz.offset_seconds(), 0);
}

#[test]
fn cron_timezone_format_roundtrip() {
    for s in ["+05:30", "-08:00", "+00:00", "+18:00", "-18:00", "+12:45"] {
        let parsed = CronTimezone::parse(s).unwrap();
        assert_eq!(parsed.as_string(), s, "roundtrip failed for '{s}'");
    }
}

#[test]
fn cron_timezone_iana_rejected() {
    let err = CronTimezone::parse("America/New_York").unwrap_err();
    assert!(
        matches!(err, CronTimezoneError::IanaNotSupported(_)),
        "expected IanaNotSupported, got {err:?}"
    );
}

#[test]
fn cron_timezone_iana_rejected_simple_names() {
    for name in ["EST", "UTC", "GMT", "PST"] {
        let err = CronTimezone::parse(name).unwrap_err();
        assert!(
            matches!(
                err,
                CronTimezoneError::IanaNotSupported(_) | CronTimezoneError::Format(_)
            ),
            "expected rejection for '{name}', got {err:?}"
        );
    }
}

#[test]
fn cron_timezone_bad_format_rejected() {
    for s in ["5h", "5:30", "++05:00", "05:30"] {
        let err = CronTimezone::parse(s).unwrap_err();
        assert!(
            matches!(
                err,
                CronTimezoneError::Format(_) | CronTimezoneError::IanaNotSupported(_)
            ),
            "expected Format or IanaNotSupported for '{s}', got {err:?}"
        );
    }
}

#[test]
fn cron_timezone_out_of_range_rejected() {
    let err = CronTimezone::parse("+25:00").unwrap_err();
    assert!(
        matches!(
            err,
            CronTimezoneError::OutOfRange(_) | CronTimezoneError::Format(_)
        ),
        "expected OutOfRange or Format for +25:00, got {err:?}"
    );
}

#[test]
fn cron_timezone_minutes_out_of_range_rejected() {
    let err = CronTimezone::parse("+05:99").unwrap_err();
    assert!(
        matches!(err, CronTimezoneError::Format(_)),
        "expected Format for +05:99, got {err:?}"
    );
}

#[test]
fn scheduler_config_toml_roundtrip() {
    let cfg = SchedulerConfig::default();
    let toml_str = toml::to_string_pretty(&cfg).expect("serialize");
    let parsed: SchedulerConfig = toml::from_str(&toml_str).expect("deserialize");
    assert_eq!(parsed, cfg);
}

#[test]
fn scheduler_config_bad_tz_rejected() {
    let toml_str = r#"cron_timezone = "EST""#;
    let result: Result<SchedulerConfig, _> = toml::from_str(toml_str);
    assert!(
        result.is_err(),
        "IANA name should be rejected at deserialization"
    );
}

#[test]
fn scheduler_config_explicit_offset_deserializes() {
    let toml_str = r#"cron_timezone = "+05:30""#;
    let cfg: SchedulerConfig = toml::from_str(toml_str).expect("deserialize");
    assert_eq!(cfg.cron_timezone.offset_seconds(), 5 * 3600 + 30 * 60);
}
