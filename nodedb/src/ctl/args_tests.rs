use super::*;

#[test]
fn parses_kv_flags() {
    let args = vec![
        "--data-dir".into(),
        "/var/nodedb".into(),
        "--node-id".into(),
        "3".into(),
    ];
    let m = parse_flags(&args).unwrap();
    assert_eq!(m.get("data-dir").unwrap(), "/var/nodedb");
    assert_eq!(m.get("node-id").unwrap(), "3");
}

#[test]
fn lone_flag_is_boolean() {
    // A flag with no following token is treated as boolean (empty value),
    // not an error — `--stage` in `rotate-ca --stage --data-dir /d` is
    // the canonical example.
    let m = parse_flags(&["--stage".into()]).unwrap();
    assert_eq!(m.get("stage").map(|s| s.as_str()), Some(""));
}

#[test]
fn flag_followed_by_flag_is_boolean() {
    let m = parse_flags(&["--stage".into(), "--data-dir".into(), "/d".into()]).unwrap();
    assert_eq!(m.get("stage").map(|s| s.as_str()), Some(""));
    assert_eq!(m.get("data-dir").map(|s| s.as_str()), Some("/d"));
}

#[test]
fn rejects_positional() {
    assert!(parse_flags(&["positional".into()]).is_err());
}

#[test]
fn bool_flag_detection() {
    let args: Vec<String> = vec!["--stage".into(), "/etc/nodedb.toml".into()];
    assert!(has_bool_flag(&args, "stage"));
    assert!(!has_bool_flag(&args, "other-flag"));
    assert!(!has_bool_flag(&[], "stage"));
}

#[test]
fn duration_units() {
    use std::time::Duration;
    assert_eq!(parse_duration("10s").unwrap(), Duration::from_secs(10));
    assert_eq!(parse_duration("5m").unwrap(), Duration::from_secs(300));
    assert_eq!(parse_duration("2h").unwrap(), Duration::from_secs(7200));
    assert!(parse_duration("10x").is_err());
    assert!(parse_duration("10").is_err());
}

#[test]
fn duration_rejects_u64_overflow() {
    assert!(parse_duration("307445734561825861m").is_err());
    assert!(parse_duration("18446744073709551615m").is_err());
    assert!(parse_duration("5124095576030432h").is_err());
    assert!(parse_duration("18446744073709551615h").is_err());
}
