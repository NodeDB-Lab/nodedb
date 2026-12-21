use super::*;

fn args(s: &[&str]) -> Vec<String> {
    s.iter().map(|x| x.to_string()).collect()
}

#[test]
fn lsn_target_parses() {
    let parsed = parse_restore_args(&args(&["--config", "/c.toml", "--target-lsn", "42"])).unwrap();
    assert_eq!(parsed.config, PathBuf::from("/c.toml"));
    assert_eq!(parsed.scope, RestoreScope::Node(RestoreTarget::Lsn(42)));
    assert!(!parsed.dry_run);
    assert_eq!(parsed.incarnation, None);
}

#[test]
fn time_target_parses_rfc3339_and_epoch() {
    let rfc = parse_restore_args(&args(&[
        "--config",
        "/c.toml",
        "--target-time",
        "2024-03-15T14:30:00Z",
        "--dry-run",
    ]))
    .unwrap();
    assert!(rfc.dry_run);
    let RestoreScope::Node(RestoreTarget::Time { micros, .. }) = rfc.scope else {
        panic!("expected a time target");
    };
    assert_eq!(micros, 1_710_513_000_000_000);

    let epoch = parse_restore_args(&args(&[
        "--dry-run",
        "--config",
        "/c.toml",
        "--target-time",
        "1710513000",
        "--incarnation",
        "abc",
    ]))
    .unwrap();
    assert!(epoch.dry_run);
    assert_eq!(epoch.incarnation.as_deref(), Some("abc"));
    assert!(matches!(
        epoch.scope,
        RestoreScope::Node(RestoreTarget::Time {
            micros: 1_710_513_000_000_000,
            ..
        })
    ));
}

#[test]
fn both_or_neither_target_is_refused() {
    for tail in [
        args(&[
            "--config",
            "/c",
            "--target-lsn",
            "1",
            "--target-time",
            "1710513000",
        ]),
        args(&["--config", "/c"]),
    ] {
        assert!(matches!(
            parse_restore_args(&tail),
            Err(RestoreError::Usage { .. })
        ));
    }
}

#[test]
fn a_restore_point_needs_the_cluster_flag() {
    let parsed = parse_restore_args(&args(&[
        "--config",
        "/c",
        "--cluster",
        "--restore-point",
        "42",
    ]))
    .unwrap();
    assert_eq!(parsed.scope, RestoreScope::Cluster { restore_point: 42 });
    for tail in [
        args(&["--config", "/c", "--restore-point", "42"]),
        args(&["--config", "/c", "--cluster", "--target-lsn", "1"]),
        args(&["--config", "/c", "--cluster", "--restore-point", "x"]),
        args(&[
            "--config",
            "/c",
            "--restore-point",
            "4",
            "--target-lsn",
            "1",
        ]),
    ] {
        assert!(
            matches!(parse_restore_args(&tail), Err(RestoreError::Usage { .. })),
            "{tail:?} must be refused"
        );
    }
}

#[test]
fn missing_config_unknown_flag_and_bad_lsn_are_refused() {
    for tail in [
        args(&["--target-lsn", "1"]),
        args(&["--config", "/c", "--target-lsn", "1", "--force"]),
        args(&["--config", "/c", "--target-lsn", "x"]),
        args(&["--config", "/c", "--target-lsn", "1", "--dry-run", "yes"]),
    ] {
        assert!(
            matches!(parse_restore_args(&tail), Err(RestoreError::Usage { .. })),
            "{tail:?} must be refused"
        );
    }
}
