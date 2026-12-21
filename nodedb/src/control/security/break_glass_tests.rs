use super::*;

const KEY: &str = "0123456789abcdef0123456789abcdef0123";

fn guard(max_failures: u32) -> (BreakGlassGuard, tempfile::TempDir) {
    let dir = tempfile::tempdir().expect("dir");
    let path = dir.path().join("key");
    std::fs::write(&path, format!("{KEY}\n")).expect("write key");
    let guard = BreakGlassGuard::new(
        Some(path.display().to_string()),
        &["127.0.0.1/32".to_string(), "10.0.0.0/8".to_string()],
        max_failures,
    );
    (guard, dir)
}

fn ip(s: &str) -> IpAddr {
    s.parse().expect("address")
}

#[test]
fn no_key_file_keeps_the_route_off() {
    let guard = BreakGlassGuard::new(None, &["127.0.0.1/32".to_string()], 5);
    assert_eq!(
        guard.check(ip("127.0.0.1"), KEY, Instant::now()),
        BreakGlassOutcome::Off
    );
}

#[test]
fn a_peer_outside_the_allow_list_sees_nothing_even_with_the_key() {
    let (guard, _dir) = guard(5);
    assert_eq!(
        guard.check(ip("192.168.1.9"), KEY, Instant::now()),
        BreakGlassOutcome::NotFound
    );
}

#[test]
fn the_right_key_from_an_allowed_peer_is_accepted() {
    let (guard, _dir) = guard(5);
    assert_eq!(
        guard.check(ip("10.2.3.4"), KEY, Instant::now()),
        BreakGlassOutcome::Accepted
    );
}

#[test]
fn a_wrong_key_is_refused_and_the_limit_locks_out_even_the_right_key() {
    let (guard, _dir) = guard(3);
    let t = Instant::now();
    for _ in 0..3 {
        assert_eq!(
            guard.check(ip("127.0.0.1"), "wrong", t),
            BreakGlassOutcome::BadKey
        );
    }
    assert!(matches!(
        guard.check(ip("127.0.0.1"), KEY, t),
        BreakGlassOutcome::Locked { .. }
    ));
    // Another peer is not affected.
    assert_eq!(
        guard.check(ip("10.2.3.4"), KEY, t),
        BreakGlassOutcome::Accepted
    );
    // The lockout ends after the window.
    assert_eq!(
        guard.check(ip("127.0.0.1"), KEY, t + WINDOW + Duration::from_secs(1)),
        BreakGlassOutcome::Accepted
    );
}

#[test]
fn a_request_without_a_key_counts_for_nothing() {
    let (guard, _dir) = guard(2);
    let t = Instant::now();
    for _ in 0..10 {
        assert_eq!(guard.probe(ip("127.0.0.1"), t), BreakGlassOutcome::BadKey);
    }
    assert_eq!(
        guard.check(ip("127.0.0.1"), KEY, t),
        BreakGlassOutcome::Accepted
    );
    assert_eq!(
        guard.probe(ip("192.168.1.9"), t),
        BreakGlassOutcome::NotFound
    );
}

#[test]
fn a_key_file_under_the_minimum_never_matches() {
    let dir = tempfile::tempdir().expect("dir");
    let path = dir.path().join("key");
    std::fs::write(&path, "short").expect("write");
    let guard = BreakGlassGuard::new(
        Some(path.display().to_string()),
        &["127.0.0.1/32".to_string()],
        5,
    );
    assert_eq!(
        guard.check(ip("127.0.0.1"), "short", Instant::now()),
        BreakGlassOutcome::BadKey
    );
}
