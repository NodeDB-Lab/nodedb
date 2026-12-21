use super::*;

fn ts(secs: i64) -> DateTime<Utc> {
    DateTime::from_timestamp(secs, 0).expect("valid timestamp")
}

fn entry(scope: RevocationScope, revoked_at: i64, expires_at: i64) -> FeedEntry {
    FeedEntry {
        scope,
        reason: "compromised".into(),
        revoked_at: ts(revoked_at),
        expires_at: ts(expires_at),
    }
}

fn feed(as_of: i64, entries: Vec<FeedEntry>, complete: bool) -> Feed {
    Feed {
        as_of: ts(as_of),
        entries,
        next_cursor: None,
        complete,
    }
}

#[test]
fn complete_replaces_and_partial_merges_with_dedup_and_expiry_sweep() {
    let mut idx = RevocationIndex::default();
    let e1 = entry(RevocationScope::Token { jti: "j1".into() }, 100, 500);
    let e2 = entry(RevocationScope::Token { jti: "j2".into() }, 100, 150);
    idx.apply(feed(120, vec![e1.clone(), e2.clone()], true));
    assert_eq!(idx.len(), 2);

    // Partial merge deduplicates e1, adds e3, and sweeps expired e2 (as_of 200 >= 150).
    let e3 = entry(RevocationScope::Token { jti: "j3".into() }, 180, 500);
    idx.apply(feed(200, vec![e1.clone(), e3.clone()], false));
    assert_eq!(idx.len(), 2);
    assert!(idx.covers(Some("j1"), None, "alice", 50, ts(200)));
    assert!(!idx.covers(Some("j2"), None, "alice", 50, ts(200)));
    assert!(idx.covers(Some("j3"), None, "alice", 50, ts(200)));

    // Complete feed replaces wholesale (drops j1).
    idx.apply(feed(210, vec![e3], true));
    assert_eq!(idx.len(), 1);
    assert!(!idx.covers(Some("j1"), None, "alice", 50, ts(210)));
    assert!(idx.covers(Some("j3"), None, "alice", 50, ts(210)));
}

#[test]
fn covers_enforces_iat_strict_less_than_and_api_key_prefix_isolation() {
    let mut idx = RevocationIndex::default();
    idx.apply(feed(
        1_000,
        vec![
            entry(
                RevocationScope::User {
                    user_id: "alice".into(),
                    issued_before: ts(1_000),
                },
                1_000,
                2_000,
            ),
            entry(
                RevocationScope::User {
                    user_id: "api_key:k1".into(),
                    issued_before: ts(1_000),
                },
                1_000,
                2_000,
            ),
            entry(
                RevocationScope::ApiKey {
                    api_key_id: "alice".into(),
                    issued_before: ts(1_000),
                },
                1_000,
                2_000,
            ),
            entry(
                RevocationScope::ApiKey {
                    api_key_id: "k2".into(),
                    issued_before: ts(1_000),
                },
                1_000,
                2_000,
            ),
        ],
        true,
    ));

    // Strict `<`: iat=999 matches, iat=1000 and iat=1001 do NOT match.
    assert!(idx.covers(None, None, "alice", 999, ts(1_500)));
    assert!(!idx.covers(None, None, "alice", 1_000, ts(1_500)));
    assert!(!idx.covers(None, None, "alice", 1_001, ts(1_500)));

    // `api_key:k1` must NOT match User { user_id: "api_key:k1" }.
    assert!(!idx.covers(None, None, "api_key:k1", 500, ts(1_500)));
    // `api_key:alice` must match ApiKey { api_key_id: "alice" } strictly `<`.
    assert!(idx.covers(None, None, "api_key:alice", 999, ts(1_500)));
    assert!(!idx.covers(None, None, "api_key:alice", 1_000, ts(1_500)));
    // `k2` without `api_key:` prefix must NOT match ApiKey { api_key_id: "k2" }.
    assert!(!idx.covers(None, None, "k2", 500, ts(1_500)));
    assert!(idx.covers(None, None, "api_key:k2", 999, ts(1_500)));
}

#[test]
fn covers_ignores_expired_entries_and_absent_jti_sid() {
    let mut idx = RevocationIndex::default();
    idx.apply(feed(
        900,
        vec![
            entry(RevocationScope::Token { jti: "j1".into() }, 900, 1_000),
            entry(
                RevocationScope::Session {
                    session_id: "s1".into(),
                },
                900,
                1_000,
            ),
        ],
        true,
    ));

    // Absent jti/sid never matches.
    assert!(!idx.covers(None, None, "alice", 500, ts(950)));
    // Present before expiry matches.
    assert!(idx.covers(Some("j1"), None, "alice", 500, ts(999)));
    assert!(idx.covers(None, Some("s1"), "alice", 500, ts(999)));
    // At or past expires_at (now >= expires_at) does NOT match.
    assert!(!idx.covers(Some("j1"), None, "alice", 500, ts(1_000)));
    assert!(!idx.covers(None, Some("s1"), "alice", 500, ts(1_001)));
}

#[test]
fn handle_enforces_fail_closed_unprimed_and_stale_windows() {
    let fail_open = RevocationIndexHandle::new(30, false);
    assert_eq!(
        fail_open.check_active(Some("j1"), None, "alice", 500, ts(1_000)),
        Ok(())
    );

    let fail_closed = RevocationIndexHandle::new(30, true);
    // Unprimed -> RevocationUnavailable.
    assert_eq!(
        fail_closed.check_active(Some("j1"), None, "alice", 500, ts(1_000)),
        Err(JwtError::RevocationUnavailable)
    );

    // Primed at t=1000 with j1 revoked until t=2000.
    fail_closed.apply_at(
        feed(
            1_000,
            vec![entry(
                RevocationScope::Token { jti: "j1".into() },
                1_000,
                2_000,
            )],
            true,
        ),
        ts(1_000),
    );
    assert_eq!(
        fail_closed.check_active(Some("j1"), None, "alice", 500, ts(1_010)),
        Err(JwtError::Revoked)
    );
    assert_eq!(
        fail_closed.check_active(Some("j2"), None, "alice", 500, ts(1_010)),
        Ok(())
    );

    // Stalled poller (failed_polls == 0): fresh before 2 * poll_secs (60s),
    // unavailable at >= 60s.
    assert_eq!(fail_closed.failed_polls(), 0);
    assert_eq!(
        fail_closed.check_active(Some("j2"), None, "alice", 500, ts(1_059)),
        Ok(())
    );
    assert_eq!(
        fail_closed.check_active(Some("j2"), None, "alice", 500, ts(1_060)),
        Err(JwtError::RevocationUnavailable)
    );

    // Re-prime at t=1065, then record a failed poll: cached index stays
    // active for < 60s and fails closed at >= 60s.
    fail_closed.apply_at(
        feed(
            1_065,
            vec![entry(
                RevocationScope::Token { jti: "j1".into() },
                1_000,
                2_000,
            )],
            true,
        ),
        ts(1_065),
    );
    fail_closed.record_failed_poll();
    assert_eq!(fail_closed.failed_polls(), 1);
    assert_eq!(
        fail_closed.check_active(Some("j2"), None, "alice", 500, ts(1_124)),
        Ok(())
    );
    assert_eq!(
        fail_closed.check_active(Some("j1"), None, "alice", 500, ts(1_124)),
        Err(JwtError::Revoked)
    );
    assert_eq!(
        fail_closed.check_active(Some("j2"), None, "alice", 500, ts(1_125)),
        Err(JwtError::RevocationUnavailable)
    );

    // Subsequent success clears failed_polls.
    fail_closed.apply_at(feed(1_130, Vec::new(), true), ts(1_130));
    assert_eq!(fail_closed.failed_polls(), 0);
    assert_eq!(
        fail_closed.check_active(Some("j2"), None, "alice", 500, ts(1_131)),
        Ok(())
    );
}

#[test]
fn fail_closed_uses_decoupled_stale_threshold_secs() {
    let handle = RevocationIndexHandle::with_stale_threshold(2, true, 15);
    assert_eq!(handle.poll_secs(), 2);
    assert_eq!(handle.stale_threshold_secs(), 15);

    handle.apply_at(
        feed(
            1_000,
            vec![entry(
                RevocationScope::Token {
                    jti: "revoked-jti".into(),
                },
                1_000,
                2_000,
            )],
            true,
        ),
        ts(1_000),
    );

    // At 5s (> poll_secs * 2 = 4s, < stale_threshold_secs = 15s), cached
    // revocations remain active and clean tokens still pass.
    assert_eq!(
        handle.check_active(Some("clean-jti"), None, "alice", 500, ts(1_005)),
        Ok(())
    );
    assert_eq!(
        handle.check_active(Some("revoked-jti"), None, "alice", 500, ts(1_005)),
        Err(JwtError::Revoked)
    );
    assert_eq!(
        handle.check_active(Some("clean-jti"), None, "alice", 500, ts(1_014)),
        Ok(())
    );

    // At >= 15s, fail-closed rejects as RevocationUnavailable.
    assert_eq!(
        handle.check_active(Some("clean-jti"), None, "alice", 500, ts(1_015)),
        Err(JwtError::RevocationUnavailable)
    );
    assert_eq!(
        handle.check_active(Some("revoked-jti"), None, "alice", 500, ts(1_016)),
        Err(JwtError::RevocationUnavailable)
    );
}
