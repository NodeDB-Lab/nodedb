// SPDX-License-Identifier: BUSL-1.1

//! In-memory revocation denylist and shared lock-free-read handle.

use std::collections::HashMap;
use std::sync::Arc;
use std::time::{SystemTime, UNIX_EPOCH};

use chrono::{DateTime, Duration, Utc};
use parking_lot::RwLock;

use crate::control::security::jwt::JwtError;

use super::wire::{Feed, FeedEntry, RevocationScope};

/// Current UTC timestamp derived from `SystemTime::now()`.
pub fn utc_now() -> DateTime<Utc> {
    let dur = SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .unwrap_or_default();
    DateTime::from_timestamp(
        i64::try_from(dur.as_secs()).unwrap_or(i64::MAX),
        dur.subsec_nanos(),
    )
    .unwrap_or(DateTime::<Utc>::UNIX_EPOCH)
}

/// In-memory denylist bucketed by scope lookup key.
#[derive(Debug, Default)]
pub struct RevocationIndex {
    by_key: HashMap<String, Vec<FeedEntry>>,
    as_of: Option<DateTime<Utc>>,
}

impl RevocationIndex {
    /// Absorb a feed page. Complete pages replace the index; partial/cursor
    /// pages merge and deduplicate. Sweeps entries expired as of `feed.as_of`.
    pub fn apply(&mut self, feed: Feed) {
        if feed.complete {
            self.by_key.clear();
        }
        self.as_of = Some(feed.as_of);

        for entry in feed.entries {
            if feed.as_of >= entry.expires_at {
                continue;
            }
            let key = entry.scope.lookup_key();
            let bucket = self.by_key.entry(key).or_default();
            if let Some(held) = bucket.iter_mut().find(|held| held.scope == entry.scope) {
                if entry.expires_at >= held.expires_at {
                    *held = entry;
                }
                continue;
            }
            bucket.push(entry);
        }

        self.sweep_expired(feed.as_of);
    }

    /// Remove entries with `now >= expires_at`.
    pub fn sweep_expired(&mut self, now: DateTime<Utc>) {
        self.by_key.retain(|_, bucket| {
            bucket.retain(|entry| now < entry.expires_at);
            !bucket.is_empty()
        });
    }

    /// Return `true` if any live entry (`now < expires_at`) covers the token.
    pub fn covers(
        &self,
        jti: Option<&str>,
        sid: Option<&str>,
        sub: &str,
        iat: u64,
        now: DateTime<Utc>,
    ) -> bool {
        if self.by_key.is_empty() {
            return false;
        }

        if let Some(jti) = jti
            && self.bucket_covers_prefixed(b"t:", jti, now, |entry| {
                matches!(&entry.scope, RevocationScope::Token { jti: entry_jti } if entry_jti == jti)
            })
        {
            return true;
        }

        if let Some(sid) = sid
            && self.bucket_covers_prefixed(b"s:", sid, now, |entry| {
                matches!(&entry.scope, RevocationScope::Session { session_id } if session_id == sid)
            })
        {
            return true;
        }

        let token_iat = i64::try_from(iat)
            .ok()
            .and_then(|secs| DateTime::from_timestamp(secs, 0));

        if let Some(key_id) = sub.strip_prefix("api_key:") {
            self.bucket_covers_prefixed(b"k:", key_id, now, |entry| {
                matches!(
                    &entry.scope,
                    RevocationScope::ApiKey { api_key_id, issued_before }
                        if api_key_id == key_id
                            && token_iat.is_some_and(|t| t < *issued_before)
                )
            })
        } else {
            self.bucket_covers_prefixed(b"u:", sub, now, |entry| {
                matches!(
                    &entry.scope,
                    RevocationScope::User { user_id, issued_before }
                        if user_id == sub
                            && token_iat.is_some_and(|t| t < *issued_before)
                )
            })
        }
    }

    fn bucket_covers_prefixed(
        &self,
        prefix: &[u8; 2],
        id: &str,
        now: DateTime<Utc>,
        predicate: impl Fn(&FeedEntry) -> bool,
    ) -> bool {
        let mut stack = [0u8; 128];
        if let Some(needed) = id.len().checked_add(2)
            && needed <= stack.len()
        {
            stack[..2].copy_from_slice(prefix);
            stack[2..needed].copy_from_slice(id.as_bytes());
            if let Ok(key) = std::str::from_utf8(&stack[..needed]) {
                return self.bucket_covers(key, now, predicate);
            }
        }
        let mut owned = String::with_capacity(id.len().saturating_add(2));
        owned.push(prefix[0] as char);
        owned.push(prefix[1] as char);
        owned.push_str(id);
        self.bucket_covers(&owned, now, predicate)
    }

    fn bucket_covers(
        &self,
        key: &str,
        now: DateTime<Utc>,
        predicate: impl Fn(&FeedEntry) -> bool,
    ) -> bool {
        self.by_key.get(key).is_some_and(|entries| {
            entries
                .iter()
                .filter(|entry| now < entry.expires_at)
                .any(predicate)
        })
    }

    pub fn as_of(&self) -> Option<DateTime<Utc>> {
        self.as_of
    }

    pub fn len(&self) -> usize {
        self.by_key.values().map(Vec::len).sum()
    }

    pub fn is_empty(&self) -> bool {
        self.by_key.is_empty()
    }
}

/// Shared state guarded by [`RevocationIndexHandle`].
#[derive(Debug, Default)]
pub struct RevocationIndexState {
    pub index: RevocationIndex,
    pub last_success: Option<DateTime<Utc>>,
    pub failed_polls: u64,
}

/// Thread-safe handle shared between the background poller and request paths.
#[derive(Debug, Clone)]
pub struct RevocationIndexHandle {
    state: Arc<RwLock<RevocationIndexState>>,
    poll_secs: u64,
    stale_threshold_secs: u64,
    fail_closed: bool,
}

impl RevocationIndexHandle {
    pub fn new(poll_secs: u64, fail_closed: bool) -> Self {
        Self::with_stale_threshold(poll_secs, fail_closed, poll_secs.saturating_mul(2))
    }

    pub fn with_stale_threshold(
        poll_secs: u64,
        fail_closed: bool,
        stale_threshold_secs: u64,
    ) -> Self {
        Self {
            state: Arc::new(RwLock::new(RevocationIndexState::default())),
            poll_secs,
            stale_threshold_secs,
            fail_closed,
        }
    }

    pub fn poll_secs(&self) -> u64 {
        self.poll_secs
    }

    pub fn stale_threshold_secs(&self) -> u64 {
        self.stale_threshold_secs
    }

    /// Absorb a page, record `last_success = now`, and reset `failed_polls`.
    pub fn apply(&self, feed: Feed) {
        self.apply_at(feed, utc_now());
    }

    /// Deterministic variant of [`Self::apply`] for tests.
    pub fn apply_at(&self, feed: Feed, received_at: DateTime<Utc>) {
        let mut guard = self.state.write();
        guard.index.apply(feed);
        guard.last_success = Some(received_at);
        guard.failed_polls = 0;
    }

    /// Increment consecutive poll failure count while preserving cached entries.
    pub fn record_failed_poll(&self) {
        let mut guard = self.state.write();
        guard.failed_polls = guard.failed_polls.saturating_add(1);
    }

    /// Validate that the token is neither blocked by fail-closed staleness nor
    /// covered by any live revocation entry.
    pub fn check_active(
        &self,
        jti: Option<&str>,
        sid: Option<&str>,
        sub: &str,
        iat: u64,
        now: DateTime<Utc>,
    ) -> Result<(), JwtError> {
        let guard = self.state.read();
        if self.fail_closed {
            if guard.index.as_of().is_none() {
                return Err(JwtError::RevocationUnavailable);
            }
            let stale_window =
                Duration::seconds(i64::try_from(self.stale_threshold_secs).unwrap_or(i64::MAX));
            let is_stale = match guard.last_success {
                Some(last) => now.signed_duration_since(last) >= stale_window,
                None => true,
            };
            if is_stale {
                return Err(JwtError::RevocationUnavailable);
            }
        }
        if guard.index.covers(jti, sid, sub, iat, now) {
            return Err(JwtError::Revoked);
        }
        Ok(())
    }

    /// Inspect the underlying [`RevocationIndex`] under a read lock.
    pub fn with_index<R>(&self, f: impl FnOnce(&RevocationIndex) -> R) -> R {
        let guard = self.state.read();
        f(&guard.index)
    }

    pub fn as_of(&self) -> Option<DateTime<Utc>> {
        self.state.read().index.as_of()
    }

    pub fn failed_polls(&self) -> u64 {
        self.state.read().failed_polls
    }
}

#[cfg(test)]
mod tests {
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
}
