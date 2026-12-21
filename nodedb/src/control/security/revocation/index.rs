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
#[path = "index_tests.rs"]
mod tests;
