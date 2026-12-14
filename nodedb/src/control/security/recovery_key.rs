// SPDX-License-Identifier: BUSL-1.1

//! The emergency recovery key: generation, hashing, checking and the
//! failed-try lockout of `EMERGENCY UNLOCK WITH KEY`.
//!
//! The key is 32 random bytes shown once as 64 hex characters. The catalog
//! stores an Argon2id hash only.

use std::collections::HashMap;
use std::sync::Mutex;
use std::time::{Duration, Instant};

use argon2::password_hash::{PasswordHasher, PasswordVerifier};
use argon2::{Argon2, PasswordHash};

/// Wrong keys one user can try before the lockout.
pub const MAX_FAILED_TRIES: u32 = 5;
/// How long a lockout lasts, and how long failed tries are counted.
const LOCKOUT: Duration = Duration::from_secs(15 * 60);

/// A fresh recovery key: 32 random bytes as 64 hex characters.
pub fn generate_key() -> crate::Result<String> {
    let mut bytes = [0u8; 32];
    getrandom::fill(&mut bytes).map_err(|e| crate::Error::Internal {
        detail: format!("OS random source failed generating a recovery key: {e}"),
    })?;
    Ok(bytes.iter().map(|b| format!("{b:02x}")).collect())
}

/// The Argon2id hash of `key`, in PHC string format.
pub fn hash_key(key: &str) -> crate::Result<String> {
    Argon2::default()
        .hash_password(key.as_bytes())
        .map(|hash| hash.to_string())
        .map_err(|e| crate::Error::Internal {
            detail: format!("argon2 hashing of the recovery key failed: {e}"),
        })
}

/// Whether `key` matches `stored_hash`. An unreadable hash never matches.
pub fn key_matches(stored_hash: &str, key: &str) -> bool {
    PasswordHash::new(stored_hash)
        .map(|parsed| {
            Argon2::default()
                .verify_password(key.as_bytes(), &parsed)
                .is_ok()
        })
        .unwrap_or(false)
}

#[derive(Debug, Clone, Copy)]
struct Tries {
    failures: u32,
    window_start: Instant,
    locked_until: Option<Instant>,
}

/// Failed recovery-key tries per user.
#[derive(Default)]
pub struct RecoveryAttempts {
    users: Mutex<HashMap<String, Tries>>,
}

impl RecoveryAttempts {
    /// Seconds `user` must wait, or `None` when a try is allowed.
    pub fn locked_for(&self, user: &str, now: Instant) -> Option<u64> {
        let users = self.users.lock().unwrap_or_else(|p| p.into_inner());
        let until = users.get(user)?.locked_until?;
        (until > now).then(|| until.saturating_duration_since(now).as_secs().max(1))
    }

    /// Count one wrong key. Returns `true` when this try started a lockout.
    pub fn record_failure(&self, user: &str, now: Instant) -> bool {
        let mut users = self.users.lock().unwrap_or_else(|p| p.into_inner());
        let entry = users.entry(user.to_string()).or_insert(Tries {
            failures: 0,
            window_start: now,
            locked_until: None,
        });
        if now.saturating_duration_since(entry.window_start) >= LOCKOUT {
            *entry = Tries {
                failures: 0,
                window_start: now,
                locked_until: None,
            };
        }
        entry.failures += 1;
        if entry.failures >= MAX_FAILED_TRIES {
            entry.locked_until = Some(now + LOCKOUT);
            entry.failures = 0;
            entry.window_start = now;
            return true;
        }
        false
    }

    /// Forget the tries of `user` after a good key.
    pub fn clear(&self, user: &str) {
        self.users
            .lock()
            .unwrap_or_else(|p| p.into_inner())
            .remove(user);
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn a_generated_key_is_64_hex_characters_and_differs_each_time() {
        let a = generate_key().expect("key");
        let b = generate_key().expect("key");
        assert_eq!(a.len(), 64);
        assert!(a.bytes().all(|c| c.is_ascii_hexdigit()));
        assert_ne!(a, b);
    }

    #[test]
    fn the_hash_matches_only_its_key() {
        let key = generate_key().expect("key");
        let hash = hash_key(&key).expect("hash");
        assert!(!hash.contains(&key));
        assert!(key_matches(&hash, &key));
        assert!(!key_matches(&hash, "wrong"));
        assert!(!key_matches("not a hash", &key));
    }

    #[test]
    fn five_wrong_keys_lock_the_user_and_a_good_key_clears_the_count() {
        let attempts = RecoveryAttempts::default();
        let t = Instant::now();
        for _ in 0..4 {
            assert!(!attempts.record_failure("root", t));
        }
        assert!(attempts.locked_for("root", t).is_none());
        assert!(attempts.record_failure("root", t));
        assert!(attempts.locked_for("root", t).is_some());
        assert!(attempts.locked_for("other", t).is_none());
        assert!(
            attempts
                .locked_for("root", t + LOCKOUT + Duration::from_secs(1))
                .is_none()
        );
        attempts.clear("root");
        assert!(attempts.locked_for("root", t).is_none());
    }
}
