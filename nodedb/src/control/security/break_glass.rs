// SPDX-License-Identifier: BUSL-1.1

//! The break-glass guard: the key check, the peer allow list and the lockout
//! of `POST /v1/emergency/unlock`.
//!
//! The route takes no identity, so this guard is its only gate. A peer outside
//! the allow list sees a missing route. A peer inside it gets a bounded number
//! of wrong keys, then a refusal that holds even for the right key.

use std::collections::HashMap;
use std::net::IpAddr;
use std::sync::Mutex;
use std::time::{Duration, Instant};

use tracing::warn;

use crate::config::server::{EmergencySettings, MIN_BREAK_GLASS_KEY_BYTES};
use crate::control::security::net::cidr::Cidr;

/// How long wrong keys are counted, and how long a lockout lasts.
const WINDOW: Duration = Duration::from_secs(15 * 60);
/// Entries kept before the guard drops the ones outside the window.
const PRUNE_ABOVE: usize = 1024;

/// The answer to one break-glass attempt.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum BreakGlassOutcome {
    /// No key file is configured, or the key file cannot serve as a key.
    Off,
    /// The peer is outside the allow list. The route answers as if absent.
    NotFound,
    /// The peer hit the failure limit and waits out the lockout.
    Locked { retry_after_secs: u64 },
    /// The key does not match.
    BadKey,
    /// The key matches.
    Accepted,
}

#[derive(Debug, Clone, Copy)]
struct Failures {
    count: u32,
    window_start: Instant,
    locked_until: Option<Instant>,
}

/// Break-glass key check with a per-peer lockout.
pub struct BreakGlassGuard {
    key_path: Option<String>,
    allow_from: Vec<Cidr>,
    max_failures: u32,
    failures: Mutex<HashMap<IpAddr, Failures>>,
}

impl BreakGlassGuard {
    /// A guard from the `[emergency]` section.
    pub fn from_settings(settings: &EmergencySettings) -> Self {
        let key_path = (!settings.break_glass_key_file.is_empty())
            .then(|| settings.break_glass_key_file.clone());
        Self::new(
            key_path,
            &settings.break_glass_allow_from,
            settings.break_glass_max_failures,
        )
    }

    /// A guard over a key file, an allow list and a failure limit. An entry
    /// that is not an address block is dropped: `EmergencySettings::validate`
    /// refuses it at config load.
    pub fn new(key_path: Option<String>, allow_from: &[String], max_failures: u32) -> Self {
        Self {
            key_path,
            allow_from: allow_from.iter().filter_map(|c| Cidr::parse(c)).collect(),
            max_failures: max_failures.max(1),
            failures: Mutex::new(HashMap::new()),
        }
    }

    /// Whether a key file is configured.
    pub fn is_configured(&self) -> bool {
        self.key_path.is_some()
    }

    /// The allow list as the operator wrote it, for `SHOW EMERGENCY`.
    pub fn allow_list_len(&self) -> usize {
        self.allow_from.len()
    }

    /// Whether `provided` equals the key file content. The file is read on
    /// each call, so a rotation is a file swap. A key under
    /// [`MIN_BREAK_GLASS_KEY_BYTES`] never matches.
    pub fn key_matches(&self, provided: &str) -> bool {
        let Some(ref path) = self.key_path else {
            return false;
        };
        let Ok(stored) = std::fs::read_to_string(path) else {
            warn!(path = %path, "break-glass key file not readable");
            return false;
        };
        let stored = stored.trim();
        stored.len() >= MIN_BREAK_GLASS_KEY_BYTES && constant_time_eq(provided, stored)
    }

    /// Judge a request from `peer` that carries no key. It reads the same
    /// state as [`check`](Self::check) and counts nothing: `BadKey` means the
    /// peer can try.
    pub fn probe(&self, peer: IpAddr, now: Instant) -> BreakGlassOutcome {
        if self.key_path.is_none() {
            return BreakGlassOutcome::Off;
        }
        if !self.allow_from.iter().any(|block| block.contains(&peer)) {
            return BreakGlassOutcome::NotFound;
        }
        let failures = self.failures.lock().unwrap_or_else(|p| p.into_inner());
        if let Some(entry) = failures.get(&peer)
            && let Some(until) = entry.locked_until
            && until > now
        {
            return BreakGlassOutcome::Locked {
                retry_after_secs: until.saturating_duration_since(now).as_secs().max(1),
            };
        }
        BreakGlassOutcome::BadKey
    }

    /// Judge one attempt from `peer` at `now`.
    pub fn check(&self, peer: IpAddr, provided: &str, now: Instant) -> BreakGlassOutcome {
        if self.key_path.is_none() {
            return BreakGlassOutcome::Off;
        }
        if !self.allow_from.iter().any(|block| block.contains(&peer)) {
            return BreakGlassOutcome::NotFound;
        }
        let mut failures = self.failures.lock().unwrap_or_else(|p| p.into_inner());
        if let Some(entry) = failures.get(&peer)
            && let Some(until) = entry.locked_until
            && until > now
        {
            return BreakGlassOutcome::Locked {
                retry_after_secs: until.saturating_duration_since(now).as_secs().max(1),
            };
        }
        if self.key_matches(provided) {
            failures.remove(&peer);
            return BreakGlassOutcome::Accepted;
        }
        if failures.len() >= PRUNE_ABOVE {
            failures.retain(|_, f| now.saturating_duration_since(f.window_start) < WINDOW);
        }
        let entry = failures.entry(peer).or_insert(Failures {
            count: 0,
            window_start: now,
            locked_until: None,
        });
        if now.saturating_duration_since(entry.window_start) >= WINDOW {
            *entry = Failures {
                count: 0,
                window_start: now,
                locked_until: None,
            };
        }
        entry.count += 1;
        if entry.count >= self.max_failures {
            entry.locked_until = Some(now + WINDOW);
            entry.count = 0;
            entry.window_start = now;
        }
        BreakGlassOutcome::BadKey
    }
}

/// Compare two strings without an early exit on the first differing byte.
pub(crate) fn constant_time_eq(a: &str, b: &str) -> bool {
    a.len() == b.len()
        && a.as_bytes()
            .iter()
            .zip(b.as_bytes())
            .fold(0u8, |acc, (x, y)| acc | (x ^ y))
            == 0
}

#[cfg(test)]
#[path = "break_glass_tests.rs"]
mod tests;
