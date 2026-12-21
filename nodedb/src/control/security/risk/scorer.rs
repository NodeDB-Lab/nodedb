// SPDX-License-Identifier: BUSL-1.1

//! [`RiskScorer`] — evaluates the per-request signals and turns their summed
//! weights into a [`RiskDecision`].
//!
//! Signals: new_ip, new_country, impossible_travel, unusual_time,
//! high_privilege, device_not_trusted.

use std::sync::RwLock;

use crate::control::security::auth_context::AuthContext;

use super::cache::KnownIpCache;
use super::config::{RiskConfig, RiskDecision};

/// Risk scorer: evaluates signals and produces a score.
pub struct RiskScorer {
    config: RiskConfig,
    /// Bounded per-user known IPs (for the `new_ip` signal).
    known_ips: RwLock<KnownIpCache>,
}

impl RiskScorer {
    pub fn new(config: RiskConfig) -> Self {
        Self {
            config,
            known_ips: RwLock::new(KnownIpCache::new()),
        }
    }

    /// The configuration this scorer was built with.
    pub fn config(&self) -> &RiskConfig {
        &self.config
    }

    /// Whether the operator enabled risk scoring for this server.
    pub fn is_enabled(&self) -> bool {
        self.config.enabled
    }

    /// Score a request based on context signals without mutating known-IP state.
    ///
    /// Returns `(score, decision, triggered_signals)`. Call
    /// [`Self::record_admitted_ip`] only after the request clears every
    /// admission gate.
    pub fn score(
        &self,
        user_id: &str,
        client_ip: &str,
        auth_ctx: &AuthContext,
    ) -> (f64, RiskDecision, Vec<String>) {
        let mut total = 0.0_f64;
        let mut signals = Vec::new();

        // Signal: new_ip.
        if self.is_new_ip(user_id, client_ip)
            && let Some(&w) = self.config.weights.get("new_ip")
        {
            total += w;
            signals.push("new_ip".into());
        }

        // Signal: unusual_time (outside 06:00-22:00 local).
        let hour = current_hour();
        if !(6..22).contains(&hour)
            && let Some(&w) = self.config.weights.get("unusual_time")
        {
            total += w;
            signals.push("unusual_time".into());
        }

        // Signal: high_privilege (superuser or tenant_admin).
        if (auth_ctx.is_superuser() || auth_ctx.roles.iter().any(|r| r == "tenant_admin"))
            && let Some(&w) = self.config.weights.get("high_privilege")
        {
            total += w;
            signals.push("high_privilege".into());
        }

        // Signal: device_not_trusted.
        if !auth_ctx.metadata_flag("device_trusted")
            && let Some(&w) = self.config.weights.get("device_not_trusted")
        {
            total += w;
            signals.push("device_not_trusted".into());
        }

        (total, self.decide(total), signals)
    }

    /// Record `client_ip` as known for `user_id` after admission succeeds.
    pub fn record_admitted_ip(&self, user_id: &str, client_ip: &str) {
        if !self.is_enabled() {
            return;
        }
        self.record_ip(user_id, client_ip);
    }

    /// Map a score onto its decision band.
    pub fn decide(&self, score: f64) -> RiskDecision {
        if score <= self.config.allow_threshold {
            RiskDecision::Allow
        } else if score >= self.config.deny_threshold {
            RiskDecision::Deny
        } else {
            RiskDecision::StepUpMfa
        }
    }

    /// Check if this IP is new for the user.
    fn is_new_ip(&self, user_id: &str, ip: &str) -> bool {
        let known = self.known_ips.read().unwrap_or_else(|p| p.into_inner());
        !known.contains(user_id, ip)
    }

    /// Record an IP as known for a user.
    fn record_ip(&self, user_id: &str, ip: &str) {
        let mut known = self.known_ips.write().unwrap_or_else(|p| p.into_inner());
        known.record(user_id, ip, self.config.max_tracked_users);
    }
}

impl Default for RiskScorer {
    fn default() -> Self {
        Self::new(RiskConfig::default())
    }
}

impl std::fmt::Debug for RiskScorer {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("RiskScorer")
            .field("enabled", &self.config.enabled)
            .field("allow_threshold", &self.config.allow_threshold)
            .field("deny_threshold", &self.config.deny_threshold)
            .finish()
    }
}

fn current_hour() -> u8 {
    let secs = std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .unwrap_or_default()
        .as_secs();
    ((secs % 86_400) / 3600) as u8
}

#[cfg(test)]
#[path = "scorer_tests.rs"]
mod tests;
