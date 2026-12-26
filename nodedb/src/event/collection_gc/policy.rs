// SPDX-License-Identifier: BUSL-1.1

//! Retention-window resolution for the collection GC sweeper.
//!
//! Resolution order (highest precedence first):
//!
//! 1. Per-tenant `tenant_config.deactivated_collection_retention_days`
//!    — an operator override set via `ALTER TENANT ... SET ...`.
//! 2. System-wide `server.retention.deactivated_collection_retention_days`.
//!
//! The resolver is pure (no I/O); the sweeper supplies the inputs.

use std::time::Duration;

use crate::control::security::catalog::StoredCollection;

/// Outcome of evaluating a single soft-deleted collection against its
/// retention policy.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum PurgeDecision {
    /// Retention has elapsed; propose `PurgeCollection`.
    Purge,
    /// Still within retention; skip this sweep, re-evaluate next tick.
    Wait { remaining: Duration },
    /// Stored row is active (defensive: sweeper should have filtered
    /// these out, but treat as not-purgable for safety).
    NotDeactivated,
    /// Deactivated, but `deactivated_at_ns` is the sentinel `0` — either
    /// dropped before this field existed, or (defensively) some other path
    /// that never stamped it. Drop time is unknown, so the row is never
    /// purgable until the sweeper adopts a first-observed time for it.
    AdoptDeactivationTime,
}

/// Resolve whether `coll` should be purged given the `now` wall-clock
/// time (Unix-epoch nanoseconds) and the effective retention window.
pub fn resolve_retention(
    coll: &StoredCollection,
    now_ns: u64,
    retention: Duration,
) -> PurgeDecision {
    if coll.is_active {
        return PurgeDecision::NotDeactivated;
    }
    if coll.deactivated_at_ns == 0 {
        return PurgeDecision::AdoptDeactivationTime;
    }
    let retention_ns = u64::try_from(retention.as_nanos()).unwrap_or(u64::MAX);
    let purge_at = coll.deactivated_at_ns.saturating_add(retention_ns);
    if now_ns >= purge_at {
        PurgeDecision::Purge
    } else {
        PurgeDecision::Wait {
            remaining: Duration::from_nanos(purge_at - now_ns),
        }
    }
}

#[cfg(test)]
#[path = "policy_tests.rs"]
mod tests;
