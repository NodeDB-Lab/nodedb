// SPDX-License-Identifier: BUSL-1.1

//! Aggregated report from `verify_and_repair`.
//!
//! Consumed by `main.rs` at the `CatalogSanityCheck` phase:
//! clean reports log at INFO and advance; reports where
//! `is_acceptable == false` trigger `shared.startup.fail()`
//! and abort startup.

use std::collections::HashMap;
use std::fmt;
use std::time::Duration;

use super::divergence::Divergence;

/// Per-registry count of divergences + how many were repaired.
#[derive(Debug, Clone, Default)]
pub struct RegistryDivergenceCount {
    pub detected: usize,
    pub repaired: usize,
}

/// Full outcome of the catalog sanity check.
#[derive(Debug, Clone)]
pub struct VerifyReport {
    /// `true` if the applied-index gate passed.
    pub applied_index_ok: bool,
    /// Raw gap observed by the applied-index gate (0 if no gap).
    pub applied_index_gap: u64,
    /// Cross-table referential integrity violations that the
    /// self-heal pass could not repair (primary row gone, catalog
    /// write failed, or a divergence kind without a reconstruction
    /// rule). Anything left here still aborts startup.
    pub integrity_violations: Vec<Divergence>,
    /// Count of `OrphanRow` integrity violations the self-heal pass
    /// repaired by reconstructing `StoredOwner` entries from the
    /// surviving primary rows' in-band `owner` fields. Surfaced in
    /// metrics and the log line so operators can tell "we saw an
    /// orphan and silently healed it" apart from "no orphan was ever
    /// present".
    pub integrity_repaired: usize,
    /// Per-registry divergence counts. The verify path attempts
    /// repair (swap-in fresh re-load) and records whether it
    /// succeeded.
    pub registry_divergences: HashMap<&'static str, RegistryDivergenceCount>,
    /// Whether the repair pass succeeded on every registry it
    /// attempted to fix. `false` here means a second re-load
    /// still showed divergence — a real bug that needs
    /// operator attention.
    pub all_repairs_ok: bool,
    /// Total wall-clock spent in the sanity check.
    pub elapsed: Duration,
}

impl VerifyReport {
    /// An acceptable report has:
    /// - Passed the applied-index gate
    /// - Zero integrity violations (redb is self-consistent)
    /// - Every registry divergence was repaired
    pub fn is_acceptable(&self) -> bool {
        self.applied_index_ok && self.integrity_violations.is_empty() && self.all_repairs_ok
    }

    /// Total divergences detected across every registry.
    pub fn total_registry_divergences(&self) -> usize {
        self.registry_divergences.values().map(|c| c.detected).sum()
    }

    /// Total divergences successfully repaired.
    pub fn total_registry_repairs(&self) -> usize {
        self.registry_divergences.values().map(|c| c.repaired).sum()
    }
}

impl fmt::Display for VerifyReport {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(
            f,
            "catalog_sanity: applied_index_ok={} gap={} integrity_violations={} \
             integrity_repaired={} registry_divergences={} repaired={} \
             all_repairs_ok={} elapsed={:?}",
            self.applied_index_ok,
            self.applied_index_gap,
            self.integrity_violations.len(),
            self.integrity_repaired,
            self.total_registry_divergences(),
            self.total_registry_repairs(),
            self.all_repairs_ok,
            self.elapsed
        )?;
        for v in &self.integrity_violations {
            write!(f, "\n  integrity: {v}")?;
        }
        for (name, count) in &self.registry_divergences {
            if count.detected > 0 {
                write!(
                    f,
                    "\n  registry {name}: {} detected, {} repaired",
                    count.detected, count.repaired
                )?;
            }
        }
        Ok(())
    }
}

#[cfg(test)]
#[path = "report_tests.rs"]
mod tests;
