// SPDX-License-Identifier: BUSL-1.1

//! Filesystem naming for the sync idempotency-gate checkpoint.
//!
//! The write path and the load path build every path through these helpers so
//! the two can never drift. A path divergence between writer and reader is
//! silent, and its symptom — a gate that comes back empty — is
//! indistinguishable from never having checkpointed at all.

/// Filename of the single file holding a core's whole gate state.
pub(super) const SYNC_HWM_CKPT_STATE: &str = "STATE";

/// Canonical path for a core's sync-HWM checkpoint directory.
///
/// The per-core subdir is required because `data_dir` is shared across all TPC
/// cores and the gate maps are per-core state; without it, cores would
/// race-overwrite each other's file and every core but the last would restore a
/// gate belonging to a different core.
pub(crate) fn sync_hwm_ckpt_dir(data_dir: &std::path::Path, core_id: usize) -> std::path::PathBuf {
    data_dir
        .join("sync-hwm-ckpt")
        .join(format!("core-{core_id}"))
}

/// Path of the state file itself.
pub(crate) fn sync_hwm_ckpt_state_path(ckpt_dir: &std::path::Path) -> std::path::PathBuf {
    ckpt_dir.join(SYNC_HWM_CKPT_STATE)
}

#[cfg(test)]
#[path = "paths_tests.rs"]
mod tests;
