// SPDX-License-Identifier: BUSL-1.1

//! Filesystem naming for the CSR graph node-label checkpoint.
//!
//! The write path and the load path build every path through these helpers so
//! the two can never drift. A path divergence between writer and reader is
//! silent, and its symptom — labels that come back empty — is
//! indistinguishable from never having checkpointed at all.

/// Filename of the single file holding a core's whole label state.
pub(super) const GRAPH_LABEL_CKPT_STATE: &str = "STATE";

/// Canonical path for a core's graph node-label checkpoint directory.
///
/// The per-core subdir is required because `data_dir` is shared across all TPC
/// cores and a core only owns the CSR partitions routed to its vShards; without
/// it, cores would race-overwrite each other's file and every core but the last
/// would restore labels belonging to another core's partitions.
pub(crate) fn graph_label_ckpt_dir(
    data_dir: &std::path::Path,
    core_id: usize,
) -> std::path::PathBuf {
    data_dir
        .join("graph-label-ckpt")
        .join(format!("core-{core_id}"))
}

/// Path of the state file itself.
pub(crate) fn graph_label_ckpt_state_path(ckpt_dir: &std::path::Path) -> std::path::PathBuf {
    ckpt_dir.join(GRAPH_LABEL_CKPT_STATE)
}

#[cfg(test)]
#[path = "paths_tests.rs"]
mod tests;
