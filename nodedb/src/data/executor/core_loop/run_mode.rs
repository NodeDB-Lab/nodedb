// SPDX-License-Identifier: BUSL-1.1

//! How the plan running now is run.

/// Modes a wrapper sets for the length of one plan run. A nested run keeps
/// the modes of the run around it.
#[derive(Default)]
pub(in crate::data::executor) struct RunMode {
    /// Set inside `QueryOp::UnbudgetedScan`, for coordinator-spilled inputs:
    /// scans have no byte budget.
    pub(in crate::data::executor) unbudgeted_scan: bool,
    /// Set inside an inline plan. The plan answers its caller, so one
    /// response holds every row and no partial chunk leaves the core.
    pub(in crate::data::executor) inline: bool,
}
