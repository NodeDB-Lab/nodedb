// SPDX-License-Identifier: BUSL-1.1

//! Calvin EXPLAIN preamble row generation.
//!
//! Prepends a Calvin-specific preamble row to EXPLAIN output when the task
//! set spans multiple vShards or when best-effort non-atomic dispatch is active.

use crate::control::planner::calvin::cross_shard_mode::CrossShardTxnMode;
use crate::control::planner::calvin::dispatch::classify_dispatch;
use crate::control::planner::calvin::types::DispatchClass;
use nodedb_physical::physical_task::PhysicalTask;

/// Generate the Calvin dispatch preamble row for EXPLAIN output.
///
/// Returns `None` when:
/// - The task set is single-shard (standard dispatch, no Calvin preamble needed).
///
/// Returns `Some(String)` with a human-readable preamble for:
/// - `MultiShard` + `Strict` + static path
/// - `MultiShard` + `Strict` + dependent-read (OLLP)
/// - `MultiShard` + `BestEffortNonAtomic`
///
/// The `predicted_read_set_size` parameter is used only for the dependent-read
/// variant; pass `None` for the static path.
pub fn calvin_explain_preamble(
    tasks: &[PhysicalTask],
    mode: CrossShardTxnMode,
    predicted_read_set_size: Option<usize>,
) -> Option<String> {
    // EXPLAIN classifies by writes alone (no session read-set at plan time).
    let class = classify_dispatch(tasks, &std::collections::BTreeSet::new());
    match class {
        DispatchClass::SingleShard { .. } => None,
        DispatchClass::MultiShard { vshards } => {
            let vshard_list = format!(
                "[{}]",
                vshards
                    .iter()
                    .map(|v| v.to_string())
                    .collect::<Vec<_>>()
                    .join(", ")
            );

            let sequencer_note = "epoch: <assigned by sequencer at admission> | \
                                  position: <assigned by sequencer>";

            let preamble = match mode {
                CrossShardTxnMode::Strict => {
                    if let Some(read_set_size) = predicted_read_set_size {
                        format!(
                            "Calvin dependent-read dispatch (OLLP) | vshards: {vshard_list} | \
                             predicted_read_set_size: {read_set_size} | mode: strict | \
                             {sequencer_note}"
                        )
                    } else {
                        format!(
                            "Calvin static dispatch | vshards: {vshard_list} | mode: strict | \
                             {sequencer_note}"
                        )
                    }
                }
                CrossShardTxnMode::BestEffortNonAtomic => {
                    format!(
                        "Best-effort multi-shard dispatch [NON-ATOMIC] | vshards: {vshard_list} | \
                         mode: best_effort_non_atomic | {sequencer_note}"
                    )
                }
            };
            Some(preamble)
        }
    }
}

#[cfg(test)]
#[path = "explain_tests.rs"]
mod tests;
