// SPDX-License-Identifier: BUSL-1.1

//! Distributed GROUP BY shuffle CONSUMER (`QueryOp::ShuffleAggregateConsume`).
//!
//! Reads a node-local staged frame file of partial-state rows
//! (`{<gb cols>, "__agg_state": <bytes>}`, one msgpack row per
//! `[u32 LE len][row-bytes]` frame — the same format `FrameStreamReader`
//! reads), re-derives each group key byte-identically to the accumulate path,
//! decodes and `merge_from`s the partial `GroupState`s into a consolidated
//! per-group map, then runs the shared `finalize_groups` tail.
//!
//! The merge core is factored into the free function [`merge_state_frames`] so
//! it is unit-testable without a live Data-Plane harness; the handler simply
//! pairs it with `finalize_groups`.

use std::collections::HashMap;
use std::path::Path;

use super::state_emit::AGG_STATE_FIELD;
use crate::bridge::envelope::{ErrorCode, Response};
use crate::data::executor::core_loop::CoreLoop;
use crate::data::executor::handlers::accum::GroupState;
use crate::data::executor::handlers::join::FrameStreamReader;
use crate::data::executor::task::ExecutionTask;
use nodedb_physical::physical_plan::{AggregateSpec, GroupKeySpec};
use nodedb_query::msgpack_scan;

/// The producer emits each group-key value as a flat row field named by its
/// `output_name` (see `state_emit::partial_state_rows`). Re-deriving the merge
/// key from those rows therefore keys every spec — bare column OR computed — on
/// its `output_name` as a plain field. For a bare column `output_name == field`,
/// so this is identical to keying on the original spec; for a computed key it
/// reads the already-evaluated value the producer folded in, yielding a
/// byte-identical key without needing the original document columns (which the
/// flat row no longer carries).
fn row_key_specs(group_by: &[GroupKeySpec]) -> Vec<GroupKeySpec> {
    group_by
        .iter()
        .map(|s| GroupKeySpec::column(s.output_name.clone()))
        .collect()
}

/// Merge every partial-state frame in `state_path` into a consolidated
/// `HashMap<group_key, GroupState>`.
///
/// For each frame row:
/// - the group key is rebuilt via `msgpack_scan::build_group_key` over
///   [`row_key_specs`] (each key read from its flat `output_name` field) —
///   byte-identical to the producer's accumulate-side key, so matching groups
///   from different producers collide on the same map entry;
/// - the `__agg_state` field bytes are decoded into a partial `GroupState` and
///   `merge_from`'d into the entry (or inserted as the first state).
///
/// A frame row missing `__agg_state`, or carrying a non-binary / undecodable
/// state, is a HARD error — never a silent drop — mirroring the frame-reader
/// truncation contract.
pub(in crate::data::executor) fn merge_state_frames(
    state_path: &Path,
    group_by: &[GroupKeySpec],
    // Accepted for an explicit spec-count contract at the call site and API
    // symmetry with `accumulate_groups`; the decoded states already carry one
    // accumulator per spec, so the merge needs no per-spec dispatch.
    _aggregates: &[AggregateSpec],
    crs: &nodedb_crs::CrsContext<'_>,
) -> crate::Result<HashMap<String, GroupState>> {
    let mut merged: HashMap<String, GroupState> = HashMap::new();
    let mut reader = FrameStreamReader::open(state_path)?;
    let row_keys = row_key_specs(group_by);

    while let Some(row) = reader.next_row()? {
        // Byte-identical group key reconstruction from the flat row fields.
        // `row_keys` are plain column specs (the producer already materialized
        // any computed key into a field), so this cannot divide by zero; the
        // `?` upholds the crate-wide contract without a reachable error path.
        let key = msgpack_scan::build_group_key(&row, &row_keys, crs)?;

        // Extract the `__agg_state` binary field through the row's object
        // format: the producer emits native tagged rows.
        let view = nodedb_types::ObjectView::new(&row).map_err(|e| crate::Error::Codec {
            detail: format!("shuffle-aggregate row is not an object: {e}"),
        })?;
        let state_value = view
            .get(AGG_STATE_FIELD)
            .map_err(|e| crate::Error::Codec {
                detail: format!("shuffle-aggregate `{AGG_STATE_FIELD}` decode: {e}"),
            })?
            .ok_or_else(|| crate::Error::Codec {
                detail: format!("shuffle-aggregate row missing `{AGG_STATE_FIELD}` field"),
            })?;
        let nodedb_types::Value::Bytes(state_bytes) = state_value else {
            return Err(crate::Error::Codec {
                detail: format!("shuffle-aggregate `{AGG_STATE_FIELD}` is not binary"),
            });
        };

        // The producer encodes GroupState as MessagePack.
        let state: GroupState =
            zerompk::from_msgpack(&state_bytes).map_err(|e| crate::Error::Codec {
                detail: format!("shuffle-aggregate partial-state decode: {e}"),
            })?;

        match merged.entry(key) {
            std::collections::hash_map::Entry::Occupied(mut o) => {
                o.get_mut().merge_from(state);
            }
            std::collections::hash_map::Entry::Vacant(v) => {
                v.insert(state);
            }
        }
    }

    Ok(merged)
}

/// Borrowed inputs to [`CoreLoop::execute_shuffle_aggregate`]: the staged
/// partial-state frame path plus the GROUP BY / aggregate / HAVING / sort
/// specs needed to merge and finalize it.
pub(in crate::data::executor) struct ShuffleAggregateParams<'a> {
    pub task: &'a ExecutionTask,
    pub state_path: &'a str,
    pub group_by: &'a [GroupKeySpec],
    pub aggregates: &'a [AggregateSpec],
    pub having: &'a [u8],
    pub limit: usize,
    pub sort_keys: &'a [nodedb_physical::physical_plan::SortKeySpec],
}

impl CoreLoop {
    /// Execute a `ShuffleAggregateConsume`: merge the staged partial states,
    /// then finalize / HAVING / sort / LIMIT via the shared finalize tail.
    pub(in crate::data::executor) fn execute_shuffle_aggregate(
        &mut self,
        params: ShuffleAggregateParams<'_>,
    ) -> Response {
        let ShuffleAggregateParams {
            task,
            state_path,
            group_by,
            aggregates,
            having,
            limit,
            sort_keys,
        } = params;

        let crs = self.crs_context();
        let merged = match merge_state_frames(Path::new(state_path), group_by, aggregates, &crs) {
            Ok(m) => m,
            Err(e) => {
                return self.response_error(task, ErrorCode::from(e));
            }
        };

        // Plain GROUP BY: no sub-groups in the shuffle path.
        match self.finalize_groups(super::streaming::finalize::FinalizeGroupsParams {
            groups: merged,
            sub_groups: HashMap::new(),
            group_by,
            aggregates,
            having,
            limit,
            sub_group_by: &[],
            sub_aggregates: &[],
            sort_keys,
        }) {
            Ok(payload) => self.response_with_payload(task, payload),
            Err(e) => self.response_error(task, ErrorCode::from(e)),
        }
    }
}

#[cfg(test)]
#[path = "shuffle_merge_tests.rs"]
mod tests;
