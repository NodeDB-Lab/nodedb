// SPDX-License-Identifier: BUSL-1.1

//! Recursive CTE handler: iterative fixed-point execution.
//!
//! Reads every row of the collection once, then runs the recursion over
//! them ([`super::recursive_iterate`]). Passing `max_iterations` before the
//! fixed point is an error.

use nodedb_physical::physical_plan::{PhysicalPlan, RecursiveStep};
use nodedb_types::SystemTimeScope;

use crate::bridge::envelope::{ErrorCode, Response};
use crate::bridge::expr_eval::ComputedColumn;
use crate::bridge::scan_filter::decode_scan_filters;
use crate::data::executor::core_loop::CoreLoop;
use crate::data::executor::deadline::DeadlineCheck;
use crate::data::executor::task::ExecutionTask;

use super::join::JoinSideSource;
use super::recursive_iterate::{RecursionError, RecursionSpec, RecursiveRow, StepWork, iterate};

/// Parameters for [`CoreLoop::execute_recursive_scan`].
pub(in crate::data::executor) struct RecursiveScanParams<'a> {
    pub tid: u64,
    pub collection: &'a str,
    pub rls_filters: &'a [u8],
    pub base_filters: &'a [u8],
    pub recursive_filters: &'a [u8],
    pub join_link: Option<&'a (String, String)>,
    pub step: &'a RecursiveStep,
    pub max_iterations: usize,
    pub distinct: bool,
    pub limit: usize,
    /// The collection's rows, set by the coordinator when the read is not at
    /// the current committed state.
    pub input: Option<&'a PhysicalPlan>,
    /// The scope `collection` is read at.
    pub system_time: &'a SystemTimeScope,
}

impl CoreLoop {
    /// Execute a recursive CTE scan.
    ///
    /// 1. Read every row the policy admits, of whatever engine holds the
    ///    collection, under the scan byte budget.
    /// 2. Seed the working table with the rows `base_filters` match.
    /// 3. Join the collection to the working table through `join_link`. The
    ///    new rows are the next working table.
    /// 4. Repeat until no new rows. Past `max_iterations`, fail.
    pub(in crate::data::executor) fn execute_recursive_scan(
        &mut self,
        task: &ExecutionTask,
        params: RecursiveScanParams<'_>,
    ) -> Response {
        let RecursiveScanParams {
            tid,
            collection,
            rls_filters,
            base_filters,
            recursive_filters,
            join_link,
            step,
            max_iterations,
            distinct,
            limit,
            input,
            system_time,
        } = params;
        // Scan-quiesce gate.
        let _scan_guard = match self.acquire_scan_guard(task, tid, collection) {
            Ok(g) => g,
            Err(resp) => return resp,
        };

        let predicates = decode_scan_filters(base_filters, "recursive base filter").and_then(|b| {
            decode_scan_filters(recursive_filters, "recursive step filter").map(|r| (b, r))
        });
        let (base_preds, recursive_preds) = match predicates {
            Ok(predicates) => predicates,
            Err(e) => return self.response_error(task, e),
        };
        let step = match decode_step(step) {
            Ok(step) => step,
            Err(e) => return self.response_error(task, e),
        };

        // A collection past the budget fails loudly, never as a prefix.
        let budget = self.query_tuning.max_scan_result_bytes;
        let rows = match self.join_side_rows(
            task,
            tid,
            JoinSideSource {
                collection,
                input,
                rls_filters,
                system_time,
            },
            budget,
        ) {
            Ok(rows) => rows
                .into_iter()
                .map(|(id, body)| RecursiveRow { id, body })
                .collect::<Vec<_>>(),
            Err(resp) => return *resp,
        };

        let deadline = DeadlineCheck::for_task(task);
        let spec = RecursionSpec {
            base_preds: &base_preds,
            recursive_preds: &recursive_preds,
            join_link,
            step: &step,
            max_iterations,
            distinct,
            limit,
            budget_bytes: budget,
            deadline: &deadline,
        };
        let results = match iterate(&rows, &spec, &self.crs_context()) {
            Ok(results) => results,
            Err(e) => return self.response_error(task, recursion_error(collection, &deadline, e)),
        };

        tracing::debug!(
            core = self.core_id,
            %collection,
            total = results.len(),
            "recursive CTE: iteration complete"
        );

        // Build raw msgpack array from collected msgpack rows.
        let mut payload = Vec::with_capacity(results.iter().map(|r| r.len()).sum::<usize>() + 8);
        nodedb_query::msgpack_scan::write_array_header(&mut payload, results.len());
        for row in &results {
            payload.extend_from_slice(row);
        }
        self.response_with_payload(task, payload)
    }
}

/// Decode the plan's step into the work the iteration runs per row.
fn decode_step(step: &RecursiveStep) -> crate::Result<StepWork> {
    Ok(StepWork {
        collection_alias: step.collection_alias.clone(),
        working_alias: step.working_alias.clone(),
        filters: decode_scan_filters(&step.filters, "recursive joined-row filter")?,
        base_columns: decode_columns(&step.base_columns)?,
        step_columns: decode_columns(&step.step_columns)?,
    })
}

fn decode_columns(bytes: &[u8]) -> crate::Result<Vec<ComputedColumn>> {
    if bytes.is_empty() {
        return Ok(Vec::new());
    }
    zerompk::from_msgpack(bytes).map_err(|e| crate::Error::PlanError {
        detail: format!("recursive scan columns deserialization failed: {e}"),
    })
}

/// The error a stopped recursion answers.
fn recursion_error(collection: &str, deadline: &DeadlineCheck, error: RecursionError) -> ErrorCode {
    match error {
        RecursionError::Eval(e) => ErrorCode::from(e),
        RecursionError::Project(e) => ErrorCode::from(e),
        RecursionError::Decode(detail) => ErrorCode::Internal {
            detail: format!("recursive CTE row of '{collection}': {detail}"),
        },
        RecursionError::DepthExceeded { max_depth } => ErrorCode::RecursionDepthExceeded {
            cte_name: format!("recursive scan of {collection}"),
            max_depth,
        },
        RecursionError::OverBudget(code) => code,
        RecursionError::DeadlineExceeded => deadline.error_code(),
    }
}
