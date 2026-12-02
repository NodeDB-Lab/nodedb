// SPDX-License-Identifier: BUSL-1.1

//! Nested-loop join execution.

use tracing::debug;

use crate::bridge::envelope::{ErrorCode, Response};
use crate::data::executor::core_loop::CoreLoop;
use crate::data::executor::deadline::DeadlineCheck;
use crate::data::executor::handlers::scan_budget::RowBudget;

use super::NestedLoopJoinParams;
use super::merge_join_docs_binary;
use super::side_rows::JoinSideSource;
use super::support::row_qualifier;

impl CoreLoop {
    /// Nested loop join: O(N×M) fallback for non-equi joins, theta joins,
    /// and cross joins where hash join can't operate.
    ///
    /// For each left row, iterates all right rows and evaluates the join
    /// condition. Supports inner/left/right/full join types.
    pub(in crate::data::executor) fn execute_nested_loop_join(
        &mut self,
        p: NestedLoopJoinParams<'_>,
    ) -> Response {
        let crs = self.crs_context();
        let NestedLoopJoinParams {
            task,
            tid,
            left_collection,
            right_collection,
            condition,
            join_type,
            limit,
            left_rls_filters,
            right_rls_filters,
            left_input,
            right_input,
            system_time,
        } = p;
        debug!(
            core = self.core_id,
            %left_collection,
            %right_collection,
            %join_type,
            "nested loop join"
        );

        // Each side reads every row under the per-query byte budget. A side
        // past it fails with `ResourcesExhausted` before the next side reads.
        let deadline = DeadlineCheck::for_task(task);
        let budget = self.query_tuning.max_scan_result_bytes;

        let left_docs = match self.join_side_rows(
            task,
            tid,
            JoinSideSource {
                collection: left_collection,
                input: left_input,
                rls_filters: left_rls_filters,
                system_time,
            },
            budget,
        ) {
            Ok(d) => d,
            Err(resp) => return *resp,
        };

        if deadline.expired_now() {
            return self.response_error(task, ErrorCode::DeadlineExceeded);
        }

        let right_docs = match self.join_side_rows(
            task,
            tid,
            JoinSideSource {
                collection: right_collection,
                input: right_input,
                rls_filters: right_rls_filters,
                system_time,
            },
            budget,
        ) {
            Ok(d) => d,
            Err(resp) => return *resp,
        };

        if deadline.expired_now() {
            return self.response_error(task, ErrorCode::DeadlineExceeded);
        }

        // Parse join condition predicates.
        let predicates: Vec<crate::bridge::scan_filter::ScanFilter> = if condition.is_empty() {
            Vec::new() // Cross join — no condition.
        } else {
            match zerompk::from_msgpack(condition) {
                Ok(f) => f,
                Err(e) => {
                    tracing::warn!(core = self.core_id, error = %e, "malformed join condition");
                    return self.response_error(
                        task,
                        ErrorCode::Internal {
                            detail: format!("join condition deserialization: {e}"),
                        },
                    );
                }
            }
        };

        let is_left = join_type == "left" || join_type == "full";
        let is_right = join_type == "right" || join_type == "full";

        // Bound the emitted output. A user `LIMIT n` caps the rows at `n`. A
        // no-LIMIT join charges each emitted row to the byte budget and fails
        // with `ResourcesExhausted` past it. A budget of 0 is unlimited.
        let probe_limit = limit;
        let mut output_budget = RowBudget::new(if limit == usize::MAX { budget } else { 0 });

        // Each side's columns are qualified with its bare collection name,
        // the name SQL qualifies them with.
        let database_id = task.request.database_id;
        let left_qualifier = row_qualifier(left_collection, database_id);
        let right_qualifier = row_qualifier(right_collection, database_id);

        let mut right_matched: Vec<bool> = vec![false; right_docs.len()];
        let mut results = Vec::new();

        for (_, left_bytes) in &left_docs {
            if deadline.expired() {
                return self.response_error(task, ErrorCode::DeadlineExceeded);
            }
            if results.len() >= probe_limit {
                break;
            }

            let mut left_matched = false;
            for (ri, (_, right_bytes)) in right_docs.iter().enumerate() {
                if deadline.expired() {
                    return self.response_error(task, ErrorCode::DeadlineExceeded);
                }
                if results.len() >= probe_limit {
                    break;
                }

                // Evaluate condition against merged row (binary).
                // Nested loop conditions reference prefixed fields (e.g., "left.id"),
                // so we must merge before evaluating.
                let passes = if predicates.is_empty() {
                    true // Cross join.
                } else {
                    let merged = match merge_join_docs_binary(
                        left_bytes,
                        Some(right_bytes),
                        left_qualifier,
                        right_qualifier,
                    ) {
                        Ok(row) => row,
                        Err(error) => return self.response_error(task, ErrorCode::from(error)),
                    };
                    match crate::bridge::scan_filter::ScanFilter::all_match_binary(
                        &predicates,
                        &merged,
                        &crs,
                    ) {
                        Ok(b) => b,
                        Err(e) => {
                            return self.response_error(task, ErrorCode::from(e));
                        }
                    }
                };

                if passes {
                    left_matched = true;
                    right_matched[ri] = true;
                    let row = match merge_join_docs_binary(
                        left_bytes,
                        Some(right_bytes),
                        left_qualifier,
                        right_qualifier,
                    ) {
                        Ok(row) => row,
                        Err(error) => return self.response_error(task, ErrorCode::from(error)),
                    };
                    if let Err(code) = output_budget.charge(row.len()) {
                        return self.response_error(task, code);
                    }
                    results.push(row);
                }
            }

            // LEFT/FULL: emit unmatched left rows, within the row limit.
            if !left_matched && is_left && results.len() < probe_limit {
                let row =
                    match merge_join_docs_binary(left_bytes, None, left_qualifier, right_qualifier)
                    {
                        Ok(row) => row,
                        Err(error) => return self.response_error(task, ErrorCode::from(error)),
                    };
                if let Err(code) = output_budget.charge(row.len()) {
                    return self.response_error(task, code);
                }
                results.push(row);
            }
        }

        // RIGHT/FULL: emit unmatched right rows.
        if is_right {
            for (ri, (_, right_bytes)) in right_docs.iter().enumerate() {
                if deadline.expired() {
                    return self.response_error(task, ErrorCode::DeadlineExceeded);
                }
                if results.len() >= probe_limit {
                    break;
                }
                if !right_matched[ri] {
                    let row =
                        match merge_join_docs_binary(&[], Some(right_bytes), "", right_qualifier) {
                            Ok(row) => row,
                            Err(error) => return self.response_error(task, ErrorCode::from(error)),
                        };
                    if let Err(code) = output_budget.charge(row.len()) {
                        return self.response_error(task, code);
                    }
                    results.push(row);
                }
            }
        }

        let payload = super::super::super::response_codec::encode_binary_rows(&results);
        self.response_with_payload(task, payload)
    }
}
