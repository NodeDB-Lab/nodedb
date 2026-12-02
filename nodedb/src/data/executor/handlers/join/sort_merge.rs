// SPDX-License-Identifier: BUSL-1.1

//! Sort-merge join execution.

use tracing::debug;

use super::merge_pairs::{
    CompositeTuples, LeftOnlyMode, MergeSpec, Pair, merge_pairs, rows_match_keys,
};
use super::null_aware_tuple::KeyTuple;
use super::side_rows::JoinSideSource;
use super::support::row_qualifier;
use super::{SortMergeJoinParams, merge_join_docs_binary};
use crate::bridge::envelope::{ErrorCode, Response};
use crate::data::executor::core_loop::CoreLoop;
use crate::data::executor::deadline::DeadlineCheck;
use crate::data::executor::handlers::scan_budget::RowBudget;

impl CoreLoop {
    pub(in crate::data::executor) fn execute_sort_merge_join(
        &mut self,
        p: SortMergeJoinParams<'_>,
    ) -> Response {
        let SortMergeJoinParams {
            task,
            tid,
            left_collection,
            right_collection,
            on,
            join_type,
            limit,
            pre_sorted,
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
            keys = on.len(),
            %join_type,
            pre_sorted,
            "sort-merge join"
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

        let left_keys: Vec<&str> = on.iter().map(|(l, _)| l.as_str()).collect();
        let right_keys: Vec<&str> = on.iter().map(|(_, r)| r.as_str()).collect();

        // Read route keys and key values once: O(n·keys·fields) instead of
        // O(n·log(n)·keys·fields).
        let left_match_keys = match rows_match_keys(&left_docs, &left_keys) {
            Ok(keys) => keys,
            Err(error) => return self.response_error(task, ErrorCode::from(error)),
        };
        if deadline.expired_now() {
            return self.response_error(task, ErrorCode::DeadlineExceeded);
        }
        let right_match_keys = match rows_match_keys(&right_docs, &right_keys) {
            Ok(keys) => keys,
            Err(error) => return self.response_error(task, ErrorCode::from(error)),
        };
        if deadline.expired_now() {
            return self.response_error(task, ErrorCode::DeadlineExceeded);
        }

        let is_left = join_type == "left" || join_type == "full";
        let is_right = join_type == "right" || join_type == "full";

        // Bound the emitted output. A user `LIMIT n` caps the pairs at `n`. A
        // no-LIMIT join charges each emitted row to the byte budget and fails
        // with `ResourcesExhausted` past it. A budget of 0 is unlimited.
        let mut output_budget = RowBudget::new(if limit == usize::MAX { budget } else { 0 });

        // Each side's columns are qualified with its bare collection name,
        // the name SQL qualifies them with.
        let database_id = task.request.database_id;
        let left_qualifier = row_qualifier(left_collection, database_id);
        let right_qualifier = row_qualifier(right_collection, database_id);

        let left_only = LeftOnlyMode::from_join_type(join_type).is_some();
        // `NOT IN` compares row-wise, NULL and incomparable pairs included,
        // so it needs each side's key tuples rather than its match keys.
        let composite =
            if LeftOnlyMode::from_join_type(join_type) == Some(LeftOnlyMode::AntiNullAware) {
                let tuples = |docs: &[(String, Vec<u8>)], keys: &[&str]| {
                    docs.iter()
                        .map(|(_, bytes)| KeyTuple::of_row(bytes, keys))
                        .collect::<Result<Vec<_>, _>>()
                };
                match (
                    tuples(&left_docs, &left_keys),
                    tuples(&right_docs, &right_keys),
                ) {
                    (Ok(left), Ok(right)) => Some(CompositeTuples { left, right }),
                    (Err(error), _) | (_, Err(error)) => {
                        return self.response_error(task, ErrorCode::from(error));
                    }
                }
            } else {
                None
            };
        let pairs = match merge_pairs(
            &left_match_keys,
            &right_match_keys,
            MergeSpec {
                left_only: LeftOnlyMode::from_join_type(join_type),
                is_left,
                is_right,
                limit,
                composite,
            },
        ) {
            Ok(pairs) => pairs,
            Err(error) => return self.response_error(task, ErrorCode::from(error)),
        };
        let mut results: Vec<Vec<u8>> = Vec::with_capacity(pairs.len());
        for pair in pairs {
            if deadline.expired() {
                return self.response_error(task, ErrorCode::DeadlineExceeded);
            }
            let merged = match pair {
                Pair::Matched(l, r) => merge_join_docs_binary(
                    &left_docs[l].1,
                    Some(&right_docs[r].1),
                    left_qualifier,
                    right_qualifier,
                ),
                // A semi or anti row carries only the left side's columns, as
                // the hash join emits it.
                Pair::LeftOnly(l) if left_only => {
                    merge_join_docs_binary(&left_docs[l].1, None, left_qualifier, "")
                }
                Pair::LeftOnly(l) => {
                    merge_join_docs_binary(&left_docs[l].1, None, left_qualifier, right_qualifier)
                }
                Pair::RightOnly(r) => {
                    merge_join_docs_binary(&[], Some(&right_docs[r].1), "", right_qualifier)
                }
            };
            let row = match merged {
                Ok(row) => row,
                Err(error) => return self.response_error(task, ErrorCode::from(error)),
            };
            if let Err(code) = output_budget.charge(row.len()) {
                return self.response_error(task, code);
            }
            results.push(row);
        }

        let payload = super::super::super::response_codec::encode_binary_rows(&results);
        self.response_with_payload(task, payload)
    }
}
