// SPDX-License-Identifier: BUSL-1.1

//! The per-outer-row step both LATERAL handlers share: run the correlated
//! inner scan and append the joined rows.

use crate::bridge::envelope::{ErrorCode, PhysicalPlan, Response, Status};
use crate::bridge::expr_eval::ComputedColumn;
use crate::bridge::scan_filter::ScanFilter;
use crate::data::executor::core_loop::CoreLoop;
use crate::data::executor::task::ExecutionTask;
use nodedb_physical::physical_plan::JoinProjection;

use super::inner_computed::extend_inner_row;
use super::on_subquery::OnSubqueryTests;
use nodedb_query::join_match::ProbeScratch;

use super::shared::{MAX_RESULT_ROWS, build_matching_row, build_row, inner_rows};

/// One outer row of a LATERAL join and the inner scan it correlates with.
pub(super) struct OuterRowJoin<'a> {
    /// The outer row's user-visible fields as a flat map.
    pub flat_outer: &'a [u8],
    /// The correlated inner scan. `None` when a correlation value is NULL or
    /// missing, so no inner row can match.
    pub inner_plan: Option<PhysicalPlan>,
    /// The evaluated entries of the inner SELECT list.
    pub inner_computed: &'a [ComputedColumn],
    /// The ON predicate each merged row must pass.
    pub join_filters: &'a [ScanFilter],
    /// The ON subqueries each merged row must pass.
    pub on_subqueries: &'a OnSubqueryTests<'a>,
    pub outer_alias: &'a str,
    pub lateral_alias: &'a str,
    pub projection: &'a [JoinProjection],
    pub left_join: bool,
}

/// Encode the inner scan's filter set.
pub(super) fn encode_inner_filters(filters: &[ScanFilter]) -> Result<Vec<u8>, ErrorCode> {
    zerompk::to_msgpack_vec(&filters).map_err(|e| ErrorCode::Internal {
        detail: format!("LATERAL inner filter serialization: {e}"),
    })
}

impl CoreLoop {
    /// Run `row`'s inner scan and append its joined rows to `result`. A merged
    /// row the ON predicate rejects is dropped. A LEFT join with no inner row
    /// left appends the outer row once with no inner fields.
    ///
    /// Each of these ends the join with an error response:
    /// - the inner scan responds with an error;
    /// - the inner payload does not decode;
    /// - an inner computed column fails to evaluate;
    /// - `result` would pass `MAX_RESULT_ROWS`.
    pub(super) fn lateral_join_outer_row(
        &mut self,
        task: &ExecutionTask,
        row: OuterRowJoin<'_>,
        result: &mut Vec<Vec<u8>>,
    ) -> Result<(), Response> {
        let inner_docs = match &row.inner_plan {
            None => Vec::new(),
            Some(plan) => {
                let resp = self.run_inline_plan(task, plan);
                if matches!(resp.status, Status::Error) {
                    return Err(resp);
                }
                inner_rows(resp.payload.as_ref(), plan)
                    .map_err(|error| self.response_error(task, ErrorCode::from(error)))?
            }
        };
        let crs = self.crs_context();
        let inner_docs = if row.inner_computed.is_empty() {
            inner_docs
        } else {
            inner_docs
                .iter()
                .map(|inner| {
                    extend_inner_row(
                        row.flat_outer,
                        inner,
                        row.outer_alias,
                        row.inner_computed,
                        &crs,
                    )
                })
                .collect::<crate::Result<Vec<_>>>()
                .map_err(|error| self.response_error(task, ErrorCode::from(error)))?
        };

        let mut push = |joined: Vec<u8>| -> Result<(), Response> {
            if result.len() >= MAX_RESULT_ROWS {
                return Err(self.response_error(
                    task,
                    ErrorCode::Unsupported {
                        detail: format!(
                            "LATERAL query exceeded the result cap of {MAX_RESULT_ROWS} rows; \
                             add a LIMIT or a more selective filter"
                        ),
                    },
                ));
            }
            result.push(joined);
            Ok(())
        };

        let mut matched = false;
        let mut scratch = ProbeScratch::default();
        for inner_body in &inner_docs {
            let joined = build_matching_row(
                row.flat_outer,
                inner_body.as_slice(),
                (row.outer_alias, row.lateral_alias),
                row.projection,
                (row.join_filters, row.on_subqueries),
                &crs,
                &mut scratch,
            )
            .map_err(|error| self.response_error(task, ErrorCode::from(error)))?;
            if let Some(joined) = joined {
                matched = true;
                push(joined)?;
            }
        }
        if !matched && row.left_join {
            push(
                build_row(
                    row.flat_outer,
                    None,
                    row.outer_alias,
                    row.lateral_alias,
                    row.projection,
                )
                .map_err(|error| self.response_error(task, ErrorCode::from(error)))?,
            )?;
        }
        Ok(())
    }
}
