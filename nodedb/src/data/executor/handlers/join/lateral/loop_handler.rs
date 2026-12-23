// SPDX-License-Identifier: BUSL-1.1

//! `LateralLoop` handler: general nested-loop LATERAL for non-equi correlations.

use tracing::debug;

use crate::bridge::envelope::{ErrorCode, PhysicalPlan, Response, Status};
use crate::data::executor::core_loop::CoreLoop;
use crate::data::executor::response_codec;
use crate::data::executor::task::ExecutionTask;
use nodedb_physical::physical_plan::JoinProjection;

use super::inner::{OuterRowJoin, encode_inner_filters};
use super::inner_computed::decode_inner_computed;
use super::inner_order::{bind_outer_sort_keys, sort_keys_read_outer};
use super::outer_filter::bind_outer_values;
use super::shared::{build_scan_plan, correlation_value, outer_rows};
use crate::bridge::scan_filter::{FilterOp, ScanFilter, decode_scan_filters};

/// Parameters for `LateralLoop` execution.
pub struct LateralLoopParams<'a> {
    pub task: &'a ExecutionTask,
    pub tid: u64,
    pub outer_plan: &'a PhysicalPlan,
    pub outer_alias: &'a str,
    pub inner_collection: &'a str,
    pub inner_filters: &'a [u8],
    pub inner_rls_filters: &'a [u8],
    /// ORDER BY terms for each outer row's inner rows.
    pub inner_order_by: &'a [nodedb_physical::physical_plan::SortKeySpec],
    /// Maximum inner rows per outer row.
    pub inner_limit: usize,
    /// The evaluated inner entries, as msgpack `Vec<ComputedColumn>`.
    pub inner_computed: &'a [u8],
    pub correlation_predicates: &'a [(String, String)],
    pub lateral_alias: &'a str,
    pub projection: &'a [JoinProjection],
    /// The ON predicate over each merged row, as msgpack `ScanFilter`s.
    pub join_filters: &'a [u8],
    /// The ON subqueries of a LEFT join, each run once.
    pub on_subqueries: &'a [nodedb_physical::physical_plan::LateralOnSubquery],
    pub left_join: bool,
    pub outer_row_cap: usize,
    /// The scope every inner scan reads at.
    pub inner_system_time: nodedb_types::SystemTimeScope,
}

impl CoreLoop {
    pub(in crate::data::executor) fn execute_lateral_loop(
        &mut self,
        p: LateralLoopParams<'_>,
    ) -> Response {
        debug!(
            core = self.core_id,
            inner = %p.inner_collection,
            cap = p.outer_row_cap,
            "lateral loop"
        );

        let outer_resp = self.run_inline_plan(p.task, p.outer_plan);
        if matches!(outer_resp.status, Status::Error) {
            return outer_resp;
        }
        let outer_rows = match outer_rows(outer_resp.payload.as_ref(), p.outer_plan) {
            Ok(rows) => rows,
            Err(error) => return self.response_error(p.task, ErrorCode::from(error)),
        };

        if outer_rows.len() > p.outer_row_cap {
            return self.response_error(
                p.task,
                ErrorCode::Unsupported {
                    detail: format!(
                        "LATERAL query exceeded outer-row cap of {} rows; \
                         use a more selective outer filter",
                        p.outer_row_cap
                    ),
                },
            );
        }

        // A malformed filter payload is an error. Reading it as "no filter"
        // would join every inner row.
        let base_inner_filters = match decode_scan_filters(p.inner_filters, "LATERAL inner filter")
        {
            Ok(filters) => filters,
            Err(e) => return self.response_error(p.task, e),
        };
        if let Err(e) = decode_scan_filters(p.inner_rls_filters, "LATERAL inner RLS filter") {
            return self.response_error(p.task, e);
        }

        let inner_computed = match decode_inner_computed(p.inner_computed) {
            Ok(columns) => columns,
            Err(e) => return self.response_error(p.task, e),
        };
        let join_filters = match decode_scan_filters(p.join_filters, "LATERAL ON predicate") {
            Ok(filters) => filters,
            Err(e) => return self.response_error(p.task, e),
        };
        let on_subqueries = match self.lateral_on_subquery_tests(p.task, p.on_subqueries) {
            Ok(tests) => tests,
            Err(resp) => return resp,
        };

        // A sort key over an outer column binds to each outer row's value.
        let order_reads_outer = sort_keys_read_outer(p.inner_order_by);
        let mut result: Vec<Vec<u8>> = Vec::new();

        for outer in &outer_rows {
            // Bind any *Column filter ops (e.g. GtColumn for non-equi correlations)
            // that reference the outer row by substituting the actual runtime value.
            let mut corr_filters =
                match bind_outer_values(base_inner_filters.clone(), outer, p.outer_alias) {
                    Ok(filters) => filters,
                    Err(e) => return self.response_error(p.task, e),
                };

            let mut satisfiable = true;
            for (inner_col, outer_col) in p.correlation_predicates {
                match correlation_value(outer, outer_col) {
                    Ok(Some(value)) => corr_filters.push(ScanFilter {
                        field: inner_col.clone(),
                        op: FilterOp::Eq,
                        value,
                        clauses: Vec::new(),
                        expr: None,
                    }),
                    Ok(None) => {
                        satisfiable = false;
                        break;
                    }
                    Err(e) => return self.response_error(p.task, e),
                }
            }

            let bound_order_by;
            let order_by = if order_reads_outer {
                bound_order_by = match bind_outer_sort_keys(p.inner_order_by, outer, p.outer_alias)
                {
                    Ok(keys) => keys,
                    Err(error) => return self.response_error(p.task, ErrorCode::from(error)),
                };
                bound_order_by.as_slice()
            } else {
                p.inner_order_by
            };
            let inner_plan = if satisfiable {
                match encode_inner_filters(&corr_filters) {
                    Ok(filter_bytes) => match build_scan_plan(
                        p.task.request.database_id,
                        p.inner_collection,
                        filter_bytes,
                        p.inner_rls_filters.to_vec(),
                        order_by,
                        p.inner_limit,
                        p.inner_system_time,
                    ) {
                        Ok(plan) => Some(plan),
                        Err(code) => return self.response_error(p.task, code),
                    },
                    Err(code) => return self.response_error(p.task, code),
                }
            } else {
                None
            };

            let row = OuterRowJoin {
                flat_outer: &outer.body,
                inner_plan,
                inner_computed: &inner_computed,
                join_filters: &join_filters,
                on_subqueries: &on_subqueries,
                outer_alias: p.outer_alias,
                lateral_alias: p.lateral_alias,
                projection: p.projection,
                left_join: p.left_join,
            };
            if let Err(resp) = self.lateral_join_outer_row(p.task, row, &mut result) {
                return resp;
            }
        }

        let payload = response_codec::encode_binary_rows(&result);
        self.response_with_payload(p.task, payload)
    }
}
