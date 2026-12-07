// SPDX-License-Identifier: BUSL-1.1

//! Extended `QueryOp` dispatch (partial/shuffle aggregates and LATERAL joins).

use crate::bridge::envelope::Response;
use nodedb_physical::physical_plan::{GroupKeySpec, QueryOp};

use crate::data::executor::core_loop::CoreLoop;
use crate::data::executor::handlers::{
    aggregate::{
        exec::AggregateExecInputs, shuffle_merge::ShuffleAggregateParams,
        state_emit::PartialAggregateStateParams,
    },
    join::lateral::{LateralLoopParams, LateralTopKParams},
};
use crate::data::executor::task::ExecutionTask;

impl CoreLoop {
    /// Dispatch partial/shuffle aggregate and LATERAL `QueryOp` variants.
    pub(super) fn dispatch_query_tail(
        &mut self,
        task: &ExecutionTask,
        tid: u64,
        op: &QueryOp,
    ) -> Response {
        match op {
            QueryOp::PartialAggregate {
                collection,
                group_by,
                aggregates,
                filters,
                rls_filters,
                system_time,
            } => {
                // Lift plain column-name keys to bare-column specs for the shared executor.
                let group_specs: Vec<GroupKeySpec> = group_by
                    .iter()
                    .map(|s| GroupKeySpec::column(s.as_str()))
                    .collect();
                self.execute_aggregate(AggregateExecInputs {
                    task,
                    tid,
                    collection: collection.as_str(),
                    input: None,
                    system_time: *system_time,
                    group_by: &group_specs,
                    aggregates,
                    filters,
                    rls_filters,
                    having: &[],
                    limit: usize::MAX,
                    sub_group_by: &[],
                    sub_aggregates: &[],
                    grouping_sets: &[],
                    sort_keys: &[],
                })
            }

            QueryOp::PartialAggregateState {
                collection,
                input,
                group_by,
                aggregates,
                filters,
                rls_filters,
                system_time,
            } => self.execute_partial_aggregate_state(PartialAggregateStateParams {
                task,
                tid,
                collection: collection.as_str(),
                input: input.as_deref(),
                system_time: *system_time,
                group_by,
                aggregates,
                filters,
                rls_filters,
            }),

            QueryOp::ShuffleAggregateConsume {
                state_path,
                group_by,
                aggregates,
                having,
                limit,
                sort_keys,
            } => {
                // Lift plain column-name keys to bare-column specs for merge + finalize.
                let group_specs: Vec<GroupKeySpec> = group_by
                    .iter()
                    .map(|s| GroupKeySpec::column(s.as_str()))
                    .collect();
                self.execute_shuffle_aggregate(ShuffleAggregateParams {
                    task,
                    state_path,
                    group_by: &group_specs,
                    aggregates,
                    having,
                    limit: *limit,
                    sort_keys,
                })
            }

            QueryOp::LateralTopK {
                outer_plan,
                outer_alias,
                inner_collection,
                inner_filters,
                inner_rls_filters,
                inner_order_by,
                inner_limit,
                inner_computed,
                correlation_keys,
                lateral_alias,
                projection,
                join_filters,
                on_subqueries,
                left_join,
                inner_system_time,
            } => self.execute_lateral_top_k(LateralTopKParams {
                task,
                tid,
                outer_plan,
                outer_alias,
                inner_collection: inner_collection.as_str(),
                inner_filters,
                inner_rls_filters,
                inner_order_by,
                inner_limit: *inner_limit,
                inner_computed,
                correlation_keys,
                lateral_alias,
                projection,
                join_filters,
                on_subqueries,
                left_join: *left_join,
                inner_system_time: *inner_system_time,
            }),

            QueryOp::LateralLoop {
                outer_plan,
                outer_alias,
                inner_collection,
                inner_filters,
                inner_rls_filters,
                inner_order_by,
                inner_limit,
                inner_computed,
                correlation_predicates,
                lateral_alias,
                projection,
                join_filters,
                on_subqueries,
                left_join,
                outer_row_cap,
                inner_system_time,
            } => self.execute_lateral_loop(LateralLoopParams {
                task,
                tid,
                outer_plan,
                outer_alias,
                inner_collection: inner_collection.as_str(),
                inner_filters,
                inner_rls_filters,
                inner_order_by,
                inner_limit: *inner_limit,
                inner_computed,
                correlation_predicates,
                lateral_alias,
                projection,
                join_filters,
                on_subqueries,
                left_join: *left_join,
                outer_row_cap: *outer_row_cap,
                inner_system_time: *inner_system_time,
            }),

            _ => self.response_error(
                task,
                super::query::coordinator_only_error("unexpected QueryOp variant in tail dispatch"),
            ),
        }
    }
}
