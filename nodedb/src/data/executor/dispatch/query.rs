// SPDX-License-Identifier: BUSL-1.1

//! Dispatch for QueryOp variants (aggregates, joins, recursive scans, facets).

use crate::bridge::envelope::Response;
use nodedb_physical::physical_plan::{GroupKeySpec, QueryOp};

use crate::data::executor::core_loop::CoreLoop;
use crate::data::executor::handlers::join::{
    HashJoinParams, JoinParams, NestedLoopJoinParams, ShuffleJoinInputs, SortMergeJoinParams,
    lateral::{LateralLoopParams, LateralTopKParams},
};
use crate::data::executor::task::ExecutionTask;

impl CoreLoop {
    pub(super) fn dispatch_query(
        &mut self,
        task: &ExecutionTask,
        tid: u64,
        op: &QueryOp,
    ) -> Response {
        match op {
            QueryOp::Aggregate {
                collection,
                input,
                group_by,
                aggregates,
                filters,
                system_time,
                having,
                limit,
                sub_group_by,
                sub_aggregates,
                grouping_sets,
                sort_keys,
                group_key_aliases,
            } => {
                let response = self.execute_aggregate(
                    crate::data::executor::handlers::aggregate::exec::AggregateExecInputs {
                        task,
                        tid,
                        collection: collection.as_str(),
                        input: input.as_deref(),
                        system_time: *system_time,
                        group_by,
                        aggregates,
                        filters,
                        having,
                        limit: *limit,
                        sub_group_by,
                        sub_aggregates,
                        grouping_sets,
                        sort_keys,
                    },
                );
                // Every aggregate path finalizes, filters, sorts, and cuts
                // under the keys' row names. The aliases apply to the final
                // rows, so a derived table or an outer query reads them.
                let renames = crate::util::row_rename::group_key_renames(
                    group_by,
                    group_key_aliases,
                    aggregates,
                );
                if renames.is_empty() || response.status != crate::bridge::envelope::Status::Ok {
                    return response;
                }
                match crate::util::row_rename::rename_row_keys(response.payload.as_bytes(), &renames)
                {
                    Ok(payload) => crate::bridge::envelope::Response {
                        payload: crate::bridge::envelope::Payload::from_vec(payload),
                        ..response
                    },
                    Err(e) => self.response_error(task, e),
                }
            }

            QueryOp::Exchange(_) => self.response_error(
                task,
                crate::bridge::envelope::ErrorCode::Internal {
                    detail: "Exchange must be resolved by the coordinator before dispatch"
                        .to_string(),
                },
            ),

            QueryOp::UnbudgetedScan(inner) => {
                let prev = self.unbudgeted_scan;
                self.unbudgeted_scan = true;
                let resp = self.execute_plan(task, inner);
                self.unbudgeted_scan = prev;
                resp
            }

            QueryOp::PostProcess { .. } => self.response_error(
                task,
                crate::bridge::envelope::ErrorCode::Internal {
                    detail: "PostProcess must be resolved by the coordinator (gathered and \
                             lowered to a ProviderScan) before dispatch"
                        .to_string(),
                },
            ),

            QueryOp::SetOp { .. } => self.response_error(
                task,
                crate::bridge::envelope::ErrorCode::Internal {
                    detail: "SetOp must be resolved by the coordinator (materialized and \
                             merged into a ProviderScan) before dispatch"
                        .to_string(),
                },
            ),

            QueryOp::ProviderScan {
                rows,
                filters,
                projection,
                computed_columns,
                window_functions,
                sort_keys,
                limit,
                offset,
                distinct,
                spill_path,
                ..
            } => self.execute_provider_scan(
                task,
                crate::data::executor::handlers::provider_scan::ProviderScanParams {
                    rows_bytes: rows,
                    spill_path: spill_path.as_deref(),
                    filters_bytes: filters,
                    projection,
                    computed_columns_bytes: computed_columns,
                    window_functions_bytes: window_functions,
                    sort_keys,
                    limit: *limit,
                    offset: *offset,
                    distinct: *distinct,
                },
            ),

            QueryOp::HashJoin {
                left_collection,
                right_collection,
                left_alias,
                right_alias,
                on,
                join_type,
                limit,
                projection,
                computed_projection,
                join_filters,
                post_filters,
                left_input,
                right_input,
                left_bitmap,
                right_bitmap,
                left_rls_filters,
                right_rls_filters,
                left_scan_filters,
                right_scan_filters,
                ..
            } => self.execute_hash_join(HashJoinParams {
                join: JoinParams {
                    task,
                    on,
                    join_type,
                    limit: *limit,
                    projection,
                    computed_projection_bytes: computed_projection,
                    join_filter_bytes: join_filters,
                    post_filter_bytes: post_filters,
                },
                tid,
                left_collection: left_collection.as_str(),
                right_collection: right_collection.as_str(),
                left_alias: left_alias.as_deref(),
                right_alias: right_alias.as_deref(),
                left_input: left_input.as_deref(),
                right_input: right_input.as_deref(),
                left_bitmap: left_bitmap.as_deref(),
                right_bitmap: right_bitmap.as_deref(),
                left_rls_filters,
                right_rls_filters,
                left_scan_filters,
                right_scan_filters,
            }),

            QueryOp::ShuffleJoinConsume {
                build_path,
                probe_path,
                on,
                join_type,
                limit,
                probe_qualifier,
                index_qualifier,
            } => {
                // Reconstruct the borrowed `JoinParams` from the owned plan
                // fields. `projection` / `post_filter_bytes` are empty: a
                // shuffle-join consumer runs the bare grace join over the two
                // staged sides and emits the joined rows; any post-projection /
                // post-filter is applied by the coordinator on the gathered
                // union, not per-part. `on` / `join_type` borrow straight from
                // the plan.
                let join = JoinParams {
                    task,
                    on,
                    join_type,
                    limit: *limit,
                    projection: &[],
                    computed_projection_bytes: &[],
                    join_filter_bytes: &[],
                    post_filter_bytes: &[],
                };
                let inputs = ShuffleJoinInputs {
                    build_path: std::path::PathBuf::from(build_path),
                    probe_path: std::path::PathBuf::from(probe_path),
                    probe_qualifier: probe_qualifier.clone(),
                    index_qualifier: index_qualifier.clone(),
                };
                // Same memory budget source the local hash-join path uses
                // (`execute_hash_join`): the per-query scan-result byte budget.
                let budget = self.query_tuning.max_scan_result_bytes;
                self.execute_shuffle_join(&join, inputs, budget)
            }

            QueryOp::NestedLoopJoin {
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
            } => self.execute_nested_loop_join(NestedLoopJoinParams {
                task,
                tid,
                left_collection: left_collection.as_str(),
                right_collection: right_collection.as_str(),
                condition,
                join_type,
                limit: *limit,
                left_rls_filters,
                right_rls_filters,
                left_input: left_input.as_deref(),
                right_input: right_input.as_deref(),
                system_time,
            }),

            QueryOp::SortMergeJoin {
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
            } => self.execute_sort_merge_join(SortMergeJoinParams {
                task,
                tid,
                left_collection: left_collection.as_str(),
                right_collection: right_collection.as_str(),
                on,
                join_type,
                limit: *limit,
                pre_sorted: *pre_sorted,
                left_rls_filters,
                right_rls_filters,
                left_input: left_input.as_deref(),
                right_input: right_input.as_deref(),
                system_time,
            }),

            QueryOp::RecursiveScan {
                collection,
                base_filters,
                recursive_filters,
                join_link,
                max_iterations,
                distinct,
                limit,
                system_time,
            } => self.execute_recursive_scan(
                task,
                crate::data::executor::handlers::recursive::RecursiveScanParams {
                    tid,
                    collection: collection.as_str(),
                    base_filters,
                    recursive_filters,
                    join_link: join_link.as_ref(),
                    max_iterations: *max_iterations,
                    distinct: *distinct,
                    limit: *limit,
                    system_time,
                },
            ),

            QueryOp::RecursiveValue {
                cte_name,
                columns,
                init_exprs,
                step_exprs,
                condition,
                max_depth,
                distinct,
            } => self.execute_recursive_value(
                task,
                crate::data::executor::handlers::recursive_value::RecursiveValueParams {
                    cte_name,
                    columns,
                    init_exprs,
                    step_exprs,
                    condition: condition.as_deref(),
                    max_depth: *max_depth,
                    distinct: *distinct,
                },
            ),

            QueryOp::FacetCounts {
                collection,
                filters,
                fields,
                limit_per_facet,
                system_time,
            } => self.execute_facet_counts(
                task,
                crate::data::executor::handlers::facet::FacetCountsParams {
                    tid,
                    collection: collection.as_str(),
                    filter_bytes: filters,
                    fields,
                    limit_per_facet: *limit_per_facet,
                    system_time,
                },
            ),

            QueryOp::PartialAggregate {
                collection,
                group_by,
                aggregates,
                filters,
                system_time,
            } => {
                // This variant still carries plain column-name keys; lift them
                // to bare-column specs for the shared executor entry point.
                let group_specs: Vec<GroupKeySpec> = group_by
                    .iter()
                    .map(|s| GroupKeySpec::column(s.as_str()))
                    .collect();
                self.execute_aggregate(
                    crate::data::executor::handlers::aggregate::exec::AggregateExecInputs {
                        task,
                        tid,
                        collection: collection.as_str(),
                        input: None,
                        system_time: *system_time,
                        group_by: &group_specs,
                        aggregates,
                        filters,
                        having: &[],
                        limit: usize::MAX,
                        sub_group_by: &[],
                        sub_aggregates: &[],
                        grouping_sets: &[],
                        sort_keys: &[],
                    },
                )
            }

            QueryOp::PartialAggregateState {
                collection,
                input,
                group_by,
                aggregates,
                filters,
                system_time,
            } => self.execute_partial_aggregate_state(
                crate::data::executor::handlers::aggregate::state_emit::PartialAggregateStateParams {
                    task,
                    tid,
                    collection: collection.as_str(),
                    input: input.as_deref(),
                    system_time: *system_time,
                    group_by,
                    aggregates,
                    filters,
                },
            ),

            QueryOp::ShuffleAggregateConsume {
                state_path,
                group_by,
                aggregates,
                having,
                limit,
                sort_keys,
            } => {
                // This variant still carries plain column-name keys; lift them
                // to bare-column specs for the consumer's merge + finalize.
                let group_specs: Vec<GroupKeySpec> = group_by
                    .iter()
                    .map(|s| GroupKeySpec::column(s.as_str()))
                    .collect();
                self.execute_shuffle_aggregate(
                    crate::data::executor::handlers::aggregate::shuffle_merge::ShuffleAggregateParams {
                        task,
                        state_path,
                        group_by: &group_specs,
                        aggregates,
                        having,
                        limit: *limit,
                        sort_keys,
                    },
                )
            }

            QueryOp::LateralTopK {
                outer_plan,
                outer_alias,
                inner_collection,
                inner_filters,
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
        }
    }
}
