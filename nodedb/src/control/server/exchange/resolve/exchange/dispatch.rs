// SPDX-License-Identifier: BUSL-1.1

//! Match dispatcher for pass 2: routes each `Exchange` / join / post-process
//! plan shape to its concern-specific resolver.

use nodedb_physical::physical_plan::{ExchangeMode, ExchangeOp, PhysicalPlan, QueryOp};

use crate::control::server::exchange::read_scope::ReadScope;
use crate::control::server::exchange::resolve::capture::DistributedReadCapture;
use crate::control::state::SharedState;

use super::aggregate_input_arm::AggregateFields;
use super::entry::Resolved;
use super::hash_join_arm::HashJoinFields;
use super::post_process_arm::PostProcessFields;
use super::{
    aggregate_input_arm, by_name_join_arm, gather_arm, hash_join_arm, lateral_arm,
    post_process_arm, set_op_arm, shuffle_arm,
};

/// Resolve any `Exchange` nodes in `plan`.
///
/// - Root-level `Gather` → gather all vShards, return `Resolved::Gathered`.
/// - `Broadcast` nested inside a `HashJoin` input → gather the child, embed
///   its rows as `ProviderScan{None, rows}`, return `Resolved::Plan`.
/// - Root-level `Shuffle` wrapping a `HashJoin` → orchestrate a cross-node
///   grace hash join, return `Resolved::Gathered`. `Shuffle` as a join input is
///   a typed error.
/// - `Aggregate{input: Some}` → materialize the child on the coordinator and
///   embed it as `ProviderScan{None, rows}`, return `Resolved::Plan`.
/// - `SetOp{inputs, op, columns}` → materialize every branch, merge with `op`
///   by each branch's column positions, and
///   embed as `ProviderScan{None, rows}`, return `Resolved::Plan`.
/// - `LateralTopK` / `LateralLoop` whose outer plan only the coordinator can
///   run → materialize the outer plan and embed it as `ProviderScan{None,
///   rows}`, return `Resolved::Plan`.
/// - Anything else → `Resolved::Plan` unchanged.
///
/// `captures` accumulates one [`DistributedReadCapture`] per base collection an
/// in-transaction distributed read observes: build/right sides push at their
/// gather points in [`crate::control::server::exchange::resolve::join_input::gather_join_build_side`]
/// / [`crate::control::server::exchange::resolve::join_input::resolve_join_input`],
/// the probe/single side pushes in the root Gather arm here. Only the outermost
/// root arm returning `Resolved::Gathered` `mem::take`s the accumulator, so
/// every base collection is captured exactly once and taken exactly once at the
/// true root; a nested `Exchange` that itself resolves to `Gathered` returns its
/// already-taken captures up unchanged.
pub(in crate::control::server::exchange::resolve) async fn resolve_exchange(
    state: &SharedState,
    ctx: ReadScope<'_>,
    plan: PhysicalPlan,
    captures: &mut Vec<DistributedReadCapture>,
) -> crate::Result<Resolved> {
    match plan {
        PhysicalPlan::Query(QueryOp::UnbudgetedScan(inner)) => {
            match Box::pin(resolve_exchange(state, ctx, *inner, captures)).await? {
                Resolved::Plan(p, caps) => Ok(Resolved::Plan(
                    Box::new(PhysicalPlan::Query(QueryOp::UnbudgetedScan(p))),
                    caps,
                )),
                other @ (Resolved::Gathered(..) | Resolved::Stream(..)) => Ok(other),
            }
        }

        // Root-level Gather: fan child to all vShards and merge. First resolve any
        // Exchange{Broadcast} nodes nested inside the child (e.g. a HashJoin's
        // build side) so the plan fanned to cores is self-contained — no
        // Exchange node can reach a Data-Plane core.
        PhysicalPlan::Query(QueryOp::Exchange(ExchangeOp {
            child,
            mode: ExchangeMode::Gather { as_aggregate },
        })) => gather_arm::resolve_gather(state, ctx, *child, as_aggregate, captures).await,

        // Root-level Broadcast: unusual but treat as Gather without merge.
        PhysicalPlan::Query(QueryOp::Exchange(ExchangeOp {
            child,
            mode: ExchangeMode::Broadcast,
        })) => gather_arm::resolve_broadcast(state, ctx, *child, captures).await,

        // Root-level Shuffle: orchestrate a real cross-node grace hash join.
        // The child must be a `QueryOp::HashJoin` (shuffle wraps a complete hash
        // join); `resolve::shuffle` validates that, fans producers + consumers,
        // and returns the merged join rows as `Resolved::Gathered`.
        PhysicalPlan::Query(QueryOp::Exchange(ExchangeOp {
            child,
            mode: ExchangeMode::Shuffle { keys, num_parts },
        })) => shuffle_arm::resolve_shuffle(state, ctx, captures, *child, keys, num_parts).await,

        // Root-level ShuffleAggregate: orchestrate a real cross-node distributed
        // GROUP BY shuffle. The child must be a `QueryOp::Aggregate` (shuffle
        // wraps a complete aggregate); `resolve::shuffle_aggregate` validates
        // that, fans the partial-state producers + per-part consumers, and
        // returns the merged finalized rows as `Resolved::Gathered`.
        PhysicalPlan::Query(QueryOp::Exchange(ExchangeOp {
            child,
            mode: ExchangeMode::ShuffleAggregate { keys, num_parts },
        })) => {
            shuffle_arm::resolve_shuffle_aggregate(state, ctx, captures, *child, keys, num_parts)
                .await
        }

        // HashJoin: resolve Broadcast children embedded in left_input / right_input.
        PhysicalPlan::Query(QueryOp::HashJoin {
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
            left_rows,
            right_rows,
        }) => {
            hash_join_arm::resolve_hash_join(
                state,
                ctx,
                captures,
                HashJoinFields {
                    left_collection: left_collection.to_string(),
                    right_collection: right_collection.to_string(),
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
                    left_rows,
                    right_rows,
                },
            )
            .await
        }

        // PostProcess: materialize the child's rows on the coordinator, then
        // lower to a `ProviderScan` that applies filter → offset → sort →
        // distinct → project → limit on a single core (its existing tail). This
        // keeps "run exactly once over the full union" correct: the child is
        // gathered here, so the relational tail never runs per-shard.
        PhysicalPlan::Query(QueryOp::PostProcess {
            input,
            input_rows,
            filters,
            projection,
            computed_columns,
            window_functions,
            sort_keys,
            limit,
            offset,
            distinct,
        }) => {
            post_process_arm::resolve_post_process(
                state,
                ctx,
                captures,
                PostProcessFields {
                    input,
                    input_rows,
                    filters,
                    projection,
                    computed_columns,
                    window_functions,
                    sort_keys,
                    limit,
                    offset,
                    distinct,
                },
            )
            .await
        }

        // Input-sourced Aggregate: materialize the child on the coordinator
        // (unless it is already a `ProviderScan` of rows) and aggregate over
        // those rows once. The aggregate is coordinator-local, so the root
        // Gather arm never sees it; the child is gathered here instead.
        PhysicalPlan::Query(QueryOp::Aggregate {
            collection,
            input: Some(input),
            group_by,
            aggregates,
            filters,
            rls_filters,
            system_time,
            having,
            limit,
            sub_group_by,
            sub_aggregates,
            grouping_sets,
            sort_keys,
            group_key_aliases,
        }) => {
            aggregate_input_arm::resolve_aggregate_input(
                state,
                ctx,
                captures,
                AggregateFields {
                    collection,
                    input,
                    group_by,
                    aggregates,
                    filters,
                    rls_filters,
                    system_time,
                    having,
                    limit,
                    sub_group_by,
                    sub_aggregates,
                    grouping_sets,
                    sort_keys,
                    group_key_aliases,
                },
            )
            .await
        }

        // SetOp: materialize every branch on the coordinator, merge with the
        // set operation, and lower to a `ProviderScan` of the merged rows.
        // The node is coordinator-local, so the root Gather arm never sees it.
        PhysicalPlan::Query(QueryOp::SetOp {
            inputs,
            op,
            columns,
            computed,
        }) => {
            set_op_arm::resolve_set_op(
                state,
                ctx,
                captures,
                set_op_arm::SetOpInputs {
                    inputs,
                    op,
                    columns,
                    computed,
                },
            )
            .await
        }

        // Nested-loop and sort-merge joins: inside a transaction each
        // by-name side reads through its gathered engine scan.
        join @ PhysicalPlan::Query(
            QueryOp::NestedLoopJoin { .. } | QueryOp::SortMergeJoin { .. },
        ) => by_name_join_arm::resolve_by_name_join(state, ctx, captures, join).await,

        // Recursion: inside a transaction the collection reads through its
        // gathered engine scan.
        recursion @ PhysicalPlan::Query(QueryOp::RecursiveScan { .. }) => {
            by_name_join_arm::resolve_recursive_scan(state, ctx, captures, recursion).await
        }

        // LATERAL: an outer side only the coordinator can run is
        // materialized into rows the Data Plane joins in process.
        lateral
        @ PhysicalPlan::Query(QueryOp::LateralTopK { .. } | QueryOp::LateralLoop { .. }) => {
            lateral_arm::resolve_lateral_outer(state, ctx, captures, lateral).await
        }

        // All other plan variants: pass through unchanged.
        other => Ok(Resolved::Plan(Box::new(other), Vec::new())),
    }
}
