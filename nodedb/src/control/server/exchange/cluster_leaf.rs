// SPDX-License-Identifier: BUSL-1.1

//! A cross-node gather of a plan whose rows are spread by tile or node key.
//!
//! - A cluster array read (`ClusterArray` `Slice` / `Agg` / `Elementwise`)
//!   runs through the array executor, which already knows the shard that
//!   owns each tile. A
//!   leaf nested under a coordinator-local wrapper (aggregate, join input,
//!   post-process, set operation, lateral outer plan) is read first and
//!   inlined as a `ProviderScan`. The rest of the plan then gathers like any
//!   plan over ordinary collections. A slice read below its retention horizon
//!   raises the client notice its own shaping will report.
//! - Graph reads never reach a gather: the SQL planner emits no graph leaf,
//!   and every graph read runs through `graph_dispatch`. A local `Array` plan
//!   reads one core's tiles only, and a server plans every array read as
//!   `ClusterArray`. Either kind of leaf is refused rather than read from
//!   one partition alone.

use std::future::Future;
use std::pin::Pin;
use std::sync::Arc;

use nodedb_physical::physical_plan::{ClusterArrayOp, ExchangeOp, PhysicalPlan, QueryOp};

use crate::control::cluster::ClusterArrayExecutor;
use crate::control::server::shared::authorization::gathered_sources;
use crate::control::state::SharedState;
use crate::data::executor::response_codec::ArraySliceResponse;
use crate::types::TxnId;

use super::gather_outcome::GatherOutcome;
use super::read_scope::ReadScope;
use super::resolve::exchange::provider_scan_of_rows;

/// Gather `plan`, which holds a cluster-partitioned leaf, across the nodes
/// that own its rows.
pub(super) async fn gather_cluster_partitioned(
    state: &SharedState,
    plan: PhysicalPlan,
    scope: ReadScope<'_>,
) -> crate::Result<GatherOutcome> {
    if let PhysicalPlan::ClusterArray(op) = &plan {
        let rows = read_cluster_array(state, op, scope.txn_id).await?;
        return Ok(GatherOutcome::without_reads(vec![rows]));
    }
    let mut local = plan;
    inline_cluster_arrays(state, &mut local, scope).await?;
    if nodedb_physical::physical_plan::plan_contains_cluster_partitioned_leaf(&local) {
        return Err(crate::Error::Internal {
            detail: "a graph or local array plan reached a cross-node gather; graph reads \
                     run through the graph coordinators, and a cluster plans arrays as \
                     ClusterArray"
                .into(),
        });
    }
    // The rest of the plan reads ordinary collections, or nothing at all: it
    // routes like any other gathered plan. `Box::pin` breaks the recursion
    // back into `gather_all_vshards`, which cannot reach here again because
    // the plan no longer holds a cluster-partitioned leaf.
    Box::pin(super::gather::gather_all_vshards(state, local, scope)).await
}

/// Read one cluster array op through the array executor and return its rows
/// as one msgpack array.
///
/// The rows are already relational: a slice row holds one field per dim
/// and attr, keyed by name, an aggregate row is `{group, result}` or
/// `{result}`, and an elementwise row is `{coords, attrs}`. They reach a
/// relational operator as is. The storage flatten
/// would read an attr named `data` as a `{id, data}` row envelope.
async fn read_cluster_array(
    state: &SharedState,
    op: &ClusterArrayOp,
    txn_id: Option<TxnId>,
) -> crate::Result<Vec<u8>> {
    if matches!(
        op,
        ClusterArrayOp::Put { .. }
            | ClusterArrayOp::Delete { .. }
            | ClusterArrayOp::Flush { .. }
            | ClusterArrayOp::Compact { .. }
    ) {
        return Err(crate::Error::Internal {
            detail: "a cluster array write or maintenance op reached a cross-node gather".into(),
        });
    }
    let transport = state
        .cluster_transport
        .as_ref()
        .ok_or_else(|| crate::Error::Internal {
            detail: "cluster transport not available for a cluster array read".to_owned(),
        })?;
    let routing = state
        .cluster_routing
        .as_ref()
        .ok_or_else(|| crate::Error::Internal {
            detail: "cluster routing not available for a cluster array read".to_owned(),
        })?;
    let executor = ClusterArrayExecutor::new(
        Arc::clone(transport),
        Arc::clone(routing),
        state.node_id,
        state.self_arc()?,
    );
    let payload = executor.execute(op, txn_id).await?;
    cluster_array_rows(op, payload)
}

/// The rows of a cluster array read's payload, as one msgpack array.
///
/// A `Slice` answers an `ArraySliceResponse` envelope whose `rows_msgpack` is
/// the row array. An `Agg` answers the row array itself (`{group, result}` or
/// `{result}` maps), and an `Elementwise` its `{coords, attrs}` row array. A slice whose `truncated_before_horizon` is set raises
/// the same client notice a slice shaped on its own reports
/// (`response_shape::compose::array_slice`), through the statement notice
/// slot (`session::statement_notice`).
fn cluster_array_rows(op: &ClusterArrayOp, payload: Vec<u8>) -> crate::Result<Vec<u8>> {
    match op {
        ClusterArrayOp::Slice { .. } => {
            let response: ArraySliceResponse =
                zerompk::from_msgpack(&payload).map_err(|e| crate::Error::Codec {
                    detail: format!("cluster array slice response decode: {e}"),
                })?;
            if response.truncated_before_horizon {
                crate::control::server::shared::session::statement_notice::raise(
                    crate::control::server::response_shape::compose::array_slice::TRUNCATED_BEFORE_HORIZON_NOTICE
                        .to_string(),
                );
            }
            Ok(response.rows_msgpack)
        }
        ClusterArrayOp::Agg { .. }
        | ClusterArrayOp::Elementwise { .. }
        | ClusterArrayOp::Put { .. }
        | ClusterArrayOp::Delete { .. }
        | ClusterArrayOp::Flush { .. }
        | ClusterArrayOp::Compact { .. } => Ok(payload),
    }
}

/// Replace every cluster array leaf under a coordinator-local wrapper with a
/// `ProviderScan` of its rows. The wrappers walked are the ones
/// `plan_contains_cluster_partitioned_leaf` looks through.
fn inline_cluster_arrays<'a>(
    state: &'a SharedState,
    plan: &'a mut PhysicalPlan,
    scope: ReadScope<'a>,
) -> Pin<Box<dyn Future<Output = crate::Result<()>> + Send + 'a>> {
    Box::pin(async move {
        match plan {
            PhysicalPlan::ClusterArray(op) => {
                let rows = read_cluster_array(state, op, scope.txn_id).await?;
                let sources = gathered_sources(plan, scope.database_id)?;
                *plan = provider_scan_of_rows(rows, sources);
            }
            PhysicalPlan::Query(QueryOp::Aggregate { input, .. }) => {
                if let Some(child) = input.as_deref_mut() {
                    inline_cluster_arrays(state, child, scope).await?;
                }
            }
            PhysicalPlan::Query(QueryOp::HashJoin {
                left_input,
                right_input,
                left_bitmap,
                right_bitmap,
                ..
            }) => {
                for side in [left_input, right_input, left_bitmap, right_bitmap] {
                    if let Some(child) = side.as_deref_mut() {
                        inline_cluster_arrays(state, child, scope).await?;
                    }
                }
            }
            PhysicalPlan::Query(QueryOp::Exchange(ExchangeOp { child, .. }))
            | PhysicalPlan::Query(QueryOp::UnbudgetedScan(child))
            | PhysicalPlan::Query(QueryOp::PostProcess { input: child, .. }) => {
                inline_cluster_arrays(state, child, scope).await?;
            }
            // The outer side and each ON subquery are plans of their own.
            PhysicalPlan::Query(QueryOp::LateralTopK {
                outer_plan,
                on_subqueries,
                ..
            })
            | PhysicalPlan::Query(QueryOp::LateralLoop {
                outer_plan,
                on_subqueries,
                ..
            }) => {
                inline_cluster_arrays(state, outer_plan, scope).await?;
                for on in on_subqueries.iter_mut() {
                    inline_cluster_arrays(state, &mut on.plan, scope).await?;
                }
            }
            PhysicalPlan::Query(QueryOp::SetOp { inputs, .. }) => {
                for child in inputs.iter_mut() {
                    inline_cluster_arrays(state, child, scope).await?;
                }
            }
            // `plan_contains_cluster_partitioned_leaf` looks through none of
            // these, so no cluster array leaf sits below them.
            PhysicalPlan::Query(
                QueryOp::ProviderScan { .. }
                | QueryOp::PartialAggregate { .. }
                | QueryOp::PartialAggregateState { .. }
                | QueryOp::ShuffleJoinConsume { .. }
                | QueryOp::ShuffleAggregateConsume { .. }
                | QueryOp::NestedLoopJoin { .. }
                | QueryOp::SortMergeJoin { .. }
                | QueryOp::FacetCounts { .. }
                | QueryOp::RecursiveScan { .. }
                | QueryOp::RecursiveValue { .. },
            )
            | PhysicalPlan::Vector(_)
            | PhysicalPlan::Graph(_)
            | PhysicalPlan::Document(_)
            | PhysicalPlan::Kv(_)
            | PhysicalPlan::Text(_)
            | PhysicalPlan::Columnar(_)
            | PhysicalPlan::Timeseries(_)
            | PhysicalPlan::Spatial(_)
            | PhysicalPlan::Crdt(_)
            | PhysicalPlan::Meta(_)
            | PhysicalPlan::Array(_)
            | PhysicalPlan::ClusterEvent(_) => {}
        }
        Ok(())
    })
}

#[cfg(test)]
#[path = "cluster_leaf_tests.rs"]
mod tests;
