// SPDX-License-Identifier: BUSL-1.1

//! Support helpers for the local plan executor: the Exchange-rejection guard,
//! the streaming sink-outcome enum, and error mapping shared by the one-shot
//! and streaming execution paths.

use nodedb_cluster::rpc_codec::TypedClusterError;
use nodedb_physical::physical_plan::{PhysicalPlan, QueryOp};

/// Numeric code for `TypedClusterError::Internal` when plan bytes fail to decode.
pub(super) const PLAN_DECODE_FAILED: u32 = nodedb_cluster::rpc_codec::PLAN_DECODE_FAILED;

/// Result of draining a `ResultStream` into a `ChunkSink`.
pub(super) enum SinkOutcome {
    /// All frames delivered to the sink; the stream ended cleanly.
    CleanEnd,
    /// `send_chunk` failed — the coordinator dropped the stream. No terminal
    /// frame is written (there is no peer to receive it).
    CoordinatorGone,
    /// The result stream itself yielded an error (over-budget, data-plane
    /// error, etc.). Surface it as a terminal `ExecuteStreamEnd` error.
    StreamError(TypedClusterError),
}

pub(super) use crate::control::cluster::data_plane_error_wire::execution_error_to_typed;
use crate::control::planner::plan_children::children;

/// Returns `true` if `plan` or any nested child plan still carries a
/// `QueryOp::Exchange` node.
///
/// Exchange is coordinator-resolved before cross-node dispatch, so a remote
/// executor must never receive one. [`children`] lists every plan variant, so
/// a new one that boxes a child plan cannot pass this guard unseen.
pub(super) fn plan_contains_exchange(plan: &PhysicalPlan) -> bool {
    matches!(plan, PhysicalPlan::Query(QueryOp::Exchange(_)))
        || children(plan).into_iter().any(plan_contains_exchange)
}

#[cfg(test)]
mod tests {
    use nodedb_physical::physical_plan::{DocumentOp, ExchangeMode, ExchangeOp, VectorOp};
    use nodedb_types::{DatabaseId, QualifiedCollection, SystemTimeScope};

    use super::*;

    fn docs() -> QualifiedCollection {
        QualifiedCollection::new(DatabaseId::DEFAULT, "docs")
    }

    fn scan() -> PhysicalPlan {
        PhysicalPlan::Document(DocumentOp::Scan {
            collection: docs(),
            filters: Vec::new(),
            rls_filters: Vec::new(),
            limit: 10,
            offset: 0,
            sort_keys: Vec::new(),
            distinct: false,
            projection: Vec::new(),
            computed_columns: Vec::new(),
            window_functions: Vec::new(),
            system_time: SystemTimeScope::Current,
            valid_at_ms: None,
            prefilter: None,
        })
    }

    fn gather() -> PhysicalPlan {
        PhysicalPlan::Query(QueryOp::Exchange(ExchangeOp {
            child: Box::new(scan()),
            mode: ExchangeMode::Gather {
                as_aggregate: false,
            },
        }))
    }

    /// Every carrier of a child plan built over `child`.
    fn carriers(child: fn() -> PhysicalPlan) -> Vec<QueryOp> {
        vec![
            QueryOp::PartialAggregateState {
                collection: docs(),
                input: Some(Box::new(child())),
                group_by: Vec::new(),
                aggregates: Vec::new(),
                filters: Vec::new(),
                rls_filters: Vec::new(),
                system_time: SystemTimeScope::Current,
            },
            QueryOp::NestedLoopJoin {
                left_collection: docs(),
                right_collection: docs(),
                condition: Vec::new(),
                join_type: "inner".into(),
                limit: 10,
                left_rls_filters: Vec::new(),
                right_rls_filters: Vec::new(),
                left_input: None,
                right_input: Some(Box::new(child())),
                system_time: SystemTimeScope::Current,
            },
            QueryOp::SortMergeJoin {
                left_collection: docs(),
                right_collection: docs(),
                on: Vec::new(),
                join_type: "inner".into(),
                limit: 10,
                pre_sorted: false,
                left_rls_filters: Vec::new(),
                right_rls_filters: Vec::new(),
                left_input: Some(Box::new(child())),
                right_input: None,
                system_time: SystemTimeScope::Current,
            },
        ]
    }

    #[test]
    fn an_exchange_under_a_join_or_a_partial_aggregate_is_found() {
        for op in carriers(gather) {
            assert!(plan_contains_exchange(&PhysicalPlan::Query(op)));
        }
        for op in carriers(scan) {
            assert!(!plan_contains_exchange(&PhysicalPlan::Query(op)));
        }
    }

    fn search(prefilter: PhysicalPlan) -> PhysicalPlan {
        PhysicalPlan::Vector(VectorOp::Search {
            collection: docs(),
            query_vector: vec![1.0],
            top_k: Some(5),
            ef_search: 0,
            metric: None,
            filter_bitmap: None,
            field_name: "embedding".into(),
            rls_filters: Vec::new(),
            filters: Vec::new(),
            inline_prefilter_plan: Some(Box::new(prefilter)),
            ann_options: Default::default(),
            skip_payload_fetch: false,
            payload_filters: Vec::new(),
            system_time: SystemTimeScope::Current,
        })
    }

    #[test]
    fn an_exchange_under_a_vector_prefilter_is_found() {
        assert!(plan_contains_exchange(&search(gather())));
        assert!(!plan_contains_exchange(&search(scan())));
    }
}
