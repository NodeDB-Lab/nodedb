// SPDX-License-Identifier: BUSL-1.1

//! HashJoin input-slot resolution: embed Broadcast/Gather children as inline
//! `ProviderScan`s and gather cross-node build sides on the coordinator.

use std::sync::Arc;

use nodedb_physical::physical_plan::{
    ExchangeMode, ExchangeOp, GatheredSource, PhysicalPlan, QueryOp,
};

use crate::bridge::envelope::describe_row_context;
use crate::control::server::exchange::full_scan::ScanSide;
use crate::control::server::exchange::gather::{gather_all_vshards, stream_to_response};
use crate::control::server::exchange::gather_outcome::GatherOutcome;
use crate::control::server::exchange::gather_spill::{
    GatheredJoinPayload, PlanSpillGuard, gather_all_vshards_or_spill, spill_flat_msgpack_array,
};
use crate::control::server::exchange::read_scope::ReadScope;
use crate::control::server::shared::authorization::gathered_sources;
use crate::control::state::SharedState;
use crate::data::executor::handlers::scan_budget::budget_exceeded;
use crate::data::executor::response_codec::{RowContext, flatten_rows_in_context};

use super::array_read_rows::is_cluster_array_read;
use super::capture::{
    DistributedReadCapture, push_collection_capture, unmaterialized_probe_collection,
};
use super::exchange::{
    ChildRows, Resolved, TxnRewrite, emits_search_hits, materialize_child_rows,
    provider_scan_of_rows, provider_scan_of_spill, resolve_exchange, txn_aggregate,
};

/// Spill policy for a single `HashJoin` input slot during exchange resolution.
#[derive(Clone, Copy, Default)]
pub(in crate::control::server::exchange::resolve) struct JoinInputSpill {
    /// True when the enclosing `HashJoin` satisfies the grace-spill gate so the
    /// Data-Plane scan can stream unbudgeted rows to the coordinator.
    pub(in crate::control::server::exchange::resolve) grace_eligible: bool,
    /// True when the resolved plan will execute on this node (so coordinator
    /// spill into `join-spill/coord-*.frames` is valid and local-only).
    pub(in crate::control::server::exchange::resolve) allow_spill: bool,
}

fn finish_gathered_input(
    gathered: GatheredJoinPayload,
    sources: Vec<GatheredSource>,
) -> (PhysicalPlan, crate::types::ReadShards) {
    match gathered {
        GatheredJoinPayload::Inline { rows, read_vshards } => {
            (provider_scan_of_rows(rows, sources), read_vshards)
        }
        GatheredJoinPayload::Spilled {
            spill_path,
            read_vshards,
        } => (provider_scan_of_spill(spill_path, sources), read_vshards),
    }
}

/// Resolve a `HashJoin` input slot.
///
/// When the slot contains an `Exchange{Broadcast}` or non-aggregate
/// `Exchange{Gather}` child, streams the child to the coordinator and embeds
/// either inline rows or a local `spill_path` `ProviderScan` when
/// `spill.allow_spill` is set and rows pass `max_scan_result_bytes`.
pub(in crate::control::server::exchange::resolve) async fn resolve_join_input(
    state: &SharedState,
    scope: ReadScope<'_>,
    input: Option<Box<PhysicalPlan>>,
    captures: &mut Vec<DistributedReadCapture>,
    spill: JoinInputSpill,
) -> crate::Result<Option<Box<PhysicalPlan>>> {
    let Some(boxed) = input else {
        return Ok(None);
    };
    let can_spill = spill.grace_eligible && spill.allow_spill && scope.allow_local_spill;

    match *boxed {
        PhysicalPlan::Query(QueryOp::Exchange(ExchangeOp {
            child,
            mode: ExchangeMode::Broadcast | ExchangeMode::Gather { .. },
        })) if emits_search_hits(&child) => {
            Box::pin(search_hits_input(state, scope, captures, *child, can_spill)).await
        }

        PhysicalPlan::Query(QueryOp::Exchange(ExchangeOp {
            child,
            mode:
                ExchangeMode::Broadcast
                | ExchangeMode::Gather {
                    as_aggregate: false,
                },
        })) => {
            Box::pin(resolve_and_gather_join_child(
                state,
                scope,
                captures,
                *child,
                ChildGatherOpts {
                    as_aggregate: false,
                    can_spill,
                    unbudgeted: spill.grace_eligible,
                },
            ))
            .await
        }

        PhysicalPlan::Query(QueryOp::Exchange(ExchangeOp {
            mode: ExchangeMode::Shuffle { .. },
            ..
        })) => Err(crate::Error::Internal {
            detail: "ExchangeMode::Shuffle is only valid wrapping a complete hash join, \
                     not as a join input"
                .into(),
        }),

        PhysicalPlan::Query(QueryOp::Exchange(ExchangeOp {
            mode: ExchangeMode::ShuffleAggregate { .. },
            ..
        })) => Err(crate::Error::Internal {
            detail: "ExchangeMode::ShuffleAggregate is only valid wrapping a complete root \
                     aggregate, not as a join input"
                .into(),
        }),

        PhysicalPlan::Query(QueryOp::Exchange(ExchangeOp {
            child,
            mode: ExchangeMode::Gather { as_aggregate: true },
        })) => {
            Box::pin(resolve_and_gather_join_child(
                state,
                scope,
                captures,
                *child,
                ChildGatherOpts {
                    as_aggregate: true,
                    can_spill,
                    unbudgeted: false,
                },
            ))
            .await
        }

        side @ PhysicalPlan::Query(
            QueryOp::LateralTopK { .. }
            | QueryOp::LateralLoop { .. }
            | QueryOp::PostProcess { .. }
            | QueryOp::SetOp { .. },
        ) => {
            let ChildRows { rows, sources } =
                Box::pin(materialize_child_rows(state, scope, captures, side)).await?;
            embed_materialized_rows(state, scope, rows, sources, can_spill).await
        }

        side @ PhysicalPlan::Query(QueryOp::ProviderScan { .. }) => Ok(Some(Box::new(side))),

        side @ PhysicalPlan::Query(_) => {
            Box::pin(resolve_direct_query_input(
                state, scope, captures, side, can_spill,
            ))
            .await
        }

        other => Ok(Some(Box::new(other))),
    }
}

struct OrigChildShape {
    sources: Vec<GatheredSource>,
    array_rows: bool,
    row_context: RowContext,
}

impl OrigChildShape {
    fn from_plan(
        plan: &PhysicalPlan,
        database_id: crate::types::DatabaseId,
    ) -> crate::Result<Self> {
        Ok(Self {
            sources: gathered_sources(plan, database_id)?,
            array_rows: is_cluster_array_read(plan),
            row_context: describe_row_context(plan),
        })
    }
}

async fn resolve_child_for_join(
    state: &SharedState,
    scope: ReadScope<'_>,
    captures: &mut Vec<DistributedReadCapture>,
    child: PhysicalPlan,
) -> crate::Result<Resolved> {
    let mut child_captures = Vec::new();
    match Box::pin(resolve_exchange(state, scope, child, &mut child_captures)).await? {
        Resolved::Plan(p, caps) => {
            captures.extend(child_captures);
            captures.extend(caps);
            match Box::pin(txn_aggregate(state, scope, captures, *p)).await? {
                TxnRewrite::Unchanged(plan) => Ok(Resolved::Plan(plan, Vec::new())),
                TxnRewrite::Resolved(resolved) => Ok(resolved),
            }
        }
        Resolved::Gathered(resp, wms, caps) => {
            captures.extend(child_captures);
            captures.extend(caps);
            Ok(Resolved::Gathered(resp, wms, Vec::new()))
        }
        Resolved::Stream(stream) => {
            captures.extend(child_captures);
            Ok(Resolved::Stream(stream))
        }
    }
}

async fn embed_ready_resolved(
    state: &SharedState,
    scope: ReadScope<'_>,
    orig: OrigChildShape,
    resolved: Resolved,
    can_spill: bool,
) -> crate::Result<Option<Box<PhysicalPlan>>> {
    let payload = match resolved {
        Resolved::Gathered(resp, _, _) => resp.payload.to_vec(),
        Resolved::Stream(stream) => stream_to_response(stream).await?.payload.to_vec(),
        Resolved::Plan(..) => {
            return Err(crate::Error::Internal {
                detail: "join input resolution expected a ready payload".into(),
            });
        }
    };
    let rows = if orig.array_rows {
        payload
    } else {
        flatten_rows_in_context(&payload, orig.row_context)?
    };
    embed_materialized_rows(state, scope, rows, orig.sources, can_spill).await
}

#[derive(Clone, Copy)]
struct ChildGatherOpts {
    as_aggregate: bool,
    can_spill: bool,
    unbudgeted: bool,
}

async fn resolve_and_gather_join_child(
    state: &SharedState,
    scope: ReadScope<'_>,
    captures: &mut Vec<DistributedReadCapture>,
    child: PhysicalPlan,
    opts: ChildGatherOpts,
) -> crate::Result<Option<Box<PhysicalPlan>>> {
    let orig = OrigChildShape::from_plan(&child, scope.database_id)?;
    let resolved_child = match resolve_child_for_join(state, scope, captures, child).await? {
        Resolved::Plan(p, _) => *p,
        other @ (Resolved::Gathered(..) | Resolved::Stream(..)) => {
            return embed_ready_resolved(state, scope, orig, other, opts.can_spill).await;
        }
    };
    let _spill_guard = PlanSpillGuard::from_plan(Arc::clone(&state.spill_quota), &resolved_child);
    let shape = OrigChildShape::from_plan(&resolved_child, scope.database_id)?;
    let probe_collection = scope
        .txn_id
        .is_some()
        .then(|| unmaterialized_probe_collection(&resolved_child))
        .flatten();
    if !opts.as_aggregate {
        let gathered = Box::pin(gather_all_vshards_or_spill(
            state,
            resolved_child,
            scope,
            shape.row_context,
            shape.array_rows,
            opts.can_spill,
            opts.unbudgeted,
        ))
        .await?;
        let (plan, read_vshards) = finish_gathered_input(gathered, shape.sources);
        push_collection_capture(
            state,
            scope,
            probe_collection.as_deref(),
            &read_vshards,
            captures,
        )?;
        Ok(Some(Box::new(plan)))
    } else {
        let outcome = Box::pin(gather_all_vshards(state, resolved_child, scope)).await?;
        push_collection_capture(
            state,
            scope,
            probe_collection.as_deref(),
            &outcome.read_vshards,
            captures,
        )?;
        let rows = relational_rows(shape.array_rows, &outcome, true, shape.row_context)?;
        embed_materialized_rows(state, scope, rows, shape.sources, opts.can_spill).await
    }
}

async fn resolve_direct_query_input(
    state: &SharedState,
    scope: ReadScope<'_>,
    captures: &mut Vec<DistributedReadCapture>,
    side: PhysicalPlan,
    can_spill: bool,
) -> crate::Result<Option<Box<PhysicalPlan>>> {
    let orig = OrigChildShape::from_plan(&side, scope.database_id)?;
    match resolve_child_for_join(state, scope, captures, side).await? {
        Resolved::Plan(p, _) => Ok(Some(p)),
        other @ (Resolved::Gathered(..) | Resolved::Stream(..)) => {
            embed_ready_resolved(state, scope, orig, other, can_spill).await
        }
    }
}

async fn embed_materialized_rows(
    state: &SharedState,
    scope: ReadScope<'_>,
    rows: Vec<u8>,
    sources: Vec<GatheredSource>,
    can_spill: bool,
) -> crate::Result<Option<Box<PhysicalPlan>>> {
    let budget = state.tuning.query.max_scan_result_bytes;
    if can_spill && budget_exceeded(rows.len(), budget) {
        let spill_path = spill_flat_msgpack_array(state, scope.tenant_id, &rows).await?;
        Ok(Some(Box::new(provider_scan_of_spill(spill_path, sources))))
    } else {
        Ok(Some(Box::new(provider_scan_of_rows(rows, sources))))
    }
}

/// The rows of a search-hit join input, inlined or spilled as a `ProviderScan`.
async fn search_hits_input(
    state: &SharedState,
    scope: ReadScope<'_>,
    captures: &mut Vec<DistributedReadCapture>,
    child: PhysicalPlan,
    can_spill: bool,
) -> crate::Result<Option<Box<PhysicalPlan>>> {
    let ChildRows { rows, sources } =
        Box::pin(materialize_child_rows(state, scope, captures, child)).await?;
    embed_materialized_rows(state, scope, rows, sources, can_spill).await
}

/// Gather a HashJoin build collection across all vShards and return it as a
/// `ProviderScan` (inline rows, or local `spill_path` when exceeding budget).
pub(in crate::control::server::exchange::resolve) async fn gather_join_build_side(
    state: &SharedState,
    scope: ReadScope<'_>,
    side: ScanSide<'_>,
    captures: &mut Vec<DistributedReadCapture>,
    spill: JoinInputSpill,
) -> crate::Result<Box<PhysicalPlan>> {
    let ReadScope {
        database_id,
        tenant_id,
        txn_id,
        ..
    } = scope;
    let scan_plan = crate::control::server::exchange::full_scan::require_full_scan_plan(
        state,
        database_id,
        tenant_id,
        side,
    )?;

    let capture_plan = if txn_id.is_some() {
        Some(scan_plan.clone())
    } else {
        None
    };

    let sources = gathered_sources(&scan_plan, database_id)?;
    let row_context = describe_row_context(&scan_plan);
    let can_spill = spill.grace_eligible && spill.allow_spill && scope.allow_local_spill;
    let gathered = Box::pin(gather_all_vshards_or_spill(
        state,
        scan_plan,
        scope,
        row_context,
        false,
        can_spill,
        spill.grace_eligible,
    ))
    .await?;
    let (plan, read_vshards) = finish_gathered_input(gathered, sources);

    if let Some(scan_plan) = capture_plan {
        captures.push(DistributedReadCapture {
            scan_plan,
            read_vshards,
        });
    }

    Ok(Box::new(plan))
}

/// The relational rows of a gathered join input. A cluster array read
/// (`array_rows`) keeps its rows as it emits them. Any other plan's merged
/// rows flatten under `row_context`, the row shape of the gathered plan: a
/// scan's `{id, data}` envelopes unwrap, and flat rows stay as they are.
/// `as_aggregate` finalizes the merged rows of a `Gather{as_aggregate}`.
fn relational_rows(
    array_rows: bool,
    outcome: &GatherOutcome,
    as_aggregate: bool,
    row_context: RowContext,
) -> crate::Result<Vec<u8>> {
    if array_rows {
        return outcome.merged_array();
    }
    flatten_rows_in_context(&outcome.merged_rows(as_aggregate)?, row_context)
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::data::executor::response_codec::encode_binary_rows;
    use nodedb_physical::physical_plan::{DocumentOp, SetOpKind};
    use nodedb_types::{DatabaseId, QualifiedCollection, Value};

    fn scan() -> PhysicalPlan {
        PhysicalPlan::Document(DocumentOp::Scan {
            collection: QualifiedCollection::new(DatabaseId::DEFAULT, "docs"),
            filters: Vec::new(),
            rls_filters: Vec::new(),
            limit: 10,
            offset: 0,
            sort_keys: Vec::new(),
            distinct: false,
            projection: Vec::new(),
            computed_columns: Vec::new(),
            window_functions: Vec::new(),
            system_time: nodedb_types::SystemTimeScope::Current,
            valid_at_ms: None,
            prefilter: None,
        })
    }

    /// A gathered derived table: its rows are flat relational rows.
    fn subquery() -> PhysicalPlan {
        PhysicalPlan::Query(QueryOp::Exchange(ExchangeOp {
            child: Box::new(PhysicalPlan::Query(QueryOp::SetOp {
                inputs: vec![scan(), scan()],
                op: SetOpKind::UnionAll,
                columns: vec![
                    vec!["k".to_string(), "data".to_string()],
                    vec!["k".to_string(), "data".to_string()],
                ],
                computed: vec![Vec::new(), Vec::new()],
            })),
            mode: ExchangeMode::Gather {
                as_aggregate: false,
            },
        }))
    }

    fn row(k: i64, data: Value) -> Vec<u8> {
        nodedb_types::value_to_msgpack(&Value::Object(
            [
                ("k".to_string(), Value::Integer(k)),
                ("data".to_string(), data),
            ]
            .into(),
        ))
        .unwrap()
    }

    /// A JOIN input from a subquery whose rows are `{k, data}` keeps both
    /// columns: the row shape comes from the plan, so a column named `data`
    /// is never read as a scan envelope's body.
    #[test]
    fn subquery_rows_named_k_and_data_keep_both_columns() {
        let rows = vec![
            row(
                1,
                Value::Object([("x".to_string(), Value::Integer(1))].into()),
            ),
            row(2, Value::String("y".into())),
        ];
        let outcome = GatherOutcome::without_reads(vec![encode_binary_rows(&rows)]);
        let context = describe_row_context(&subquery());
        assert_eq!(context, RowContext::Flat);
        assert_eq!(
            relational_rows(false, &outcome, false, context).unwrap(),
            encode_binary_rows(&rows)
        );
    }

    /// The same rows under a scan's row shape are not envelopes: they carry
    /// no `id`, so the split is an error, never a guess.
    #[test]
    fn flat_rows_under_a_scan_shape_are_an_error() {
        let rows = vec![row(1, Value::Integer(1))];
        let outcome = GatherOutcome::without_reads(vec![encode_binary_rows(&rows)]);
        assert!(matches!(
            relational_rows(false, &outcome, false, describe_row_context(&scan())),
            Err(crate::Error::Codec { .. })
        ));
    }
}
