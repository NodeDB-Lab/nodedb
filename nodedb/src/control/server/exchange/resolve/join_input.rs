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
    ChildRows, Resolved, SideOrigins, TxnRewrite, emits_search_hits, materialize_child_rows,
    merged_join_side_collections, merged_join_sides, provider_scan_of_rows, provider_scan_of_spill,
    record_join_sides, rekey_inline_if_merged, rekey_spill_if_merged, resolve_exchange,
    txn_aggregate,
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
    /// True when this side is a named relation of its own (the join's
    /// collection string is empty) and its merged rows must be re-keyed.
    pub(in crate::control::server::exchange::resolve) rekey_merged: bool,
}

struct EmbedOpts<'a> {
    can_spill: bool,
    rekey_merged: bool,
    origins: &'a SideOrigins,
}

fn finish_gathered_input(
    gathered: GatheredJoinPayload,
    mut sources: Vec<GatheredSource>,
    rekey_merged: bool,
    origins: &SideOrigins,
) -> crate::Result<(PhysicalPlan, crate::types::ReadShards)> {
    match gathered {
        GatheredJoinPayload::Inline { rows, read_vshards } => {
            let rows = if rekey_merged {
                rekey_inline_if_merged(rows, &mut sources, origins)?
            } else {
                rows
            };
            Ok((provider_scan_of_rows(rows, sources), read_vshards))
        }
        GatheredJoinPayload::Spilled {
            spill_path,
            read_vshards,
        } => {
            if rekey_merged {
                rekey_spill_if_merged(&spill_path, &mut sources, origins)?;
            }
            Ok((provider_scan_of_spill(spill_path, sources), read_vshards))
        }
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
            Box::pin(search_hits_input(
                state,
                scope,
                captures,
                *child,
                can_spill,
                spill.rekey_merged,
            ))
            .await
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
                    rekey_merged: spill.rekey_merged,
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
                    rekey_merged: spill.rekey_merged,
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
            let origins = merged_join_side_collections(&side);
            let sides = merged_join_sides(&side);
            let ChildRows { rows, mut sources } =
                Box::pin(materialize_child_rows(state, scope, captures, side)).await?;
            record_join_sides(&mut sources, sides);
            let opts = EmbedOpts {
                can_spill,
                rekey_merged: spill.rekey_merged,
                origins: &origins,
            };
            embed_materialized_rows(state, scope, rows, sources, opts).await
        }

        side @ PhysicalPlan::Query(QueryOp::ProviderScan { .. }) => Ok(Some(Box::new(side))),

        side @ PhysicalPlan::Query(_) => {
            Box::pin(resolve_direct_query_input(
                state,
                scope,
                captures,
                side,
                can_spill,
                spill.rekey_merged,
            ))
            .await
        }

        other => Ok(Some(Box::new(other))),
    }
}

struct OrigChildShape {
    sources: Vec<GatheredSource>,
    origins: SideOrigins,
    array_rows: bool,
    row_context: RowContext,
}

impl OrigChildShape {
    fn from_plan(
        plan: &PhysicalPlan,
        database_id: crate::types::DatabaseId,
    ) -> crate::Result<Self> {
        let mut sources = gathered_sources(plan, database_id)?;
        record_join_sides(&mut sources, merged_join_sides(plan));
        Ok(Self {
            sources,
            origins: merged_join_side_collections(plan),
            array_rows: is_cluster_array_read(plan),
            row_context: describe_row_context(plan),
        })
    }

    /// The shape of `resolved`, the plan this shape was read from with its
    /// nested inputs turned into rows. Those inputs no longer name their join
    /// sides, so the sides stay as the whole plan stated them.
    fn of_resolved(
        self,
        resolved: &PhysicalPlan,
        database_id: crate::types::DatabaseId,
    ) -> crate::Result<Self> {
        let is_sides = |source: &GatheredSource| matches!(source, GatheredSource::MergedJoin(_));
        let mut shape = Self::from_plan(resolved, database_id)?;
        shape.sources.retain(|source| !is_sides(source));
        shape
            .sources
            .extend(self.sources.into_iter().filter(is_sides));
        shape.origins.collections.extend(self.origins.collections);
        shape.origins.masked |= self.origins.masked;
        Ok(shape)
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
    rekey_merged: bool,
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
    let opts = EmbedOpts {
        can_spill,
        rekey_merged,
        origins: &orig.origins,
    };
    embed_materialized_rows(state, scope, rows, orig.sources, opts).await
}

#[derive(Clone, Copy)]
struct ChildGatherOpts {
    as_aggregate: bool,
    can_spill: bool,
    unbudgeted: bool,
    rekey_merged: bool,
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
            return embed_ready_resolved(
                state,
                scope,
                orig,
                other,
                opts.can_spill,
                opts.rekey_merged,
            )
            .await;
        }
    };
    let _spill_guard = PlanSpillGuard::from_plan(Arc::clone(&state.spill_quota), &resolved_child);
    let shape = orig.of_resolved(&resolved_child, scope.database_id)?;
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
        let (plan, read_vshards) =
            finish_gathered_input(gathered, shape.sources, opts.rekey_merged, &shape.origins)?;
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
        let embed = EmbedOpts {
            can_spill: opts.can_spill,
            rekey_merged: opts.rekey_merged,
            origins: &shape.origins,
        };
        embed_materialized_rows(state, scope, rows, shape.sources, embed).await
    }
}

async fn resolve_direct_query_input(
    state: &SharedState,
    scope: ReadScope<'_>,
    captures: &mut Vec<DistributedReadCapture>,
    side: PhysicalPlan,
    can_spill: bool,
    rekey_merged: bool,
) -> crate::Result<Option<Box<PhysicalPlan>>> {
    let orig = OrigChildShape::from_plan(&side, scope.database_id)?;
    match resolve_child_for_join(state, scope, captures, side).await? {
        Resolved::Plan(p, _) => Ok(Some(p)),
        other @ (Resolved::Gathered(..) | Resolved::Stream(..)) => {
            embed_ready_resolved(state, scope, orig, other, can_spill, rekey_merged).await
        }
    }
}

async fn embed_materialized_rows(
    state: &SharedState,
    scope: ReadScope<'_>,
    rows: Vec<u8>,
    mut sources: Vec<GatheredSource>,
    opts: EmbedOpts<'_>,
) -> crate::Result<Option<Box<PhysicalPlan>>> {
    let rows = if opts.rekey_merged {
        rekey_inline_if_merged(rows, &mut sources, opts.origins)?
    } else {
        rows
    };
    let budget = state.tuning.query.max_scan_result_bytes;
    if opts.can_spill && budget_exceeded(rows.len(), budget) {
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
    rekey_merged: bool,
) -> crate::Result<Option<Box<PhysicalPlan>>> {
    let origins = merged_join_side_collections(&child);
    let ChildRows { rows, sources } =
        Box::pin(materialize_child_rows(state, scope, captures, child)).await?;
    let opts = EmbedOpts {
        can_spill,
        rekey_merged,
        origins: &origins,
    };
    embed_materialized_rows(state, scope, rows, sources, opts).await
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
    let (plan, read_vshards) =
        finish_gathered_input(gathered, sources, false, &SideOrigins::default())?;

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
#[path = "join_input_tests.rs"]
mod tests;
