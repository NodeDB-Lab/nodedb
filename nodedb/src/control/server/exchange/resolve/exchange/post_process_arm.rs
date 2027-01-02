// SPDX-License-Identifier: BUSL-1.1

//! `PostProcess` exchange resolution: materialize the body's rows on the
//! coordinator once, then lower to a `ProviderScan` for the relational tail.

use nodedb_physical::physical_plan::{
    ExchangeMode, ExchangeOp, GatheredSource, PhysicalPlan, QueryOp, SideRows, SortKeySpec, TextOp,
    VectorOp, plan_contains_cluster_partitioned_leaf,
};
use nodedb_types::Surrogate;

use super::super::array_read_rows::is_cluster_array_read;

use crate::control::planner::row_keys::StatedKeys;
use crate::control::server::exchange::gather::{gather_all_vshards, stream_to_response};
use crate::control::server::exchange::gather_outcome::GatherOutcome;
use crate::control::server::exchange::owning_core::gather_single_owning_core;
use crate::control::server::exchange::resolve::capture::{
    DistributedReadCapture, push_collection_capture, unmaterialized_probe_collection,
};
use crate::control::server::response_translate::hit_key::parse_surrogate_hex;
use crate::control::server::response_translate::pk_resolve::resolve_surrogate_pks;
use crate::control::server::response_translate::vector::filter_vector_hits;
use crate::control::server::shared::authorization::gathered_sources;
use crate::control::state::SharedState;
use crate::data::executor::response_codec::{
    RowContext, flatten_hybrid_hits_to_relational_rows, flatten_rows_in_context,
    flatten_vector_hits_to_relational_rows, hybrid_hit_surrogates, vector_hit_surrogates,
};

use crate::control::server::exchange::read_scope::ReadScope;

use super::dispatch::resolve_exchange;
use super::entry::Resolved;

/// Fields of a `QueryOp::PostProcess` plan node, carried through resolution
/// as one value instead of as individually threaded arguments.
pub(super) struct PostProcessFields {
    pub input: Box<PhysicalPlan>,
    pub input_rows: SideRows,
    pub filters: Vec<u8>,
    pub projection: Vec<String>,
    pub computed_columns: Vec<u8>,
    pub window_functions: Vec<u8>,
    pub sort_keys: Vec<SortKeySpec>,
    pub limit: Option<usize>,
    pub offset: usize,
    pub distinct: bool,
}

/// The row shape a `PostProcess` body produces, driving how its gathered
/// payload is flattened into bare relational rows.
enum HitShape {
    /// Vector / sparse / multi-vector hits: `{id: <surrogate>, distance,
    /// doc_id?, body?}`. Merge the document `body` to top-level and resolve
    /// the surrogate to the user PK.
    Vector,
    /// Hybrid (RRF) fusion hits: `{doc_id: <surrogate hex>, <score alias>,
    /// ...}` with no body. Resolve `doc_id` to the user PK as `id`.
    Hybrid,
    /// A cluster array read, whose rows are already relational (see
    /// [`is_cluster_array_read`]).
    ArrayRows,
    /// Flat storage rows (`{id, data}` document / text, columnar, spatial) or
    /// computed rows — already fully columned after the storage flatten.
    None,
}

fn peel_shape_wrappers(mut plan: &PhysicalPlan) -> &PhysicalPlan {
    loop {
        match plan {
            PhysicalPlan::Query(QueryOp::Exchange(ex)) => plan = &ex.child,
            PhysicalPlan::Query(QueryOp::UnbudgetedScan(inner)) => plan = inner,
            _ => return plan,
        }
    }
}

/// Whether `plan` emits vector or hybrid search hits, which need their
/// document body and primary key resolved before any relational operator
/// reads them.
pub(in crate::control::server::exchange::resolve) fn emits_search_hits(
    plan: &PhysicalPlan,
) -> bool {
    matches!(
        classify_hit_shape(peel_shape_wrappers(plan)),
        HitShape::Vector | HitShape::Hybrid
    )
}

/// Classify a resolved `PostProcess` child by the row shape its engine emits.
fn classify_hit_shape(plan: &PhysicalPlan) -> HitShape {
    if is_cluster_array_read(plan) {
        return HitShape::ArrayRows;
    }
    match plan {
        PhysicalPlan::Vector(
            VectorOp::Search { .. }
            | VectorOp::MultiSearch { .. }
            | VectorOp::SparseSearch { .. }
            | VectorOp::MultiVectorScoreSearch { .. },
        ) => HitShape::Vector,
        PhysicalPlan::Text(TextOp::HybridSearch { .. } | TextOp::HybridSearchTriple { .. }) => {
            HitShape::Hybrid
        }
        _ => HitShape::None,
    }
}

/// The residual filter and `top_k` bound a vector search's hits are cut to
/// on the Control Plane, for a body that carries them.
///
/// The Data Plane ranks a wider window while a residual filter applies and
/// leaves the filter and the cut to the Control Plane. A body read under a
/// tail reaches the gather path, not the response translator, so the cut
/// runs here.
fn vector_hit_cut(plan: &PhysicalPlan) -> Option<(Vec<u8>, Vec<u8>, Option<usize>)> {
    match plan {
        PhysicalPlan::Vector(VectorOp::Search {
            rls_filters,
            filters,
            top_k,
            ..
        }) => Some((rls_filters.clone(), filters.clone(), *top_k)),
        PhysicalPlan::Vector(VectorOp::MultiSearch {
            rls_filters,
            filters,
            top_k,
            ..
        }) => Some((rls_filters.clone(), filters.clone(), Some(*top_k))),
        PhysicalPlan::Vector(VectorOp::SparseSearch {
            rls_filters,
            filters,
            top_k,
            ..
        }) => Some((rls_filters.clone(), filters.clone(), *top_k)),
        _ => None,
    }
}

/// Collection a `PostProcess` child reads, for the surrogate→PK resolver.
fn hit_collection_name(plan: &PhysicalPlan) -> Option<String> {
    plan.collection().map(str::to_owned)
}

/// A `ProviderScan` carrying final `rows` and an empty relational tail:
/// no filter, projection, computed column, window, sort, limit, offset, or
/// distinct. The shape every coordinator-materialized child is embedded as.
/// `sources` are the requirements of the child the rows came from (see
/// [`gathered_sources`]).
pub(crate) fn provider_scan_of_rows(rows: Vec<u8>, sources: Vec<GatheredSource>) -> PhysicalPlan {
    PhysicalPlan::Query(QueryOp::ProviderScan {
        provider: None,
        rows,
        sources,
        filters: Vec::new(),
        rls_filters: Vec::new(),
        projection: Vec::new(),
        computed_columns: Vec::new(),
        window_functions: Vec::new(),
        sort_keys: Vec::new(),
        limit: None,
        offset: 0,
        distinct: false,
        // Filled rows: the cut they were read at is already applied.
        system_time: nodedb_types::SystemTimeScope::Current,
        spill_path: None,
    })
}

/// A `ProviderScan` referencing a coordinator-spilled `[u32 LE len][row-bytes]`
/// frame file on local disk. Never sent over the wire.
pub(crate) fn provider_scan_of_spill(
    spill_path: std::path::PathBuf,
    sources: Vec<GatheredSource>,
) -> PhysicalPlan {
    PhysicalPlan::Query(QueryOp::ProviderScan {
        provider: None,
        rows: Vec::new(),
        sources,
        filters: Vec::new(),
        rls_filters: Vec::new(),
        projection: Vec::new(),
        computed_columns: Vec::new(),
        window_functions: Vec::new(),
        sort_keys: Vec::new(),
        limit: None,
        offset: 0,
        distinct: false,
        system_time: nodedb_types::SystemTimeScope::Current,
        spill_path: Some(spill_path.to_string_lossy().into_owned()),
    })
}

/// Rows of a materialized child, flattened to bare relational rows alongside
/// its authorization requirements.
pub(in crate::control::server::exchange::resolve) struct ChildRows {
    pub rows: Vec<u8>,
    pub sources: Vec<GatheredSource>,
}

struct HitMeta {
    kind: HitShape,
    row_context: RowContext,
    cut: Option<(Vec<u8>, Vec<u8>, Option<usize>)>,
    collection: String,
}

fn hit_meta(plan: &PhysicalPlan) -> HitMeta {
    let inner = peel_shape_wrappers(plan);
    HitMeta {
        kind: classify_hit_shape(inner),
        row_context: crate::bridge::envelope::describe_row_context(inner),
        cut: vector_hit_cut(inner),
        collection: hit_collection_name(inner).unwrap_or_default(),
    }
}

async fn flatten_child_payload(
    state: &SharedState,
    ctx: ReadScope<'_>,
    meta: &HitMeta,
    merged: Vec<u8>,
) -> crate::Result<Vec<u8>> {
    match meta.kind {
        HitShape::Vector => {
            let merged = match &meta.cut {
                Some((rls_filters, where_filters, top_k)) => filter_vector_hits(
                    &merged,
                    rls_filters,
                    where_filters,
                    *top_k,
                    &crate::control::crs_context::crs_context_for(state),
                )?,
                None => merged,
            };
            let wanted = vector_hit_surrogates(&merged)
                .into_iter()
                .map(Surrogate::new);
            let keys = resolve_surrogate_pks(
                state,
                ctx.database_id,
                ctx.tenant_id,
                &meta.collection,
                wanted,
            )
            .await?;
            flatten_vector_hits_to_relational_rows(&merged, |surrogate| {
                keys.get(Surrogate::new(surrogate)).map(str::to_owned)
            })
        }
        HitShape::Hybrid => {
            let wanted = hybrid_hit_surrogates(&merged)
                .into_iter()
                .map(Surrogate::new);
            let keys = resolve_surrogate_pks(
                state,
                ctx.database_id,
                ctx.tenant_id,
                &meta.collection,
                wanted,
            )
            .await?;
            flatten_hybrid_hits_to_relational_rows(&merged, |key| {
                keys.get(parse_surrogate_hex(key)?).map(str::to_owned)
            })
        }
        HitShape::ArrayRows => Ok(merged),
        HitShape::None => flatten_rows_in_context(&merged, meta.row_context),
    }
}

async fn finish_child_rows(
    state: &SharedState,
    ctx: ReadScope<'_>,
    meta: &HitMeta,
    payload: Vec<u8>,
    sources: Vec<GatheredSource>,
) -> crate::Result<ChildRows> {
    let rows = flatten_child_payload(state, ctx, meta, payload).await?;
    Ok(ChildRows { rows, sources })
}

/// Materialize a coordinator-side child plan into relational rows.
///
/// Unwraps `Exchange{Gather}` / `Exchange{Broadcast}`, resolves any Exchange
/// nested inside the body, gathers the body across all vShards, finalizes
/// a partial-aggregate payload, and flattens hit-shaped payloads to columned
/// rows with the surrogate resolved to the user PK. An in-transaction read
/// records each base collection in `captures` on the vShards it read.
pub(in crate::control::server::exchange::resolve) async fn materialize_child_rows(
    state: &SharedState,
    ctx: ReadScope<'_>,
    captures: &mut Vec<DistributedReadCapture>,
    input: PhysicalPlan,
) -> crate::Result<ChildRows> {
    let stated = StatedKeys::of(&input);
    let child = gather_child_rows(state, ctx, captures, input).await?;
    if let Some(stated) = stated {
        stated.check(&child.rows)?;
    }
    Ok(child)
}

async fn gather_child_rows(
    state: &SharedState,
    ctx: ReadScope<'_>,
    captures: &mut Vec<DistributedReadCapture>,
    input: PhysicalPlan,
) -> crate::Result<ChildRows> {
    let sources = gathered_sources(&input, ctx.database_id)?;

    let (child, as_aggregate) = match input {
        PhysicalPlan::Query(QueryOp::Exchange(ExchangeOp {
            child,
            mode: ExchangeMode::Gather { as_aggregate },
        })) => (*child, as_aggregate),
        PhysicalPlan::Query(QueryOp::Exchange(ExchangeOp {
            child,
            mode: ExchangeMode::Broadcast,
        })) => (*child, false),
        other => (other, false),
    };

    let orig_meta = hit_meta(&child);
    let mut child_captures = Vec::new();
    let child = match Box::pin(resolve_exchange(state, ctx, child, &mut child_captures)).await? {
        Resolved::Plan(p, caps) => {
            captures.extend(child_captures);
            captures.extend(caps);
            match Box::pin(super::txn_source_arm::txn_aggregate(
                state, ctx, captures, *p,
            ))
            .await?
            {
                super::txn_source_arm::TxnRewrite::Unchanged(plan) => *plan,
                super::txn_source_arm::TxnRewrite::Resolved(Resolved::Plan(plan, _)) => *plan,
                super::txn_source_arm::TxnRewrite::Resolved(Resolved::Gathered(
                    resp,
                    _wms,
                    caps,
                )) => {
                    captures.extend(caps);
                    return finish_child_rows(
                        state,
                        ctx,
                        &orig_meta,
                        resp.payload.to_vec(),
                        sources,
                    )
                    .await;
                }
                super::txn_source_arm::TxnRewrite::Resolved(Resolved::Stream(stream)) => {
                    let resp = stream_to_response(stream).await?;
                    return finish_child_rows(
                        state,
                        ctx,
                        &orig_meta,
                        resp.payload.to_vec(),
                        sources,
                    )
                    .await;
                }
            }
        }
        Resolved::Gathered(resp, _wms, caps) => {
            captures.extend(child_captures);
            captures.extend(caps);
            return finish_child_rows(state, ctx, &orig_meta, resp.payload.to_vec(), sources).await;
        }
        Resolved::Stream(stream) => {
            captures.extend(child_captures);
            let resp = stream_to_response(stream).await?;
            return finish_child_rows(state, ctx, &orig_meta, resp.payload.to_vec(), sources).await;
        }
    };

    let meta = hit_meta(&child);
    let probe_collection = ctx
        .txn_id
        .is_some()
        .then(|| unmaterialized_probe_collection(&child))
        .flatten();

    let coordinator_local = (child.collection().is_none()
        || matches!(
            &child,
            PhysicalPlan::Query(QueryOp::Aggregate { input: Some(_), .. })
        ))
        && !child.is_sharded_source()
        && !plan_contains_cluster_partitioned_leaf(&child);
    let _spill_guard = crate::control::server::exchange::PlanSpillGuard::from_plan(
        std::sync::Arc::clone(&state.spill_quota),
        &child,
    );
    let outcome: GatherOutcome = if coordinator_local {
        gather_single_owning_core(
            state,
            ctx.tenant_id,
            ctx.database_id,
            child,
            nodedb_types::CollectionKey::from_bare(ctx.database_id, "").vshard(),
            ctx.trace_id,
            ctx.txn_id,
        )
        .await?
    } else {
        gather_all_vshards(state, child, ctx).await?
    };

    push_collection_capture(
        state,
        ctx,
        probe_collection.as_deref(),
        &outcome.read_vshards,
        captures,
    )?;

    let merged = match meta.kind {
        HitShape::ArrayRows => outcome.merged_array()?,
        _ => outcome.merged_rows(as_aggregate)?,
    };
    finish_child_rows(state, ctx, &meta, merged, sources).await
}

/// Resolve a `QueryOp::PostProcess` node: materialize the child's rows on the
/// coordinator, then lower to a `ProviderScan` that applies filter → offset →
/// sort → distinct → project → limit on a single core (its existing tail).
/// This keeps "run exactly once over the full union" correct: the child is
/// gathered here, so the relational tail never runs per-shard.
pub(super) async fn resolve_post_process(
    state: &SharedState,
    ctx: ReadScope<'_>,
    captures: &mut Vec<DistributedReadCapture>,
    fields: PostProcessFields,
) -> crate::Result<Resolved> {
    let PostProcessFields {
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
    } = fields;

    let join_sides = super::join_sides::merged_join_sides(&input);
    let origins = super::join_sides::merged_join_side_collections(&input);
    let ChildRows { rows, mut sources } =
        materialize_child_rows(state, ctx, captures, *input).await?;
    super::join_sides::record_join_sides(&mut sources, join_sides);
    // The rows of a named relation take their bare names, and each renamed
    // column keeps the collection its redaction rules come from.
    let rows = match input_rows {
        SideRows::Derived => {
            super::rekey_merged::rekey_inline_if_merged(rows, &mut sources, &origins)?
        }
        SideRows::Plain | SideRows::Chain => rows,
    };
    Ok(Resolved::Plan(
        Box::new(PhysicalPlan::Query(QueryOp::ProviderScan {
            provider: None,
            rows,
            sources,
            filters,
            rls_filters: Vec::new(),
            projection,
            computed_columns,
            window_functions,
            sort_keys,
            limit,
            offset,
            distinct,
            // Filled rows: the child was read at its own cuts.
            system_time: nodedb_types::SystemTimeScope::Current,
            spill_path: None,
        })),
        Vec::new(),
    ))
}
