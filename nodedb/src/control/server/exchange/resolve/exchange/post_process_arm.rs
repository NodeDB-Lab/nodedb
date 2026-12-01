// SPDX-License-Identifier: BUSL-1.1

//! `PostProcess` exchange resolution: materialize the body's rows on the
//! coordinator once, then lower to a `ProviderScan` for the relational tail.

use nodedb_physical::physical_plan::{
    ExchangeMode, ExchangeOp, GatheredSource, PhysicalPlan, QueryOp, SortKeySpec, TextOp, VectorOp,
    plan_contains_cluster_partitioned_leaf,
};
use nodedb_types::Surrogate;

use super::super::array_read_rows::is_cluster_array_read;

use crate::control::server::exchange::full_scan::{ScanSide, read_set_scan_plan};
use crate::control::server::exchange::gather::gather_all_vshards;
use crate::control::server::exchange::gather_outcome::GatherOutcome;
use crate::control::server::exchange::owning_core::gather_single_owning_core;
use crate::control::server::exchange::resolve::capture::DistributedReadCapture;
use crate::control::server::response_translate::hit_key::parse_surrogate_hex;
use crate::control::server::response_translate::pk_resolve::resolve_surrogate_pks;
use crate::control::server::response_translate::vector::filter_vector_hits;
use crate::control::server::shared::authorization::gathered_sources;
use crate::control::state::SharedState;
use crate::data::executor::response_codec::{
    flatten_hybrid_hits_to_relational_rows, flatten_rows_in_context,
    flatten_vector_hits_to_relational_rows, hybrid_hit_surrogates, vector_hit_surrogates,
};

use crate::control::server::exchange::read_scope::ReadScope;

use super::dispatch::resolve_exchange;
use super::entry::Resolved;

/// Fields of a `QueryOp::PostProcess` plan node, carried through resolution
/// as one value instead of as individually threaded arguments.
pub(super) struct PostProcessFields {
    pub input: Box<PhysicalPlan>,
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

/// Whether `plan` emits vector or hybrid search hits, which need their
/// document body and primary key resolved before any relational operator
/// reads them.
pub(in crate::control::server::exchange::resolve) fn emits_search_hits(
    plan: &PhysicalPlan,
) -> bool {
    matches!(
        classify_hit_shape(plan),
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
fn vector_hit_cut(plan: &PhysicalPlan) -> Option<(Vec<u8>, usize)> {
    if let PhysicalPlan::Vector(
        VectorOp::Search {
            rls_filters, top_k, ..
        }
        | VectorOp::MultiSearch {
            rls_filters, top_k, ..
        }
        | VectorOp::SparseSearch {
            filters: rls_filters,
            top_k,
            ..
        },
    ) = plan
    {
        return Some((rls_filters.clone(), *top_k));
    }
    None
}

/// Collection a `PostProcess` child reads, for the surrogate→PK resolver.
///
/// The search ops that emit surrogate-keyed hits carry their collection in a
/// field `PhysicalPlan::collection` does not surface (sparse / multi-vector),
/// so match them explicitly; every other body defers to `collection()`.
fn hit_collection_name(plan: &PhysicalPlan) -> Option<String> {
    match plan {
        PhysicalPlan::Vector(
            VectorOp::Search { collection, .. }
            | VectorOp::MultiSearch { collection, .. }
            | VectorOp::SparseSearch { collection, .. }
            | VectorOp::MultiVectorScoreSearch { collection, .. },
        )
        | PhysicalPlan::Text(
            TextOp::HybridSearch { collection, .. } | TextOp::HybridSearchTriple { collection, .. },
        ) => Some(collection.to_string()),
        other => other.collection().map(str::to_owned),
    }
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

/// Rows of a materialized child, or a resolution the caller returns as-is.
pub(in crate::control::server::exchange::resolve) enum ChildRows {
    /// The child's rows, flattened to the bare relational row shape a
    /// `ProviderScan{provider: None}` consumes, and the requirements of the
    /// child they came from.
    Rows {
        rows: Vec<u8>,
        sources: Vec<GatheredSource>,
    },
    /// The child resolved to a root `Gathered` / `Stream` result. The caller
    /// returns it unchanged.
    Passthrough(Resolved),
}

/// Materialize a coordinator-side child plan into relational rows.
///
/// Unwraps the converter's `Exchange{Gather}` wrapper, resolves any Exchange
/// nested inside the body (a `HashJoin` build-side `Broadcast`), gathers the
/// body across all vShards, finalizes a partial-aggregate payload, and
/// flattens hit-shaped payloads (vector / hybrid) to columned rows with the
/// surrogate resolved to the user PK. An in-transaction read records the
/// child's base collection in `captures` on the vShards it read.
pub(in crate::control::server::exchange::resolve) async fn materialize_child_rows(
    state: &SharedState,
    ctx: ReadScope<'_>,
    captures: &mut Vec<DistributedReadCapture>,
    input: PhysicalPlan,
) -> crate::Result<ChildRows> {
    let ReadScope {
        database_id,
        tenant_id,
        trace_id,
        txn_id,
        ..
    } = ctx;

    // The rows replace `input` in the plan, so they carry its requirements
    // into the authorization of the resolved plan.
    let sources = gathered_sources(&input, database_id)?;

    // The converter wraps a sharded body in `Exchange{Gather}`; unwrap
    // it so the child is the real body plan (a plain body has no
    // wrapper and routes to its owning vShard directly).
    let (child, as_aggregate) = match input {
        PhysicalPlan::Query(QueryOp::Exchange(ExchangeOp {
            child,
            mode: ExchangeMode::Gather { as_aggregate },
        })) => (*child, as_aggregate),
        other => (other, false),
    };

    // Resolve any Exchange nested inside the child first (e.g. a
    // `HashJoin` build-side `Broadcast`) so the plan gathered below is
    // self-contained — no Exchange can reach a Data-Plane core.
    let child = match Box::pin(resolve_exchange(state, ctx, child, captures)).await? {
        Resolved::Plan(p) => *p,
        // The unwrapped body is not itself a root Gather / stream;
        // surface these without dropping the caller's tail.
        Resolved::Gathered(resp, wms, caps) => {
            return Ok(ChildRows::Passthrough(Resolved::Gathered(resp, wms, caps)));
        }
        Resolved::Stream(s) => return Ok(ChildRows::Passthrough(Resolved::Stream(s))),
    };

    // Classify the body's row shape so the gathered payload is
    // flattened correctly:
    //  - `Vector`  → vector/sparse/multivec hits (`{id, distance,
    //    doc_id, body}`): merge the document `body` to top-level and
    //    resolve the surrogate to the user PK.
    //  - `Hybrid`  → RRF fusion hits (`{doc_id: hex, <score alias>}`,
    //    no body): resolve `doc_id` to the user PK as `id`.
    //  - `None`    → flat storage rows (document / text `{id, data}`,
    //    columnar, spatial) or computed rows: the ordinary storage
    //    flatten already exposes every column.
    // `collection` and `hit_kind` are captured before the gather
    // consumes `child`.
    let hit_kind = classify_hit_shape(&child);
    // The row shape storage rows arrive in, from the child plan.
    let row_context = crate::bridge::envelope::describe_row_context(&child);
    let hit_cut = vector_hit_cut(&child);
    // Extract the collection from the hit op directly: `collection()`
    // has no arm for sparse / multi-vector search, so it will yield
    // `None` and the PK resolver will be handed an empty collection.
    let hit_collection = hit_collection_name(&child);

    // Record the child's single base collection in the in-transaction
    // read-set on the vShards it read (mirrors the root Gather arm). Autocommit reads skip the catalog lookup.
    let probe_collection: Option<String> = if txn_id.is_some() {
        hit_collection.clone()
    } else {
        None
    };

    // A coordinator-local body (a `ProviderScan` carrying embedded rows, a
    // nested `PostProcess`) reads no per-shard collection. It runs exactly
    // once on the coordinator vshard: fanning it to every core returns its
    // rows once per core.
    let coordinator_local = child.collection().is_none()
        && !child.is_sharded_source()
        && !plan_contains_cluster_partitioned_leaf(&child);
    let _spill_guard = crate::control::server::exchange::PlanSpillGuard::from_plan(
        std::sync::Arc::clone(&state.spill_quota),
        &child,
    );
    let outcome: GatherOutcome = if coordinator_local {
        gather_single_owning_core(
            state,
            tenant_id,
            database_id,
            child,
            nodedb_types::CollectionKey::from_bare(database_id, "").vshard(),
            trace_id,
            txn_id,
        )
        .await?
    } else {
        gather_all_vshards(state, child, ctx).await?
    };

    // A collection the catalog no longer holds records an absence read.
    if let Some(coll) = probe_collection {
        let scan_plan = read_set_scan_plan(
            state,
            database_id,
            tenant_id,
            ScanSide::read_set_only(&coll),
        )?;
        captures.push(DistributedReadCapture {
            scan_plan,
            read_vshards: outcome.read_vshards.clone(),
        });
    }

    // Flatten to the bare relational row shape the `ProviderScan` tail
    // consumes, resolving surrogate→PK for hit-shaped bodies via the
    // catalog so `SELECT id` returns the user PK, not the surrogate. A
    // cluster array read's rows pass through unflattened.
    let coll = hit_collection.unwrap_or_default();
    let rows = match hit_kind {
        HitShape::Vector => {
            let merged = outcome.merged_rows(as_aggregate)?;
            let merged = match &hit_cut {
                Some((rls_filters, top_k)) => filter_vector_hits(
                    &merged,
                    rls_filters,
                    *top_k,
                    &crate::control::crs_context::crs_context_for(state),
                )?,
                None => merged,
            };
            // Every surrogate the flatten can ask for resolves in one batch.
            let wanted = vector_hit_surrogates(&merged)
                .into_iter()
                .map(Surrogate::new);
            let keys = resolve_surrogate_pks(state, database_id, tenant_id, &coll, wanted).await?;
            flatten_vector_hits_to_relational_rows(&merged, |surrogate| {
                keys.get(Surrogate::new(surrogate)).map(str::to_owned)
            })?
        }
        HitShape::Hybrid => {
            let merged = outcome.merged_rows(as_aggregate)?;
            let wanted = hybrid_hit_surrogates(&merged)
                .into_iter()
                .map(Surrogate::new);
            let keys = resolve_surrogate_pks(state, database_id, tenant_id, &coll, wanted).await?;
            flatten_hybrid_hits_to_relational_rows(&merged, |key| {
                keys.get(parse_surrogate_hex(key)?).map(str::to_owned)
            })
        }
        HitShape::ArrayRows => outcome.merged_array()?,
        HitShape::None => {
            flatten_rows_in_context(&outcome.merged_rows(as_aggregate)?, row_context)?
        }
    };
    Ok(ChildRows::Rows { rows, sources })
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
        filters,
        projection,
        computed_columns,
        window_functions,
        sort_keys,
        limit,
        offset,
        distinct,
    } = fields;

    let (rows, sources) = match materialize_child_rows(state, ctx, captures, *input).await? {
        ChildRows::Rows { rows, sources } => (rows, sources),
        ChildRows::Passthrough(resolved) => return Ok(resolved),
    };
    Ok(Resolved::Plan(Box::new(PhysicalPlan::Query(
        QueryOp::ProviderScan {
            provider: None,
            rows,
            sources,
            filters,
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
        },
    ))))
}
