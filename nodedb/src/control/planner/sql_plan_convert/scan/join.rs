// SPDX-License-Identifier: BUSL-1.1

//! Hash-join converter and the filter/condition merger and bitmap-hint plan
//! synthesis it depends on.

use nodedb_sql::planner::bitmap_emit::predicate::BitmapHint;
use nodedb_sql::types::{JoinType, SqlPlan};

use crate::bridge::envelope::PhysicalPlan;
use crate::types::DatabaseId;
use nodedb_physical::physical_plan::*;

use super::super::aggregate::{
    extract_join_projection_specs, scan_qualifier, serialize_join_computed_projection,
};
use super::super::convert::convert_one;
use super::super::filter::{expr_filter_qualified, serialize_join_post_filters};
use super::super::filter_scan_side::serialize_scan_side_filters;
use super::super::scan_params::JoinPlanParams;
use nodedb_physical::physical_task::{PhysicalTask, PostSetOp};

/// Serialize a residual `ON` predicate separately from post-join `WHERE`
/// filters. Outer joins must decide whether a candidate matched using the ON
/// predicate before emitting a null-extended row; applying it as a WHERE
/// predicate would incorrectly discard that row.
fn serialize_join_condition(
    condition: &Option<nodedb_sql::types::SqlExpr>,
) -> crate::Result<Vec<u8>> {
    let Some(condition) = condition else {
        return Ok(Vec::new());
    };
    zerompk::to_msgpack_vec(&vec![expr_filter_qualified(condition)]).map_err(|e| {
        crate::Error::Serialization {
            format: "msgpack".into(),
            detail: format!("join condition serialization: {e}"),
        }
    })
}

/// The qualifier a join side's columns carry in the merged row.
///
/// It is the name SQL qualifies the side's columns with, and the planner
/// rewrites every column reference over the join to it: the scan alias when
/// the query gives one, else the bare relation name. This holds for a
/// collection scanned by name and for an embedded catalog or temporal scan.
/// An `ARRAY_*` table function side names no relation in its plan, so its
/// columns stay unqualified, and the planner leaves references to it bare.
fn side_qualifier(plan: &SqlPlan) -> Option<String> {
    // A derived table side is a one-definition CTE whose outer query scans
    // the derived alias. Its rows come from the body, embedded as the join
    // input, and its columns are qualified by the alias.
    if let SqlPlan::Cte(cte) = plan {
        return side_qualifier(&cte.outer);
    }
    scan_qualifier(plan)
}

/// The qualifier of one side of a hash join that routes to `collection`.
///
/// A nested join without a projection qualifies each column of its rows
/// itself. When it routes to no collection it has no name of its own here, so
/// the side stays distinct from a derived relation, which has an alias and no
/// collection.
fn joined_side_qualifier(plan: &SqlPlan, collection: &str) -> Option<String> {
    match plan {
        SqlPlan::Join { projection, .. } if collection.is_empty() && projection.is_empty() => None,
        _ => side_qualifier(plan),
    }
}

/// What the rows of a join side are. A derived table or a CTE reference is a
/// one-definition CTE. A join with a list of its own emits that list.
fn side_rows(plan: &SqlPlan) -> SideRows {
    match plan {
        SqlPlan::Cte(_) => SideRows::Derived,
        SqlPlan::Join { projection, .. } if projection.is_empty() => SideRows::Chain,
        SqlPlan::Join { .. } => SideRows::Derived,
        _ => SideRows::Plain,
    }
}

/// Whether a join of `join_type` gives the same rows when both sides are
/// hash-partitioned by its keys. `NOT IN` needs whole-build-side facts (any
/// NULL key, any row at all) that no partition holds. A correlated `NOT IN`
/// needs each group's NULL facts, and a scalar left join counts each outer
/// row's matches, so both read the whole build side. A keyless join has no
/// key to partition by.
fn partitions_by_key(join_type: JoinType) -> bool {
    match join_type {
        JoinType::Inner
        | JoinType::Left
        | JoinType::Right
        | JoinType::Full
        | JoinType::Semi
        | JoinType::Anti => true,
        JoinType::AntiNullAware
        | JoinType::AntiNullAwareCorrelated
        | JoinType::ScalarLeft
        | JoinType::ScalarCross
        | JoinType::Cross => false,
    }
}

fn shuffle_supports_join_tail(
    projection: &[JoinProjection],
    computed_projection: &[u8],
    join_filters: &[u8],
    post_filters: &[u8],
) -> bool {
    projection.is_empty()
        && computed_projection.is_empty()
        && join_filters.is_empty()
        && post_filters.is_empty()
}

/// Serialize a join side's own `WHERE` predicates when that side is scanned by
/// name. A side lowered to a child plan carries its predicates inside that
/// plan, so its slot stays empty.
fn side_scan_filters(plan: &SqlPlan, has_input: bool) -> crate::Result<Vec<u8>> {
    if has_input {
        return Ok(Vec::new());
    }
    match plan {
        SqlPlan::Scan { filters, .. } => serialize_scan_side_filters(filters),
        _ => Ok(Vec::new()),
    }
}

/// Build a `PhysicalPlan` bitmap-producer sub-plan from a `BitmapHint`.
///
/// Returns `None` for hint shapes that cannot be represented as an
/// `IndexedFetch` (e.g. non-string primary values that have no reasonable
/// index-path encoding). The caller treats `None` as "no bitmap pushdown".
fn bitmap_hint_to_plan(hint: &BitmapHint, database_id: DatabaseId) -> Option<Box<PhysicalPlan>> {
    if !hint.extra_values.is_empty() {
        return None;
    }
    let collection = nodedb_types::QualifiedCollection::new(database_id, &hint.collection);
    let value_str = super::super::value::sql_value_to_index_text(&hint.primary_value);
    Some(Box::new(PhysicalPlan::Document(DocumentOp::IndexedFetch {
        collection,
        path: hint.field.clone(),
        value: value_str,
        values: Vec::new(),
        also: Vec::new(),
        filters: Vec::new(),
        rls_filters: Vec::new(),
        projection: Vec::new(),
        // The bitmap must hold every matching row, or the join drops rows
        // past the cut. The fetch is bounded by the scan byte budget alone.
        limit: usize::MAX,
        offset: 0,
        sort_keys: Vec::new(),
        // The bitmap reads the versioned index at the side's cutoff, so it
        // holds the rows the side reads.
        system_time: hint.system_time,
    })))
}

pub(in crate::control::planner::sql_plan_convert) fn convert_join(
    p: JoinPlanParams<'_>,
) -> crate::Result<Vec<PhysicalTask>> {
    let JoinPlanParams {
        left,
        right,
        on,
        join_type,
        condition,
        limit,
        projection,
        filters,
        tenant_id,
        ctx,
    } = p;
    let right_tail = super::join_side::lateral_inner_tail(*join_type, right);
    let right_for_scan = super::join_side::lateral_inner_scan_all_fields(*join_type, right);
    let mut left_collection = super::super::aggregate::join_side_collection(left, p.ctx);
    let mut right_collection = if right_tail.is_some() {
        String::new()
    } else {
        super::super::aggregate::join_side_collection(&right_for_scan, p.ctx)
    };
    // RAW (non-db-qualified) names for the cost-model stats lookup: `ANALYZE`
    // keys its persisted column stats by the bare collection name, so the
    // shuffle cost model must look them up by the same raw name (not the
    // db-qualified token used for storage routing).
    // An input-sourced join side carries no routing collection; its rows come
    // from `left_input` / `right_input`.
    let mut left_raw = super::super::aggregate::extract_collection_name(left);
    let mut right_raw = super::super::aggregate::extract_collection_name(right);
    let mut left_alias = joined_side_qualifier(left, &left_collection);
    let mut right_alias = joined_side_qualifier(right, &right_collection);
    let (mut left_rows, mut right_rows) = (side_rows(left), side_rows(right));
    let join_projection = extract_join_projection_specs(projection);
    let computed_projection = serialize_join_computed_projection(projection)?;
    let join_filter_bytes = serialize_join_condition(condition)?;
    let filter_bytes = serialize_join_post_filters(filters)?;

    // Check if the left side is a nested join (multi-way join).
    // If so, convert the inner join to a physical plan and pass it
    // as `left_input` so the executor runs it first. Sharded nested
    // joins are wrapped in Exchange{Broadcast} so the coordinator
    // gathers the nested join result and embeds it.
    // A LATERAL side reads its outer side on the coordinator, so it embeds
    // whole and never broadcasts.
    let left_input = if super::join_side::reads_lateral_rows(left) {
        Some(super::join_side::embedded_side(left, tenant_id, ctx)?)
    } else if matches!(left, SqlPlan::Join { .. }) {
        let inner_tasks = convert_one(left, tenant_id, ctx)?;
        inner_tasks.into_iter().next().map(|t| {
            let plan = t.plan;
            if plan.is_sharded_source() {
                Box::new(PhysicalPlan::Query(QueryOp::Exchange(ExchangeOp {
                    child: Box::new(plan),
                    mode: ExchangeMode::Broadcast,
                })))
            } else {
                Box::new(plan)
            }
        })
    } else {
        // Catalog left scans lower to an embedded `ProviderScan` (returns
        // `Some`); plain user-collection scans stay `None` and are scanned by
        // name via `left_collection`.
        super::super::aggregate::inline_join_side(left, tenant_id, ctx)?
    };
    // A LATERAL inner side that evaluates entries joins through a tail that
    // adds each entry's value to the stored row.
    let right_input = match &right_tail {
        Some(tail) => Some(super::join_side::embedded_side(tail, tenant_id, ctx)?),
        None if super::join_side::reads_lateral_rows(right) => {
            Some(super::join_side::embedded_side(right, tenant_id, ctx)?)
        }
        None => super::super::aggregate::inline_join_side(&right_for_scan, tenant_id, ctx)?,
    };

    let mut left_scan_filters = side_scan_filters(left, left_input.is_some())?;
    let mut right_scan_filters = side_scan_filters(&right_for_scan, right_input.is_some())?;

    // RIGHT JOIN → swap sides and convert to LEFT JOIN.
    let mut on_keys = on.to_vec();
    let mut left_input = left_input;
    let mut right_input = right_input;
    let effective_join_type = match join_type {
        JoinType::Right => {
            std::mem::swap(&mut left_collection, &mut right_collection);
            std::mem::swap(&mut left_raw, &mut right_raw);
            std::mem::swap(&mut left_alias, &mut right_alias);
            std::mem::swap(&mut left_rows, &mut right_rows);
            std::mem::swap(&mut left_input, &mut right_input);
            std::mem::swap(&mut left_scan_filters, &mut right_scan_filters);
            on_keys = on_keys.into_iter().map(|(l, r)| (r, l)).collect();
            "left".to_string()
        }
        // The executor checks the scalar side holds at most one row.
        JoinType::ScalarCross => SCALAR_CROSS_JOIN.to_string(),
        // The executor checks each outer row matches at most one row.
        JoinType::ScalarLeft => SCALAR_LEFT_JOIN.to_string(),
        JoinType::AntiNullAwareCorrelated => ANTI_NULL_AWARE_CORRELATED_JOIN.to_string(),
        JoinType::Inner
        | JoinType::Left
        | JoinType::Full
        | JoinType::Semi
        | JoinType::Anti
        | JoinType::AntiNullAware
        | JoinType::Cross => join_type.as_str().to_string(),
    };

    // Analyze join children for selective-predicate bitmap pushdown.
    // The analysis runs on the *original* (pre-swap) children since it inspects
    // SqlPlan shape. After the RIGHT→LEFT swap, we swap the resulting hints too.
    let bitmap_hints =
        nodedb_sql::planner::bitmap_emit::hashjoin::analyze_join_sides(left, &right_for_scan);
    let (mut raw_left_bm, mut raw_right_bm) = (bitmap_hints.left, bitmap_hints.right);
    if join_type.as_str() == "right" {
        std::mem::swap(&mut raw_left_bm, &mut raw_right_bm);
    }
    // A side with an embedded input reads its rows from that plan, so no index
    // bitmap narrows it.
    if left_input.is_some() {
        raw_left_bm = None;
    }
    if right_input.is_some() {
        raw_right_bm = None;
    }
    let db_id = p.ctx.database_id;
    let left_bitmap = raw_left_bm.and_then(|h| bitmap_hint_to_plan(&h, db_id));
    let right_bitmap = raw_right_bm.and_then(|h| bitmap_hint_to_plan(&h, db_id));

    let vshard =
        nodedb_types::CollectionKey::from_qualified_str(p.ctx.database_id, &left_collection)?
            .vshard();

    // Shuffle eligibility. A whole-join shuffle is only *structurally* valid
    // when BOTH sides are plain sharded user collections scanned by name — i.e.
    // both `*_input` slots are `None` (no embedded catalog `ProviderScan` and no
    // nested-join sub-plan) — and the join is a real equi-join (`on_keys`
    // non-empty). Anything else (nested joins, catalog sides, cross/keyless
    // joins) keeps the default broadcast/local plan unchanged.
    //
    // The two inputs are left as BARE name scans (`left_input` /
    // `right_input` stay `None`); the coordinator resolver builds the per-side
    // scan fragments from the collection names and drives the producers.
    //
    // Given structural eligibility, shuffle is selected when EITHER:
    //   1. the operator forced it via `nodedb.force_shuffle_join` (manual
    //      override always wins), OR
    //   2. the ANALYZE-driven cost model picks it (both sides large enough that
    //      neither is cheap to broadcast). Un-analyzed collections fall back to
    //      broadcast — see `join_cost::cost_model_picks_shuffle`.
    let structurally_shufflable = !on_keys.is_empty()
        && partitions_by_key(*join_type)
        && left_input.is_none()
        && right_input.is_none()
        // Shuffle consumers currently execute only the bare equi-join. Keep
        // joins with coordinator-side semantics on the broadcast/local path
        // until the shuffle protocol carries and reapplies the full tail.
        && shuffle_supports_join_tail(
            &join_projection,
            &computed_projection,
            &join_filter_bytes,
            &filter_bytes,
        );
    let shuffle_eligible = structurally_shufflable
        && (p.ctx.force_shuffle_join
            || super::join_cost::cost_model_picks_shuffle(
                p.ctx,
                left_raw.as_deref().unwrap_or(""),
                right_raw.as_deref().unwrap_or(""),
            ));

    // Shuffle hash keys mirror the resolver's per-side split: the LEFT column of
    // each `on` pair partitions the probe side, the RIGHT column the build side
    // (carried as `(left, right)` so the resolver does not re-derive them).
    let shuffle_keys = on_keys.clone();

    let hash_join = PhysicalPlan::Query(QueryOp::HashJoin {
        left_collection: nodedb_types::QualifiedCollection::from_stored(db_id, left_collection)?,
        right_collection: nodedb_types::QualifiedCollection::from_stored(db_id, right_collection)?,
        left_alias,
        right_alias,
        on: on_keys,
        join_type: effective_join_type,
        // `QueryOp::HashJoin.limit` stays `usize`: `usize::MAX` is the
        // sentinel for "no SQL LIMIT". The handler distinguishes this from
        // an explicit limit and bounds a no-LIMIT join by the memory byte
        // budget (surfacing `ResourcesExhausted`) rather than truncating.
        limit: limit.unwrap_or(usize::MAX),
        projection: join_projection,
        computed_projection,
        join_filters: join_filter_bytes,
        post_filters: filter_bytes,
        left_input,
        right_input,
        left_bitmap,
        right_bitmap,
        // Populated by `rls_injection` after conversion, per side, and only
        // when that side is scanned locally (`*_input` is `None`).
        left_rls_filters: Vec::new(),
        right_rls_filters: Vec::new(),
        left_scan_filters,
        right_scan_filters,
        left_rows,
        right_rows,
    });

    let plan = if shuffle_eligible {
        // `num_parts == 0` is the "unset" sentinel: the operator left
        // `nodedb.shuffle_num_parts` unset, so the coordinator resolver defaults
        // it to the cluster data-node count (the convert layer has no view of
        // the routing table). A non-zero value is the operator's explicit
        // partition count and is used verbatim.
        PhysicalPlan::Query(QueryOp::Exchange(ExchangeOp {
            child: Box::new(hash_join),
            mode: ExchangeMode::Shuffle {
                keys: shuffle_keys,
                num_parts: p.ctx.shuffle_num_parts,
            },
        }))
    } else {
        hash_join
    };

    Ok(vec![PhysicalTask {
        tenant_id,
        vshard_id: vshard,
        database_id: p.ctx.database_id,
        plan,
        post_set_op: PostSetOp::None,
        txn_id: None,
    }])
}

#[cfg(test)]
#[path = "join_tests.rs"]
mod tests;
