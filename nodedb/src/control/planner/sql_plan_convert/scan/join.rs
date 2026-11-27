// SPDX-License-Identifier: BUSL-1.1

//! Hash-join converter and the filter/condition merger and bitmap-hint plan
//! synthesis it depends on.

use nodedb_sql::planner::bitmap_emit::predicate::BitmapHint;
use nodedb_sql::types::{JoinType, SqlPlan};

use crate::bridge::envelope::PhysicalPlan;
use crate::types::DatabaseId;
use nodedb_physical::physical_plan::*;

use super::super::aggregate::{
    extract_join_projection_specs, extract_scan_alias, serialize_join_computed_projection,
};
use super::super::convert::convert_one;
use super::super::filter::{expr_filter_qualified, serialize_join_post_filters};
use super::super::filter_scan_side::serialize_scan_side_filters;
use super::super::scan_params::JoinPlanParams;
use super::super::value::sql_value_to_string;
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
    extract_scan_alias(plan).or_else(|| super::super::aggregate::extract_collection_name(plan))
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
    let value_str = sql_value_to_string(&hint.primary_value);
    Some(Box::new(PhysicalPlan::Document(DocumentOp::IndexedFetch {
        collection,
        path: hint.field.clone(),
        value: value_str,
        also: Vec::new(),
        filters: Vec::new(),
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
    let mut left_collection = super::super::aggregate::join_side_collection(left, p.ctx);
    let mut right_collection = super::super::aggregate::join_side_collection(right, p.ctx);
    // RAW (non-db-qualified) names for the cost-model stats lookup: `ANALYZE`
    // keys its persisted column stats by the bare collection name, so the
    // shuffle cost model must look them up by the same raw name (not the
    // db-qualified token used for storage routing).
    // An input-sourced join side carries no routing collection; its rows come
    // from `left_input` / `right_input`.
    let mut left_raw = super::super::aggregate::extract_collection_name(left);
    let mut right_raw = super::super::aggregate::extract_collection_name(right);
    let mut left_alias = side_qualifier(left);
    let mut right_alias = side_qualifier(right);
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
    let right_tail = super::join_side::lateral_inner_tail(right);
    let right_input = match &right_tail {
        Some(tail) => Some(super::join_side::embedded_side(tail, tenant_id, ctx)?),
        None if super::join_side::reads_lateral_rows(right) => {
            Some(super::join_side::embedded_side(right, tenant_id, ctx)?)
        }
        None => super::super::aggregate::inline_join_side(right, tenant_id, ctx)?,
    };
    // An embedded side reads its rows from its input and names no routing
    // collection, as an embedded temporal side does.
    if right_tail.is_some() {
        right_collection.clear();
    }

    let mut left_scan_filters = side_scan_filters(left, left_input.is_some())?;
    let mut right_scan_filters = side_scan_filters(right, right_input.is_some())?;

    // RIGHT JOIN → swap sides and convert to LEFT JOIN.
    let mut on_keys = on.to_vec();
    let mut left_input = left_input;
    let mut right_input = right_input;
    let effective_join_type = match join_type {
        JoinType::Right => {
            std::mem::swap(&mut left_collection, &mut right_collection);
            std::mem::swap(&mut left_raw, &mut right_raw);
            std::mem::swap(&mut left_alias, &mut right_alias);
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
    let bitmap_hints = nodedb_sql::planner::bitmap_emit::hashjoin::analyze_join_sides(left, right);
    let (mut raw_left_bm, mut raw_right_bm) = (bitmap_hints.left, bitmap_hints.right);
    // A side the coordinator materializes reads its rows from its embedded
    // plan, so no index bitmap narrows it.
    if super::join_side::reads_lateral_rows(left) {
        raw_left_bm = None;
    }
    if right_tail.is_some() || super::join_side::reads_lateral_rows(right) {
        raw_right_bm = None;
    }
    if join_type.as_str() == "right" {
        std::mem::swap(&mut raw_left_bm, &mut raw_right_bm);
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
mod tests {
    use std::sync::{Arc, RwLock};

    use nodedb_sql::types::{EngineType, JoinType};
    use nodedb_sql::{TemporalScope, ValidTime};

    use super::*;
    use crate::control::planner::sql_plan_convert::{ConvertContext, PlanningPurpose};
    use crate::control::security::credential::CredentialStore;
    use crate::control::surrogate::SurrogateAssigner;
    use crate::control::surrogate::registry::SurrogateRegistry;
    use crate::control::surrogate::wal_appender::NoopWalAppender;
    use crate::types::TenantId;

    fn context() -> ConvertContext {
        let credentials = Arc::new(CredentialStore::new().expect("in-memory credential store"));
        ConvertContext {
            purpose: PlanningPurpose::Execute,
            retention_registry: None,
            array_catalog: None,
            credentials: None,
            surrogate_assigner: Arc::new(SurrogateAssigner::new(
                Arc::new(RwLock::new(SurrogateRegistry::new())),
                credentials,
                Arc::new(NoopWalAppender),
            )),
            bitemporal_retention_registry: None,
            max_vector_dim: 0,
            database_id: DatabaseId::DEFAULT,
            tenant_id: TenantId::new(1),
            force_shuffle_join: false,
            shuffle_num_parts: 0,
            force_shuffle_agg: false,
            shuffle_agg_num_parts: 0,
            broadcast_threshold_bytes: 0,
            shuffle_agg_threshold: 0,
            prefetched: Default::default(),
            reads_txn_snapshot: false,
        }
    }

    /// The join an equi-correlated LATERAL with no LIMIT lowers to. The
    /// statement's one temporal scope sits on both sides.
    fn lateral_join(valid_time: ValidTime) -> SqlPlan {
        let temporal = TemporalScope {
            valid_time,
            ..TemporalScope::default()
        };
        let scan = |name: &str| SqlPlan::Scan {
            collection: name.to_string(),
            alias: Some(name.to_string()),
            engine: EngineType::DocumentStrict,
            filters: Vec::new(),
            projection: Vec::new(),
            sort_keys: Vec::new(),
            limit: None,
            offset: 0,
            distinct: false,
            window_functions: Vec::new(),
            temporal,
        };
        SqlPlan::Join {
            left: Box::new(scan("outer_side")),
            right: Box::new(scan("inner_side")),
            on: vec![("outer_side.k".to_string(), "inner_side.k".to_string())],
            join_type: JoinType::Inner,
            condition: None,
            limit: None,
            projection: Vec::new(),
            filters: Vec::new(),
        }
    }

    /// The valid time the side's engine scan reads at.
    fn side_valid_at(side: &Option<Box<PhysicalPlan>>) -> Option<i64> {
        let mut plan = side.as_deref().expect("a temporal side lowers to a child");
        if let PhysicalPlan::Query(QueryOp::Exchange(ExchangeOp { child, .. })) = plan {
            plan = child.as_ref();
        }
        match plan {
            PhysicalPlan::Document(DocumentOp::Scan { valid_at_ms, .. }) => *valid_at_ms,
            other => panic!("expected a document scan, got {other:?}"),
        }
    }

    #[test]
    fn both_sides_of_a_lowered_lateral_read_the_statement_valid_time() {
        let tasks = convert_one(
            &lateral_join(ValidTime::At(5)),
            TenantId::new(1),
            &context(),
        )
        .expect("a valid-time instant converts");
        let PhysicalPlan::Query(QueryOp::HashJoin {
            left_input,
            right_input,
            ..
        }) = &tasks[0].plan
        else {
            panic!("expected a hash join, got {:?}", tasks[0].plan);
        };
        assert_eq!(side_valid_at(left_input), Some(5));
        assert_eq!(side_valid_at(right_input), Some(5));
    }

    #[test]
    fn a_lowered_lateral_refuses_a_valid_time_range() {
        let refused = convert_one(
            &lateral_join(ValidTime::Range(1, 5)),
            TenantId::new(1),
            &context(),
        );
        assert!(
            matches!(refused, Err(crate::Error::FeatureNotSupported { .. })),
            "{refused:?}"
        );
    }

    /// An equi-join of two plain scans, as `IN` / `NOT IN` subqueries lower.
    fn equi_join(join_type: JoinType) -> SqlPlan {
        let SqlPlan::Join {
            left, right, on, ..
        } = lateral_join(ValidTime::Any)
        else {
            unreachable!("lateral_join builds a join")
        };
        SqlPlan::Join {
            left,
            right,
            on,
            join_type,
            condition: None,
            limit: None,
            projection: Vec::new(),
            filters: Vec::new(),
        }
    }

    /// Even with shuffle forced, `NOT IN` lowers to a plain hash join: the
    /// resolver then gathers the whole build side onto the probe task, so
    /// its NULL facts are global. `NOT EXISTS` still shuffles.
    #[test]
    fn not_in_never_shuffles() {
        let mut ctx = context();
        ctx.force_shuffle_join = true;
        let tasks = convert_one(&equi_join(JoinType::AntiNullAware), TenantId::new(1), &ctx)
            .expect("NOT IN converts");
        let PhysicalPlan::Query(QueryOp::HashJoin { join_type, .. }) = &tasks[0].plan else {
            panic!("expected a plain hash join, got {:?}", tasks[0].plan);
        };
        assert_eq!(join_type, "anti_null_aware");

        let tasks = convert_one(&equi_join(JoinType::Anti), TenantId::new(1), &ctx)
            .expect("NOT EXISTS converts");
        assert!(matches!(
            &tasks[0].plan,
            PhysicalPlan::Query(QueryOp::Exchange(ExchangeOp {
                mode: ExchangeMode::Shuffle { .. },
                ..
            }))
        ));
    }

    #[test]
    fn shuffle_rejects_join_tail_semantics() {
        assert!(shuffle_supports_join_tail(&[], &[], &[], &[]));
        assert!(!shuffle_supports_join_tail(
            &[JoinProjection {
                source: "left.id".into(),
                output: "id".into(),
            }],
            &[],
            &[],
            &[],
        ));
        assert!(!shuffle_supports_join_tail(&[], &[1], &[], &[]));
        assert!(!shuffle_supports_join_tail(&[], &[], &[1], &[]));
        assert!(!shuffle_supports_join_tail(&[], &[], &[], &[1]));
    }
}
