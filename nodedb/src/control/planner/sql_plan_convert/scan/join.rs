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

    fn scan_for_engine(collection: &str, engine: EngineType) -> SqlPlan {
        SqlPlan::Scan {
            collection: collection.to_string(),
            alias: Some(collection.to_string()),
            engine,
            filters: Vec::new(),
            projection: vec![nodedb_sql::types::Projection::Column("id".into())],
            sort_keys: Vec::new(),
            limit: None,
            offset: 0,
            distinct: false,
            window_functions: Vec::new(),
            temporal: nodedb_sql::TemporalScope::default(),
        }
    }

    fn unwrap_hash_join(plan: &PhysicalPlan) -> &QueryOp {
        let mut cur = plan;
        if let PhysicalPlan::Query(QueryOp::Exchange(ExchangeOp { child, .. })) = cur {
            cur = child.as_ref();
        }
        match cur {
            PhysicalPlan::Query(op @ QueryOp::HashJoin { .. }) => op,
            other => panic!("expected HashJoin (possibly under Exchange), got {other:?}"),
        }
    }

    fn unwrap_broadcast(plan: &PhysicalPlan) -> &PhysicalPlan {
        match plan {
            PhysicalPlan::Query(QueryOp::Exchange(ExchangeOp {
                child,
                mode: ExchangeMode::Broadcast,
            })) => child.as_ref(),
            other => panic!("expected Exchange::Broadcast, got {other:?}"),
        }
    }

    #[test]
    fn plain_in_subquery_scan_keeps_by_name_join_side() {
        for engine in [
            EngineType::DocumentStrict,
            EngineType::DocumentSchemaless,
            EngineType::Columnar,
            EngineType::KeyValue,
        ] {
            let join = SqlPlan::Join {
                left: Box::new(scan_for_engine("outer_t", engine)),
                right: Box::new(scan_for_engine("inner_t", engine)),
                on: vec![("id".into(), "id".into())],
                join_type: JoinType::Semi,
                condition: None,
                limit: None,
                projection: Vec::new(),
                filters: Vec::new(),
            };
            let tasks = convert_one(&join, TenantId::new(1), &context()).expect("converts");
            let QueryOp::HashJoin {
                left_collection,
                right_collection,
                left_input,
                right_input,
                ..
            } = unwrap_hash_join(&tasks[0].plan)
            else {
                unreachable!()
            };
            assert!(left_input.is_none(), "{engine:?}");
            assert!(right_input.is_none(), "{engine:?}");
            assert_eq!(left_collection.as_str(), "outer_t", "{engine:?}");
            assert_eq!(right_collection.as_str(), "inner_t", "{engine:?}");
        }
    }

    #[test]
    fn bounded_sorted_distinct_and_computed_scan_sides_embed_into_hash_join() {
        use nodedb_sql::types::{
            CompareOp, Filter, FilterExpr, Projection, SortKey, SqlExpr, SqlValue, WindowSpec,
        };
        let n_col = SqlExpr::Column {
            table: None,
            name: "n".into(),
        };
        let sort_key = SortKey {
            expr: n_col.clone(),
            ascending: false,
            nulls_first: false,
        };
        let eq_filter = Filter {
            expr: FilterExpr::Comparison {
                field: "tag".into(),
                op: CompareOp::Eq,
                value: SqlValue::String("x".into()),
            },
        };
        let window_spec = WindowSpec {
            function: "row_number".into(),
            args: Vec::new(),
            partition_by: Vec::new(),
            order_by: vec![sort_key.clone()],
            alias: "rn".into(),
            frame: Default::default(),
        };

        for engine in [
            EngineType::DocumentStrict,
            EngineType::DocumentSchemaless,
            EngineType::Columnar,
            EngineType::KeyValue,
        ] {
            // 1. LIMIT 1 + single equality filter (verifies right_bitmap cleared too).
            let mut right_limited = scan_for_engine("w", engine);
            if let SqlPlan::Scan {
                filters,
                limit,
                sort_keys,
                ..
            } = &mut right_limited
            {
                *filters = vec![eq_filter.clone()];
                *limit = Some(1);
                *sort_keys = vec![sort_key.clone()];
            }
            let join = SqlPlan::Join {
                left: Box::new(scan_for_engine("w", EngineType::DocumentStrict)),
                right: Box::new(right_limited),
                on: vec![("id".into(), "id".into())],
                join_type: JoinType::AntiNullAware,
                condition: None,
                limit: None,
                projection: Vec::new(),
                filters: Vec::new(),
            };
            let tasks = convert_one(&join, TenantId::new(1), &context()).expect("converts");
            let QueryOp::HashJoin {
                left_collection,
                right_collection,
                left_input,
                right_input,
                right_bitmap,
                right_scan_filters,
                ..
            } = unwrap_hash_join(&tasks[0].plan)
            else {
                unreachable!()
            };
            assert!(left_input.is_none());
            assert_eq!(left_collection.as_str(), "w");
            assert!(
                right_collection.as_str().is_empty(),
                "{engine:?}: embedded side names no collection"
            );
            assert!(
                right_bitmap.is_none(),
                "{engine:?}: embedded side carries no bitmap hint"
            );
            assert!(right_scan_filters.is_empty());
            let embedded = unwrap_broadcast(
                right_input
                    .as_deref()
                    .expect("limited Scan must embed right_input"),
            );
            match embedded {
                PhysicalPlan::Document(DocumentOp::Scan {
                    limit: 1,
                    sort_keys,
                    ..
                }) => assert_eq!(sort_keys.len(), 1),
                PhysicalPlan::Columnar(ColumnarOp::Scan {
                    limit: 1,
                    sort_keys,
                    ..
                }) => assert_eq!(sort_keys.len(), 1),
                PhysicalPlan::Kv(KvOp::Scan {
                    count: 1,
                    sort_keys,
                    ..
                }) => assert_eq!(sort_keys.len(), 1),
                other => panic!("{engine:?}: unexpected embedded plan {other:?}"),
            }

            // 2. OFFSET > 0 + DISTINCT + LIMIT 0 + window + aliased projection.
            for kind in ["limit_zero", "offset_distinct", "window", "computed"] {
                let mut side = scan_for_engine("w", engine);
                if let SqlPlan::Scan {
                    limit,
                    offset,
                    distinct,
                    window_functions,
                    projection,
                    ..
                } = &mut side
                {
                    match kind {
                        "limit_zero" => *limit = Some(0),
                        "offset_distinct" => {
                            *offset = 2;
                            *distinct = true;
                        }
                        "window" => *window_functions = vec![window_spec.clone()],
                        "computed" => {
                            *projection = vec![Projection::Computed {
                                expr: n_col.clone(),
                                alias: "x".into(),
                            }];
                        }
                        _ => unreachable!(),
                    }
                }
                let join = SqlPlan::Join {
                    left: Box::new(scan_for_engine("outer_t", engine)),
                    right: Box::new(side),
                    on: vec![("id".into(), "id".into())],
                    join_type: JoinType::Semi,
                    condition: None,
                    limit: None,
                    projection: Vec::new(),
                    filters: Vec::new(),
                };
                let tasks = convert_one(&join, TenantId::new(1), &context()).expect("converts");
                let QueryOp::HashJoin {
                    right_collection,
                    right_input,
                    ..
                } = unwrap_hash_join(&tasks[0].plan)
                else {
                    unreachable!()
                };
                assert!(right_collection.as_str().is_empty(), "{engine:?}/{kind}");
                assert!(right_input.is_some(), "{engine:?}/{kind}");
            }
        }

        // Verify Columnar/KV OFFSET+DISTINCT routes through embedded PostProcess.
        for engine in [EngineType::Columnar, EngineType::KeyValue] {
            let mut side = scan_for_engine("w", engine);
            if let SqlPlan::Scan {
                offset,
                distinct,
                limit,
                ..
            } = &mut side
            {
                *offset = 2;
                *distinct = true;
                *limit = Some(1);
            }
            let join = SqlPlan::Join {
                left: Box::new(scan_for_engine("outer_t", EngineType::DocumentStrict)),
                right: Box::new(side),
                on: vec![("id".into(), "id".into())],
                join_type: JoinType::Semi,
                condition: None,
                limit: None,
                projection: Vec::new(),
                filters: Vec::new(),
            };
            let tasks = convert_one(&join, TenantId::new(1), &context()).expect("converts");
            let QueryOp::HashJoin { right_input, .. } = unwrap_hash_join(&tasks[0].plan) else {
                unreachable!()
            };
            let embedded = unwrap_broadcast(right_input.as_deref().expect("embedded"));
            assert!(
                matches!(
                    embedded,
                    PhysicalPlan::Query(QueryOp::PostProcess {
                        offset: 2,
                        distinct: true,
                        limit: Some(1),
                        ..
                    })
                ),
                "{engine:?}: expected PostProcess, got {embedded:?}"
            );
        }

        // Left side with LIMIT also embeds cleanly and clears left_collection + left_bitmap.
        let mut left_limited = scan_for_engine("outer_t", EngineType::DocumentStrict);
        if let SqlPlan::Scan { filters, limit, .. } = &mut left_limited {
            *filters = vec![eq_filter];
            *limit = Some(2);
        }
        let join = SqlPlan::Join {
            left: Box::new(left_limited),
            right: Box::new(scan_for_engine("w", EngineType::DocumentStrict)),
            on: vec![("id".into(), "id".into())],
            join_type: JoinType::Inner,
            condition: None,
            limit: None,
            projection: Vec::new(),
            filters: Vec::new(),
        };
        let tasks = convert_one(&join, TenantId::new(1), &context()).expect("converts");
        let QueryOp::HashJoin {
            left_collection,
            left_input,
            left_bitmap,
            left_scan_filters,
            ..
        } = unwrap_hash_join(&tasks[0].plan)
        else {
            unreachable!()
        };
        assert!(left_collection.as_str().is_empty());
        assert!(left_input.is_some());
        assert!(left_bitmap.is_none());
        assert!(left_scan_filters.is_empty());
    }

    #[test]
    fn semi_join_with_aliased_column_or_distinct_computed_preserves_projection() {
        use nodedb_sql::types::{BinaryOp, Projection, SortKey, SqlExpr, SqlValue};

        let n_col = SqlExpr::Column {
            table: None,
            name: "n".into(),
        };
        let n_plus_one = SqlExpr::BinaryOp {
            left: Box::new(n_col.clone()),
            op: BinaryOp::Add,
            right: Box::new(SqlExpr::Literal(SqlValue::Int(1))),
        };
        let id_as_k = Projection::Computed {
            expr: SqlExpr::Column {
                table: None,
                name: "id".into(),
            },
            alias: "k".into(),
        };

        for engine in [
            EngineType::DocumentStrict,
            EngineType::DocumentSchemaless,
            EngineType::Columnar,
            EngineType::KeyValue,
        ] {
            for limited in [true, false] {
                let mut right = scan_for_engine("w", engine);
                if let SqlPlan::Scan {
                    alias,
                    projection,
                    sort_keys,
                    limit,
                    ..
                } = &mut right
                {
                    *alias = None;
                    *projection = vec![id_as_k.clone()];
                    if limited {
                        *limit = Some(1);
                        *sort_keys = vec![SortKey {
                            expr: n_col.clone(),
                            ascending: false,
                            nulls_first: false,
                        }];
                    }
                }
                let join = SqlPlan::Join {
                    left: Box::new(scan_for_engine("w", EngineType::DocumentStrict)),
                    right: Box::new(right),
                    on: vec![("id".into(), "k".into())],
                    join_type: JoinType::Semi,
                    condition: None,
                    limit: None,
                    projection: Vec::new(),
                    filters: Vec::new(),
                };
                let tasks = convert_one(&join, TenantId::new(1), &context()).expect("converts");
                let QueryOp::HashJoin {
                    on,
                    right_collection,
                    right_input,
                    ..
                } = unwrap_hash_join(&tasks[0].plan)
                else {
                    unreachable!()
                };
                assert_eq!(
                    on.as_slice(),
                    [("id".to_string(), "k".to_string())],
                    "{engine:?}"
                );
                assert!(right_collection.as_str().is_empty(), "{engine:?}");
                let embedded = unwrap_broadcast(right_input.as_deref().expect("embedded"));
                match embedded {
                    PhysicalPlan::Document(DocumentOp::Scan {
                        projection,
                        computed_columns,
                        ..
                    }) => {
                        assert!(projection.is_empty());
                        assert!(!computed_columns.is_empty());
                    }
                    PhysicalPlan::Columnar(ColumnarOp::Scan {
                        computed_columns, ..
                    })
                    | PhysicalPlan::Kv(KvOp::Scan {
                        computed_columns, ..
                    }) => assert!(!computed_columns.is_empty()),
                    other => panic!("{engine:?}: unexpected embedded plan {other:?}"),
                }
            }

            let mut distinct_right = scan_for_engine("w", engine);
            if let SqlPlan::Scan {
                alias,
                projection,
                sort_keys,
                distinct,
                offset,
                limit,
                ..
            } = &mut distinct_right
            {
                *alias = None;
                *projection = vec![Projection::Computed {
                    expr: n_plus_one.clone(),
                    alias: "v".into(),
                }];
                *sort_keys = vec![SortKey {
                    expr: n_plus_one.clone(),
                    ascending: true,
                    nulls_first: false,
                }];
                *distinct = true;
                *offset = 1;
                *limit = Some(1);
            }
            let join = SqlPlan::Join {
                left: Box::new(scan_for_engine("w", EngineType::DocumentStrict)),
                right: Box::new(distinct_right),
                on: vec![("n".into(), "v".into())],
                join_type: JoinType::Semi,
                condition: None,
                limit: None,
                projection: Vec::new(),
                filters: Vec::new(),
            };
            let tasks = convert_one(&join, TenantId::new(1), &context()).expect("converts");
            let QueryOp::HashJoin { right_input, .. } = unwrap_hash_join(&tasks[0].plan) else {
                unreachable!()
            };
            let embedded = unwrap_broadcast(right_input.as_deref().expect("embedded"));
            match (engine, embedded) {
                (
                    EngineType::DocumentStrict | EngineType::DocumentSchemaless,
                    PhysicalPlan::Document(DocumentOp::Scan {
                        distinct: true,
                        offset: 1,
                        limit: 1,
                        computed_columns,
                        ..
                    }),
                ) => assert!(!computed_columns.is_empty()),
                (
                    EngineType::Columnar | EngineType::KeyValue,
                    PhysicalPlan::Query(QueryOp::PostProcess {
                        projection,
                        distinct: true,
                        offset: 1,
                        limit: Some(1),
                        computed_columns,
                        ..
                    }),
                ) => {
                    assert_eq!(projection.as_slice(), ["v".to_string()]);
                    assert!(!computed_columns.is_empty());
                }
                other => panic!("{engine:?}: unexpected plan {other:?}"),
            }
        }
    }

    #[test]
    fn lateral_hash_join_with_column_alias_keeps_all_stored_fields() {
        use nodedb_sql::types::{Projection, SqlExpr};

        let mut join = lateral_join(ValidTime::Any);
        if let SqlPlan::Join { right, .. } = &mut join
            && let SqlPlan::Scan { projection, .. } = right.as_mut()
        {
            *projection = vec![Projection::Computed {
                expr: SqlExpr::Column {
                    table: None,
                    name: "amount".into(),
                },
                alias: "a".into(),
            }];
        }

        // Plain current-state scan stays by-name on the right side.
        let tasks = convert_one(&join, TenantId::new(1), &context()).expect("converts");
        let QueryOp::HashJoin {
            right_collection,
            right_input,
            ..
        } = unwrap_hash_join(&tasks[0].plan)
        else {
            unreachable!()
        };
        assert!(right_input.is_none());
        assert_eq!(right_collection.as_str(), "inner_side");

        // Under a transaction snapshot the embedded scan keeps every field.
        let mut txn_ctx = context();
        txn_ctx.reads_txn_snapshot = true;
        let tasks = convert_one(&join, TenantId::new(1), &txn_ctx).expect("converts");
        let QueryOp::HashJoin { right_input, .. } = unwrap_hash_join(&tasks[0].plan) else {
            unreachable!()
        };
        let embedded = unwrap_broadcast(right_input.as_deref().expect("embedded"));
        match embedded {
            PhysicalPlan::Document(DocumentOp::Scan {
                projection,
                computed_columns,
                ..
            }) => {
                assert!(projection.is_empty());
                assert!(computed_columns.is_empty());
            }
            other => panic!("expected whole-row DocumentOp::Scan, got {other:?}"),
        }
    }
}
