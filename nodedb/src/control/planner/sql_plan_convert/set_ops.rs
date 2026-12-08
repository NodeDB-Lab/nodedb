// SPDX-License-Identifier: BUSL-1.1

//! Set operations and miscellaneous plan conversions (UNION, INTERSECT, EXCEPT, CTE, etc.).

use nodedb_sql::types::{EngineType, Projection, SortKey, SqlPlan, SqlValue, WindowSpec};

use crate::bridge::envelope::PhysicalPlan;
use crate::types::TenantId;
use nodedb_physical::physical_plan::*;

use super::body::convert_body_to_single_plan;
use super::convert::{ConvertContext, convert_one};
use super::value::{sql_value_to_nodedb_value, sql_value_to_string};
use nodedb_physical::physical_task::{PhysicalTask, PostSetOp};
use nodedb_types::Value;

pub(super) fn convert_constant_result(
    columns: &[String],
    values: &[SqlValue],
    tenant_id: TenantId,
    ctx: &ConvertContext,
) -> crate::Result<Vec<PhysicalTask>> {
    // A constant row is one object, which cannot hold two cells under one
    // key. `SELECT nextval('s'), nextval('s')` legally repeats an output name;
    // keying both cells by the name will collapse them to the last value. Use
    // the same unique per-column keys every response encoder derives, so each
    // column keeps its own cell.
    let cell_keys = crate::control::server::response_shape::project::cell_keys(columns);
    let mut obj = std::collections::HashMap::with_capacity(columns.len());
    for ((_col, val), key) in columns.iter().zip(values.iter()).zip(cell_keys) {
        let cell = match val {
            // A Decimal keeps its type, so a constant branch of a set
            // operation or a joined constant compares by value; its cell text
            // is the same `to_string` form either way.
            SqlValue::Int(_)
            | SqlValue::Float(_)
            | SqlValue::Bool(_)
            | SqlValue::Null
            | SqlValue::String(_)
            | SqlValue::Decimal(_)
            | SqlValue::Uuid(_)
            | SqlValue::Geometry(_)
            | SqlValue::Duration(_) => sql_value_to_nodedb_value(val),
            // The shaper has no typed renderer that reproduces PostgreSQL's
            // text form for these — `\x..` for bytes, `{1,2}` for arrays, the
            // ISO string for timestamps — from a typed value, so they keep
            // that text form under a `Text` column instead.
            SqlValue::Bytes(_)
            | SqlValue::Array(_)
            | SqlValue::Object(_)
            | SqlValue::Timestamp(_)
            | SqlValue::Timestamptz(_) => Value::String(sql_value_to_string(val)),
        };
        obj.insert(key, cell);
    }
    // The row reaches the next operator as a native object, so each cell
    // keeps its type.
    let payload = crate::data::executor::response_codec::encode_native_rows(&[Value::Object(obj)])?;
    Ok(vec![PhysicalTask {
        tenant_id,
        vshard_id: nodedb_types::CollectionKey::from_bare(ctx.database_id, "").vshard(),
        database_id: ctx.database_id,
        plan: PhysicalPlan::Query(QueryOp::ProviderScan {
            provider: None,
            rows: payload,
            // Constant rows read no relation: the tenant-wide fallback applies.
            sources: Vec::new(),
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
            spill_path: None,
        }),
        post_set_op: PostSetOp::None,
        txn_id: None,
    }])
}

/// Lower `SqlPlan::Truncate` to the engine that stores the rows. The match
/// is exhaustive over `EngineType`: a document-family collection clears its
/// document store, a `crdt = true` one through the CRDT write path so its
/// Loro rows leave with it, a KV collection clears its hash index, a columnar or
/// spatial collection clears its mutation engine (spatial shares the
/// columnar DML ops, so it shares the truncate op too), and a timeseries
/// collection clears its memtable and partitions.
pub(super) fn convert_truncate(
    collection: &str,
    engine: EngineType,
    restart_identity: bool,
    tenant_id: TenantId,
    ctx: &ConvertContext,
) -> crate::Result<Vec<PhysicalTask>> {
    let collection_key = nodedb_types::CollectionKey::from_bare(ctx.database_id, collection);
    let coll_qualified = super::convert::db_qualified(ctx.database_id, collection);
    let qualified_collection = nodedb_types::QualifiedCollection::new(ctx.database_id, collection);
    let collection = coll_qualified.as_str();
    let vshard = collection_key.vshard();
    let plan = match engine {
        EngineType::DocumentSchemaless | EngineType::DocumentStrict
            if super::dml::document_collection_is_crdt(ctx, collection_key)? =>
        {
            PhysicalPlan::Crdt(CrdtOp::DocTruncate {
                collection: qualified_collection,
                restart_identity,
                declared_primary_key: super::dml::declared_primary_key_name(ctx, collection_key)?,
            })
        }
        EngineType::DocumentSchemaless | EngineType::DocumentStrict => {
            PhysicalPlan::Document(DocumentOp::Truncate {
                collection: qualified_collection,
                restart_identity,
                // Filled in by the materialized-sum resolution pass, which recon-
                // scans the rows this TRUNCATE will remove.
                resolved_sum_targets: Vec::new(),
                // Names the column each removed row's identity is read from.
                declared_primary_key: super::dml::declared_primary_key_name(ctx, collection_key)?,
            })
        }
        EngineType::KeyValue => PhysicalPlan::Kv(KvOp::Truncate {
            collection: qualified_collection,
            restart_identity,
        }),
        EngineType::Columnar | EngineType::Spatial => {
            PhysicalPlan::Columnar(ColumnarOp::Truncate {
                collection: qualified_collection,
                restart_identity,
                system_from: None,
                erase_history: false,
                provenance: None,
            })
        }
        EngineType::Timeseries => PhysicalPlan::Timeseries(TimeseriesOp::Truncate {
            collection: qualified_collection,
            restart_identity,
        }),
        // `ArrayRules::plan_truncate` refuses before a plan is built.
        EngineType::Array => {
            return Err(crate::Error::Internal {
                detail: format!(
                    "TRUNCATE reached plan conversion for array collection '{collection}'"
                ),
            });
        }
        // `ContinuousAggregateRules::plan_truncate` refuses before a plan is
        // built.
        EngineType::ContinuousAggregate => {
            return Err(crate::Error::Internal {
                detail: format!(
                    "TRUNCATE reached plan conversion for continuous aggregate '{collection}'"
                ),
            });
        }
    };
    Ok(vec![PhysicalTask {
        tenant_id,
        vshard_id: vshard,
        database_id: ctx.database_id,
        plan,
        post_set_op: PostSetOp::None,
        txn_id: None,
    }])
}

/// Lower a statement-level `UNION [ALL]`, `INTERSECT [ALL]` or
/// `EXCEPT [ALL]` to ONE coordinator-local `QueryOp::SetOp` task.
///
/// The set operation lowers exactly as a derived-table body does, so every
/// transport merges it in one place: the resolver materializes each branch
/// and merges the rows by each branch's column positions, which the
/// `SetOp` carries from the branches' SELECT lists.
fn convert_set_op_statement(
    body: &SqlPlan,
    tenant_id: TenantId,
    ctx: &ConvertContext,
) -> crate::Result<Vec<PhysicalTask>> {
    let plan = convert_body_to_single_plan(body, tenant_id, ctx)?;
    Ok(vec![PhysicalTask {
        tenant_id,
        // Coordinator-local: the resolver runs it where the statement runs.
        vshard_id: nodedb_types::CollectionKey::from_bare(ctx.database_id, "").vshard(),
        database_id: ctx.database_id,
        plan,
        post_set_op: PostSetOp::None,
        txn_id: None,
    }])
}

pub(super) fn convert_union(
    inputs: &[SqlPlan],
    distinct: bool,
    tenant_id: TenantId,
    ctx: &ConvertContext,
) -> crate::Result<Vec<PhysicalTask>> {
    let body = SqlPlan::Union {
        inputs: inputs.to_vec(),
        distinct,
    };
    convert_set_op_statement(&body, tenant_id, ctx)
}

pub(super) fn convert_intersect(
    left: &SqlPlan,
    right: &SqlPlan,
    all: bool,
    tenant_id: TenantId,
    ctx: &ConvertContext,
) -> crate::Result<Vec<PhysicalTask>> {
    let body = SqlPlan::Intersect {
        left: Box::new(left.clone()),
        right: Box::new(right.clone()),
        all,
    };
    convert_set_op_statement(&body, tenant_id, ctx)
}

pub(super) fn convert_except(
    left: &SqlPlan,
    right: &SqlPlan,
    all: bool,
    tenant_id: TenantId,
    ctx: &ConvertContext,
) -> crate::Result<Vec<PhysicalTask>> {
    let body = SqlPlan::Except {
        left: Box::new(left.clone()),
        right: Box::new(right.clone()),
        all,
    };
    convert_set_op_statement(&body, tenant_id, ctx)
}

pub(super) fn convert_cte(
    definitions: &[(String, SqlPlan)],
    outer: &SqlPlan,
    tenant_id: TenantId,
    ctx: &ConvertContext,
) -> crate::Result<Vec<PhysicalTask>> {
    // Inline CTE definitions: replace scans on CTE names with the
    // CTE's actual subquery plan. A definition can read the ones before it,
    // so the last one inlines first: each body brought in can still name an
    // earlier definition, and the passes that follow resolve that name.
    let mut resolved = outer.clone();
    for (name, cte_plan) in definitions.iter().rev() {
        resolved = nodedb_sql::planner::cte::inline_cte(&resolved, name, cte_plan);
    }
    convert_one(&resolved, tenant_id, ctx)
}

/// Lower `SqlPlan::Subquery` — relational post-processing over a subquery body
/// whose leaf cannot absorb the outer constraints — into a coordinator-
/// resolved `QueryOp::PostProcess`.
///
/// The body lowers to ONE physical relation through
/// `convert_body_to_single_plan`: a set-operation body becomes a
/// coordinator-resolved `SetOp`, and a sharded body is wrapped in
/// `Exchange{Gather}` so the sort/distinct/offset/limit tail runs exactly
/// once over the full union at resolve time.
pub(super) fn convert_subquery(
    args: nodedb_sql::SubqueryVisitArgs<'_>,
    tenant_id: TenantId,
    ctx: &ConvertContext,
) -> crate::Result<Vec<PhysicalTask>> {
    let nodedb_sql::SubqueryVisitArgs {
        input,
        filters,
        projection,
        window_functions,
        sort_keys,
        offset,
        distinct,
        limit,
    } = args;

    // The body is ONE relation, already gathered when sharded.
    let mut child = convert_body_to_single_plan(input, tenant_id, ctx)?;
    // A text body takes the LIMIT when the tail only cuts rows.
    super::scan::bound_text_body(
        &mut child,
        &super::scan::TextBodyTail {
            sort_keys,
            limit,
            offset,
            reads_past_cut: !filters.is_empty() || distinct || !window_functions.is_empty(),
        },
    );

    // A join / lateral body emits ONE merged document per output row whose
    // columns keep their table prefix (`a.attnum`), which is why the response
    // shaper looks those rows up by the qualified name. The tail's sort keys,
    // computed columns, and window specs must address the same shape — an
    // unqualified key resolves to NULL on every merged row, and a sort where
    // every key is NULL is a no-op that silently answers an ordered query in
    // the body's own order. The body can sit under the `Exchange{Gather}`
    // wrapper, so the detection looks through it.
    let merged_doc_body = is_merged_doc_body(&child);

    Ok(vec![PhysicalTask {
        tenant_id,
        // Coordinator-local: resolved to a `ProviderScan` over the gathered
        // rows (empty collection, like a constant result), dispatched once.
        vshard_id: nodedb_types::CollectionKey::from_bare(ctx.database_id, "").vshard(),
        database_id: ctx.database_id,
        plan: PhysicalPlan::Query(QueryOp::PostProcess {
            input: Box::new(child),
            // A filter over merged rows reads each field by its qualified key.
            filters: if merged_doc_body {
                super::filter::serialize_join_post_filters(filters)?
            } else {
                super::filter::serialize_filters(filters)?
            },
            projection: lower_subquery_projection(projection, window_functions, merged_doc_body)?,
            computed_columns: super::aggregate::extract_computed_columns(
                projection,
                window_functions,
                merged_doc_body,
            )?,
            window_functions: super::aggregate::serialize_window_functions(
                window_functions,
                merged_doc_body,
            )?,
            sort_keys: lower_subquery_sort_keys(sort_keys, merged_doc_body),
            limit,
            offset,
            distinct,
        }),
        post_set_op: PostSetOp::None,
        txn_id: None,
    }])
}

/// Whether a body plan is a join / lateral whose rows keep their table
/// prefix on every column, looking through the converter's
/// `Exchange{Gather}` wrapper.
fn is_merged_doc_body(plan: &PhysicalPlan) -> bool {
    match plan {
        PhysicalPlan::Query(QueryOp::Exchange(ExchangeOp { child, .. })) => {
            is_merged_doc_body(child)
        }
        PhysicalPlan::Query(
            QueryOp::HashJoin { .. }
            | QueryOp::NestedLoopJoin { .. }
            | QueryOp::SortMergeJoin { .. }
            | QueryOp::LateralTopK { .. }
            | QueryOp::LateralLoop { .. },
        ) => true,
        // A tail that keeps every field passes its input's row keys through.
        PhysicalPlan::Query(QueryOp::PostProcess {
            input, projection, ..
        }) => projection.is_empty() && is_merged_doc_body(input),
        PhysicalPlan::Query(
            QueryOp::ProviderScan { .. }
            | QueryOp::SetOp { .. }
            | QueryOp::Aggregate { .. }
            | QueryOp::PartialAggregate { .. }
            | QueryOp::PartialAggregateState { .. }
            | QueryOp::ShuffleJoinConsume { .. }
            | QueryOp::ShuffleAggregateConsume { .. }
            | QueryOp::FacetCounts { .. }
            | QueryOp::RecursiveScan { .. }
            | QueryOp::RecursiveValue { .. }
            | QueryOp::UnbudgetedScan(_),
        )
        | PhysicalPlan::Document(_)
        | PhysicalPlan::Vector(_)
        | PhysicalPlan::Graph(_)
        | PhysicalPlan::Text(_)
        | PhysicalPlan::Columnar(_)
        | PhysicalPlan::Timeseries(_)
        | PhysicalPlan::Spatial(_)
        | PhysicalPlan::Kv(_)
        | PhysicalPlan::Crdt(_)
        | PhysicalPlan::Meta(_)
        | PhysicalPlan::Array(_)
        | PhysicalPlan::ClusterArray(_)
        | PhysicalPlan::ClusterEvent(_) => false,
    }
}

/// Lower outer projection items to the row keys the relational tail matches.
///
/// A bare column keeps its unqualified name (the flattened row's column key); a
/// star selects every column, so no column pruning is applied (empty = all).
/// Over a join's merged rows (`merged_doc_body`) a qualified column keeps its
/// qualifier, so it names one relation's field and DISTINCT compares only it.
/// There a qualified star `q.*` keeps every field under the qualifier `q`.
///
/// A computed item is projected under its alias: the tail evaluates the
/// expression over the materialized rows and emits the value under that name,
/// which is the same key the response shaper reads it back by. Every window
/// alias is kept too, so a window output the SELECT list does not repeat as a
/// computed entry survives the column pruning.
///
/// A Control-Plane-computed item keeps the base columns its expression reads,
/// not its alias: the Control Plane evaluates it once the tail returns, then
/// drops those columns.
///
/// A `ProviderScan` runs the same tail over its materialized rows, so it
/// prunes its columns by this list too.
pub(super) fn lower_subquery_projection(
    projection: &[Projection],
    window_functions: &[WindowSpec],
    merged_doc_body: bool,
) -> crate::Result<Vec<String>> {
    let row_key = |name: &str| {
        if merged_doc_body {
            name.to_string()
        } else {
            name.rsplit('.').next().unwrap_or(name).to_string()
        }
    };
    let mut names = Vec::with_capacity(projection.len() + window_functions.len());
    for p in projection {
        match p {
            Projection::Column(qname) => names.push(row_key(qname)),
            Projection::QualifiedStar(qualifier) if merged_doc_body => {
                names.push(format!("{qualifier}.*"));
            }
            Projection::Star | Projection::QualifiedStar(_) => return Ok(Vec::new()),
            Projection::Computed {
                expr: nodedb_sql::types::SqlExpr::Column { table, name },
                ..
            } => {
                let key = match table {
                    Some(t) if merged_doc_body => format!("{t}.{name}"),
                    _ => row_key(name),
                };
                if !names.contains(&key) {
                    names.push(key);
                }
            }
            Projection::Computed { alias, .. } => names.push(alias.clone()),
            Projection::CpComputed { expr, .. } => {
                for column in nodedb_sql::types::plan::referenced_columns(expr) {
                    let key = row_key(&column);
                    if !names.contains(&key) {
                        names.push(key);
                    }
                }
            }
        }
    }
    for spec in window_functions {
        if !names.contains(&spec.alias) {
            names.push(spec.alias.clone());
        }
    }
    Ok(names)
}

/// Lower outer ORDER BY keys for the row-post-processing tail.
///
/// The tail evaluates each key against the gathered rows, so a computed key
/// (`ORDER BY 100 / weight`) sorts by its value rather than having to be
/// projected in the subquery first.
///
/// `merged_doc_body` selects the column-naming convention of the rows the tail
/// will see: a join / lateral body prefixes every column with its table alias,
/// so its keys must be qualified to resolve. Column references that carry no
/// table qualifier lower identically either way.
fn lower_subquery_sort_keys(keys: &[SortKey], merged_doc_body: bool) -> Vec<SortKeySpec> {
    if merged_doc_body {
        return keys
            .iter()
            .map(|k| SortKeySpec {
                expr: super::expr::sql_expr_to_bridge_expr_qualified(&k.expr),
                ascending: k.ascending,
                nulls_first: k.nulls_first,
            })
            .collect();
    }
    super::expr::convert_sort_keys(keys)
}

#[cfg(test)]
mod tests {
    use super::*;
    use nodedb_sql::types::SqlExpr;

    fn bare_ctx() -> ConvertContext {
        ConvertContext {
            purpose: crate::control::planner::sql_plan_convert::PlanningPurpose::Execute,
            retention_registry: None,
            array_catalog: None,
            credentials: None,
            surrogate_assigner:
                crate::control::planner::sql_plan_convert::test_support::test_assigner(),
            bitemporal_retention_registry: None,
            max_vector_dim: 0,
            force_shuffle_join: false,
            shuffle_num_parts: 0,
            force_shuffle_agg: false,
            shuffle_agg_num_parts: 0,
            broadcast_threshold_bytes: 8 * 1024 * 1024,
            shuffle_agg_threshold: 10_000,
            prefetched: Default::default(),
            reads_txn_snapshot: false,
            database_id: crate::types::DatabaseId::DEFAULT,
            tenant_id: crate::types::TenantId::new(0),
        }
    }

    #[test]
    fn convert_truncate_routes_kv_to_kv_op_with_restart_flag() {
        let tasks = convert_truncate(
            "kvc",
            EngineType::KeyValue,
            true,
            TenantId::new(1),
            &bare_ctx(),
        )
        .expect("kv truncate converts");
        assert_eq!(tasks.len(), 1);
        match &tasks[0].plan {
            PhysicalPlan::Kv(KvOp::Truncate {
                collection,
                restart_identity,
            }) => {
                assert_eq!(collection.as_str(), "kvc");
                assert!(*restart_identity);
            }
            other => panic!("expected KvOp::Truncate, got {other:?}"),
        }
    }

    #[test]
    fn convert_truncate_routes_document_engines_to_document_op() {
        for engine in [EngineType::DocumentSchemaless, EngineType::DocumentStrict] {
            let tasks = convert_truncate("docs", engine, false, TenantId::new(1), &bare_ctx())
                .expect("document truncate converts");
            assert!(
                matches!(
                    &tasks[0].plan,
                    PhysicalPlan::Document(DocumentOp::Truncate { .. })
                ),
                "{engine:?} must lower to DocumentOp::Truncate, got {:?}",
                tasks[0].plan
            );
        }
    }

    /// A `crdt = true` document collection truncates through the CRDT write
    /// path, so its Loro rows leave with the projection.
    #[test]
    fn convert_truncate_routes_a_crdt_collection_to_the_crdt_op() {
        let dir = tempfile::tempdir().expect("tempdir");
        let store = crate::control::security::credential::CredentialStore::open(
            &dir.path().join("system.redb"),
        )
        .expect("open credential store");
        let mut stored =
            crate::control::security::catalog::StoredCollection::stamped_for_test(0, "notes", "o");
        stored.crdt = true;
        store
            .catalog()
            .put_collection(crate::types::DatabaseId::DEFAULT, &stored)
            .expect("put crdt collection");
        let ctx = ConvertContext {
            credentials: Some(std::sync::Arc::new(store)),
            ..bare_ctx()
        };
        for engine in [EngineType::DocumentSchemaless, EngineType::DocumentStrict] {
            let tasks = convert_truncate("notes", engine, true, TenantId::new(0), &ctx)
                .expect("crdt truncate converts");
            match &tasks[0].plan {
                PhysicalPlan::Crdt(CrdtOp::DocTruncate {
                    collection,
                    restart_identity,
                    ..
                }) => {
                    assert_eq!(collection.as_str(), "notes");
                    assert!(*restart_identity);
                }
                other => panic!("{engine:?} must lower to CrdtOp::DocTruncate, got {other:?}"),
            }
        }
    }

    #[test]
    fn convert_truncate_routes_columnar_and_spatial_to_columnar_op() {
        for engine in [EngineType::Columnar, EngineType::Spatial] {
            let tasks = convert_truncate("c", engine, true, TenantId::new(1), &bare_ctx())
                .expect("columnar-family truncate converts");
            assert_eq!(tasks.len(), 1);
            match &tasks[0].plan {
                PhysicalPlan::Columnar(ColumnarOp::Truncate {
                    collection,
                    restart_identity,
                    ..
                }) => {
                    assert_eq!(collection.as_str(), "c");
                    assert!(*restart_identity, "{engine:?} must carry restart_identity");
                }
                other => panic!("{engine:?} must lower to ColumnarOp::Truncate, got {other:?}"),
            }
        }
    }

    #[test]
    fn convert_truncate_routes_timeseries_to_timeseries_op() {
        let tasks = convert_truncate(
            "ts",
            EngineType::Timeseries,
            false,
            TenantId::new(1),
            &bare_ctx(),
        )
        .expect("timeseries truncate converts");
        assert_eq!(tasks.len(), 1);
        match &tasks[0].plan {
            PhysicalPlan::Timeseries(TimeseriesOp::Truncate {
                collection,
                restart_identity,
            }) => {
                assert_eq!(collection.as_str(), "ts");
                assert!(!*restart_identity);
            }
            other => panic!("expected TimeseriesOp::Truncate, got {other:?}"),
        }
    }

    #[test]
    fn convert_truncate_on_array_is_an_internal_error() {
        let err = convert_truncate(
            "arr",
            EngineType::Array,
            false,
            TenantId::new(1),
            &bare_ctx(),
        )
        .expect_err("array never reaches conversion");
        assert!(matches!(err, crate::Error::Internal { .. }), "got {err:?}");
    }

    /// The text search under the tail, looked up through a gather.
    fn search_top_k(plan: &PhysicalPlan) -> usize {
        match plan {
            PhysicalPlan::Query(QueryOp::Exchange(exchange)) => search_top_k(&exchange.child),
            PhysicalPlan::Text(TextOp::Search { top_k, .. }) => *top_k,
            other => panic!("expected a text search body, got {other:?}"),
        }
    }

    /// `WHERE text_match(body, q) ORDER BY bm25_score(body, q) DESC LIMIT 3
    /// OFFSET 2`: the search under the tail ranks only the 5 rows the tail
    /// can return.
    #[test]
    fn a_text_match_sorted_by_its_own_score_takes_the_tail_limit() {
        use nodedb_sql::fts_types::FtsQuery;
        use nodedb_sql::types::{TextScoreColumn, TextSearchPlan, TextSearchShape};
        use nodedb_types::text_search::QueryMode;

        let score = |query: &str| TextScoreColumn {
            field: Some("body".into()),
            query: query.into(),
            mode: QueryMode::And,
            fuzzy: false,
            alias: "score".into(),
        };
        let wrapped = |score_query: &str, ascending: bool| SqlPlan::Subquery {
            input: Box::new(SqlPlan::TextSearch(TextSearchPlan {
                collection: "docs".into(),
                shape: TextSearchShape::Match {
                    field: Some("body".into()),
                    query: FtsQuery::Plain {
                        text: "rust db".into(),
                        fuzzy: false,
                    },
                    mode: QueryMode::And,
                    top_k: None,
                },
                filters: Vec::new(),
                scores: vec![score(score_query)],
                projection: Vec::new(),
                temporal: nodedb_sql::TemporalScope::default(),
            })),
            filters: Vec::new(),
            projection: Vec::new(),
            window_functions: Vec::new(),
            sort_keys: vec![SortKey {
                expr: SqlExpr::Column {
                    table: None,
                    name: "score".into(),
                },
                ascending,
                nulls_first: ascending,
            }],
            offset: 2,
            distinct: false,
            limit: Some(3),
        };
        let body_top_k = |plan: &SqlPlan| {
            let tasks = convert_one(plan, TenantId::new(1), &bare_ctx()).expect("converts");
            match &tasks[0].plan {
                PhysicalPlan::Query(QueryOp::PostProcess { input, .. }) => search_top_k(input),
                other => panic!("expected a post-processing tail, got {other:?}"),
            }
        };

        assert_eq!(body_top_k(&wrapped("rust db", false)), 5);
        // An ascending sort, or a score of another query, keeps every match.
        assert_eq!(body_top_k(&wrapped("rust db", true)), usize::MAX);
        assert_eq!(body_top_k(&wrapped("rust", false)), usize::MAX);
    }

    #[test]
    fn lower_subquery_projection_keeps_source_key_for_aliased_column() {
        let proj = vec![
            Projection::Computed {
                expr: SqlExpr::Column {
                    table: Some("t".into()),
                    name: "a".into(),
                },
                alias: "x".into(),
            },
            Projection::Computed {
                expr: SqlExpr::Column {
                    table: None,
                    name: "b".into(),
                },
                alias: "y".into(),
            },
        ];
        assert_eq!(
            lower_subquery_projection(&proj, &[], false).expect("single"),
            vec!["a".to_string(), "b".to_string()]
        );
        assert_eq!(
            lower_subquery_projection(&proj, &[], true).expect("merged"),
            vec!["t.a".to_string(), "b".to_string()]
        );
    }
}
