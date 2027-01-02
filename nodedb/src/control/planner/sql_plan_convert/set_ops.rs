// SPDX-License-Identifier: BUSL-1.1

//! Set operations and miscellaneous plan conversions (UNION, INTERSECT, EXCEPT, CTE, etc.).

use std::borrow::Cow;

use nodedb_sql::types::{EngineType, SortKey, SqlPlan, SqlValue};

use crate::bridge::envelope::PhysicalPlan;
use crate::types::TenantId;
use nodedb_physical::physical_plan::*;

use super::body::{SetOpReader, convert_body, convert_body_to_single_plan};
use super::convert::{ConvertContext, convert_one};
pub(super) use super::set_ops_projection::lower_subquery_projection;
use super::set_ops_projection::lower_subquery_sort_keys;
use super::value::{sql_value_to_nodedb_value, sql_value_to_string};
use crate::control::planner::row_keys::merged_join_sides;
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
        // `ContinuousAggregateRules::plan_truncate` / `StreamingMvRules::plan_truncate`
        // refuses before a plan is built.
        EngineType::ContinuousAggregate | EngineType::StreamingMaterializedView => {
            return Err(crate::Error::Internal {
                detail: format!(
                    "TRUNCATE reached plan conversion for read-only relation '{collection}'"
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
    let plan = convert_body(body, SetOpReader::Client, tenant_id, ctx)?;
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
    let runnable = definitions_by_output_name(definitions, tenant_id, ctx)?;
    let definitions = runnable.as_deref().unwrap_or(definitions);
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

/// `definitions` with each star of one join side emitted under bare column
/// names. `None` when no definition selects such a star.
fn definitions_by_output_name(
    definitions: &[(String, SqlPlan)],
    tenant_id: TenantId,
    ctx: &ConvertContext,
) -> crate::Result<Option<Vec<(String, SqlPlan)>>> {
    if !definitions
        .iter()
        .any(|(_, body)| nodedb_sql::planner::select::side_star_body(body).is_some())
    {
        return Ok(None);
    }
    let stored = super::body::stored_catalog(ctx);
    let catalog: &dyn nodedb_sql::catalog::SqlCatalog = match &stored {
        Some(catalog) => catalog,
        None => &super::output_schema::NoCollectionCatalog,
    };
    super::output_schema::cte_types::runnable_definitions(catalog, definitions, ctx.database_id)
        .map(Some)
        .map_err(|error| crate::control::planner::plan_error_map::map_plan_error(error, tenant_id))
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

    let named = nodedb_sql::planner::select::named_rows_body(input);
    // The body is ONE relation, already gathered when sharded.
    let mut child = match named {
        Some(body) => convert_body_to_single_plan(body, tenant_id, ctx)?,
        None => convert_body(input, SetOpReader::Operation, tenant_id, ctx)?,
    };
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
    //
    // The body of a named relation ends those prefixes. Its rows take their
    // bare names first, and the tail reads the bare names.
    let input_rows = if named.is_some() && merged_join_sides(&child).is_some() {
        SideRows::Derived
    } else {
        SideRows::Plain
    };
    let merged_doc_body = input_rows == SideRows::Plain && is_merged_doc_body(&child);
    let sort_keys = set_tail_sort_keys(&child, sort_keys);

    Ok(vec![PhysicalTask {
        tenant_id,
        // Coordinator-local: resolved to a `ProviderScan` over the gathered
        // rows (empty collection, like a constant result), dispatched once.
        vshard_id: nodedb_types::CollectionKey::from_bare(ctx.database_id, "").vshard(),
        database_id: ctx.database_id,
        plan: PhysicalPlan::Query(QueryOp::PostProcess {
            input: Box::new(child),
            input_rows,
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
            sort_keys: lower_subquery_sort_keys(&sort_keys, merged_doc_body),
            limit,
            offset,
            distinct,
        }),
        post_set_op: PostSetOp::None,
        txn_id: None,
    }])
}

/// `keys` as the rows of `body` name their columns.
///
/// A set operation's rows hold each column under the first branch's row key,
/// so a key that names an output column by position reads that key. Every
/// other body keeps its keys.
fn set_tail_sort_keys<'k>(body: &PhysicalPlan, keys: &'k [SortKey]) -> Cow<'k, [SortKey]> {
    match body {
        PhysicalPlan::Query(QueryOp::SetOp { columns, .. }) => {
            let row_keys = columns.first().map_or(&[][..], Vec::as_slice);
            Cow::Owned(nodedb_sql::planner::select::bind_set_tail_keys(
                keys, row_keys,
            ))
        }
        _ => Cow::Borrowed(keys),
    }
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
        // A tail that keeps every field, or every field of a side (`t.*`),
        // passes its input's row keys through.
        PhysicalPlan::Query(QueryOp::PostProcess {
            input_rows: SideRows::Derived,
            ..
        }) => false,
        PhysicalPlan::Query(QueryOp::PostProcess {
            input, projection, ..
        }) => {
            (projection.is_empty() || projection.iter().any(|name| name.ends_with(".*")))
                && is_merged_doc_body(input)
        }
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
/// computed entry survives the column pruning. The working key of a window
/// call inside an expression is dropped: its entry reads the value before the
/// pruning runs.
///
#[cfg(test)]
#[path = "set_ops_tests.rs"]
mod tests;
