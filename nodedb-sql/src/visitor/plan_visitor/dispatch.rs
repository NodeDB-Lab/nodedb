// SPDX-License-Identifier: Apache-2.0
//! Exhaustive [`SqlPlan`] → [`PlanVisitor`] dispatcher; missing arms fail to compile.
//!
//! Split across two files to stay under the file-size limit: this file
//! handles the read/DML/search variant family and forwards everything else
//! to [`super::dispatch_rest::dispatch_rest`], which exhaustively matches
//! the remaining variants (set-ops, array, merge, lateral, index DDL).
use super::args::{
    AggregateVisitArgs, DocumentIndexLookupVisitArgs, InsertVisitArgs, JoinVisitArgs,
    ScanVisitArgs, TextSearchVisitArgs, TimeseriesScanVisitArgs, UpdateFromVisitArgs,
    UpdateVisitArgs, UpsertVisitArgs, VectorSearchVisitArgs,
};
use super::dispatch_rest::dispatch_rest;
use super::trait_def::PlanVisitor;
use crate::types::SqlPlan;
use crate::types::{
    DocumentIndexLookupPlan, InsertPlan, KvInsertPlan, RangeScanPlan, TextSearchPlan,
    TimeseriesIngestPlan, TimeseriesScanPlan, UpsertPlan,
};

pub fn dispatch<V: PlanVisitor>(visitor: &mut V, plan: &SqlPlan) -> Result<V::Output, V::Error> {
    match plan {
        SqlPlan::ConstantResult {
            columns, values, ..
        } => visitor.constant_result(columns, values),
        SqlPlan::Scan {
            collection,
            alias,
            engine,
            filters,
            projection,
            sort_keys,
            limit,
            offset,
            distinct,
            window_functions,
            temporal,
        } => visitor.scan(ScanVisitArgs {
            collection,
            alias: alias.as_deref(),
            engine: *engine,
            filters,
            projection,
            sort_keys,
            limit: *limit,
            offset: *offset,
            distinct: *distinct,
            window_functions,
            temporal,
        }),
        SqlPlan::PointGet {
            collection,
            alias,
            engine,
            key_column,
            key_value,
            projection: _,
        } => visitor.point_get(collection, alias.as_deref(), *engine, key_column, key_value),
        SqlPlan::DocumentIndexLookup(DocumentIndexLookupPlan {
            collection,
            alias,
            engine,
            field,
            value,
            also,
            filters,
            projection,
            sort_keys,
            limit,
            offset,
            distinct,
            window_functions,
            case_insensitive,
            temporal,
        }) => visitor.document_index_lookup(DocumentIndexLookupVisitArgs {
            collection,
            alias: alias.as_deref(),
            engine: *engine,
            field,
            value,
            also,
            filters,
            projection,
            sort_keys,
            limit: *limit,
            offset: *offset,
            distinct: *distinct,
            window_functions,
            case_insensitive: *case_insensitive,
            temporal,
        }),
        SqlPlan::RangeScan(RangeScanPlan {
            collection,
            field,
            lower,
            upper,
            limit,
            projection: _,
        }) => visitor.range_scan(collection, field, lower.as_ref(), upper.as_ref(), *limit),
        SqlPlan::Insert(InsertPlan {
            returning,
            collection,
            engine,
            route,
            rows,
            valid_time,
            volatile_defaults: _,
            if_absent,
            column_schema,
            primary_key,
        }) => visitor.insert(InsertVisitArgs {
            returning: returning.as_ref(),
            collection,
            engine: *engine,
            route: *route,
            rows,
            valid_time,
            if_absent: *if_absent,
            column_schema,
            primary_key: primary_key.as_deref(),
        }),
        SqlPlan::KvInsert(KvInsertPlan {
            returning,
            collection,
            entries,
            ttl_secs,
            intent,
            on_conflict_updates,
            ..
        }) => visitor.kv_insert(
            collection,
            entries,
            ttl_secs,
            *intent,
            on_conflict_updates,
            returning.as_ref(),
        ),
        SqlPlan::Upsert(UpsertPlan {
            returning,
            collection,
            engine,
            route,
            rows,
            valid_time,
            volatile_defaults: _,
            on_conflict_updates,
            on_conflict_valid_time,
            column_schema,
            primary_key,
        }) => visitor.upsert(UpsertVisitArgs {
            returning: returning.as_ref(),
            collection,
            engine: *engine,
            route: *route,
            rows,
            valid_time,
            on_conflict_updates,
            on_conflict_valid_time: *on_conflict_valid_time,
            column_schema,
            primary_key: primary_key.as_deref(),
        }),
        SqlPlan::InsertSelect {
            returning,
            target,
            source,
            column_map,
            source_columns,
        } => visitor.insert_select(
            target,
            source,
            column_map,
            source_columns,
            returning.as_ref(),
        ),
        SqlPlan::Update {
            collection,
            engine,
            assignments,
            valid_time,
            filters,
            target_keys,
            returning,
            volatile_defaults: _,
            selection_query: _,
        } => visitor.update(UpdateVisitArgs {
            collection,
            engine: *engine,
            assignments,
            valid_time: *valid_time,
            filters,
            target_keys,
            returning: returning.as_ref(),
        }),
        SqlPlan::UpdateFrom {
            collection,
            engine,
            source,
            source_alias,
            target_join_col,
            source_join_col,
            assignments,
            target_filters,
            returning,
            volatile_defaults: _,
        } => visitor.update_from(UpdateFromVisitArgs {
            collection,
            engine: *engine,
            source,
            source_alias,
            target_join_col,
            source_join_col,
            assignments,
            target_filters,
            returning: returning.as_ref(),
        }),
        SqlPlan::Delete {
            returning,
            collection,
            engine,
            filters,
            target_keys,
            selection_query: _,
            limit,
        } => visitor.delete(
            collection,
            *engine,
            filters,
            target_keys,
            returning.as_ref(),
            *limit,
        ),
        SqlPlan::Truncate {
            collection,
            engine,
            restart_identity,
        } => visitor.truncate(collection, *engine, *restart_identity),
        SqlPlan::Join {
            left,
            right,
            on,
            join_type,
            condition,
            limit,
            projection,
            filters,
        } => visitor.join(JoinVisitArgs {
            left,
            right,
            on,
            join_type: *join_type,
            condition: condition.as_ref(),
            limit: *limit,
            projection,
            filters,
        }),
        SqlPlan::Aggregate {
            input,
            group_by,
            group_by_aliases,
            output_order: _,
            aggregates,
            having,
            limit,
            grouping_sets,
            sort_keys,
        } => visitor.aggregate(AggregateVisitArgs {
            input,
            group_by,
            aggregates,
            having,
            limit: *limit,
            grouping_sets: grouping_sets.as_deref(),
            sort_keys,
            group_by_aliases,
        }),
        SqlPlan::TimeseriesScan(TimeseriesScanPlan {
            collection,
            // Read by a join over this scan, which qualifies its columns.
            alias: _,
            time_range,
            bucket_interval_ms,
            group_by,
            aggregates,
            filters,
            having,
            projection,
            gap_fill,
            limit,
            sort_keys,
            tiered,
            temporal,
            output,
            // Read by the planner's group-row tail, not by execution.
            group_keys: _,
        }) => visitor.timeseries_scan(TimeseriesScanVisitArgs {
            collection,
            time_range: *time_range,
            bucket_interval_ms: *bucket_interval_ms,
            group_by,
            aggregates,
            filters,
            having,
            projection,
            gap_fill,
            limit: *limit,
            sort_keys,
            tiered: *tiered,
            temporal,
            output,
        }),
        SqlPlan::TimeseriesIngest(TimeseriesIngestPlan {
            returning,
            collection,
            rows,
            valid_time,
            volatile_defaults: _,
        }) => visitor.timeseries_ingest(collection, rows, valid_time, returning.as_ref()),
        SqlPlan::VectorSearch {
            collection,
            field,
            query_vector,
            top_k,
            ef_search,
            metric,
            filters,
            array_prefilter,
            index_prefilter,
            ann_options,
            skip_payload_fetch,
            payload_filters,
            pk_prefilter,
            projection: _,
            temporal,
        } => visitor.vector_search(VectorSearchVisitArgs {
            collection,
            field,
            query_vector,
            top_k: *top_k,
            ef_search: *ef_search,
            metric: *metric,
            filters,
            array_prefilter: array_prefilter.as_ref(),
            index_prefilter: index_prefilter.as_ref(),
            ann_options,
            skip_payload_fetch: *skip_payload_fetch,
            payload_filters,
            pk_prefilter: pk_prefilter.as_deref(),
            temporal,
        }),
        SqlPlan::MultiVectorSearch {
            collection,
            query_vector,
            top_k,
            ef_search,
            projection: _,
            temporal,
        } => visitor.multi_vector_search(collection, query_vector, *top_k, *ef_search, temporal),
        SqlPlan::SparseSearch {
            collection,
            field,
            query_entries,
            top_k,
            filters,
            projection: _,
            temporal,
        } => visitor.sparse_search(collection, field, query_entries, *top_k, filters, temporal),
        SqlPlan::TextSearch(TextSearchPlan {
            collection,
            shape,
            filters,
            scores,
            projection: _,
            temporal,
        }) => visitor.text_search(TextSearchVisitArgs {
            collection,
            shape,
            filters,
            scores,
            temporal,
        }),
        SqlPlan::HybridSearch(_)
        | SqlPlan::HybridSearchTriple(_)
        | SqlPlan::SpatialScan { .. }
        | SqlPlan::RecursiveScan(_)
        | SqlPlan::RecursiveValue(_)
        | SqlPlan::Union { .. }
        | SqlPlan::Intersect { .. }
        | SqlPlan::Except { .. }
        | SqlPlan::Cte(_)
        | SqlPlan::Subquery { .. }
        | SqlPlan::CreateArray(_)
        | SqlPlan::DropArray { .. }
        | SqlPlan::AlterArray(_)
        | SqlPlan::InsertArray(_)
        | SqlPlan::DeleteArray(_)
        | SqlPlan::ArraySlice(_)
        | SqlPlan::ArrayAgg(_)
        | SqlPlan::ArrayElementwise(_)
        | SqlPlan::ArrayFlush { .. }
        | SqlPlan::ArrayCompact { .. }
        | SqlPlan::Merge(_)
        | SqlPlan::LateralTopK(_)
        | SqlPlan::LateralLoop(_)
        | SqlPlan::VectorPrimaryInsert(_)
        | SqlPlan::VectorPrimaryDelete(_)
        | SqlPlan::VectorPrimaryTruncate(_)
        | SqlPlan::VectorPrimaryUpdate(_)
        | SqlPlan::CreateIndex(_)
        | SqlPlan::DropIndex(_) => dispatch_rest(visitor, plan),
    }
}
