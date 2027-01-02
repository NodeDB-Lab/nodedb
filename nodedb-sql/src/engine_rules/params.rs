// SPDX-License-Identifier: Apache-2.0

//! Parameter structs passed into `EngineRules` methods.

use crate::types::*;

/// Parameters for planning an INSERT operation.
pub struct InsertParams {
    pub collection: String,
    pub columns: Vec<String>,
    /// Every declared DEFAULT already materialized and every literal already
    /// coerced to its declared column type. An engine stores these as they
    /// are; none re-reads the catalog's DEFAULT text.
    pub rows: Vec<Vec<(String, SqlValue)>>,
    /// The valid-time interval of each row, one entry per row in row order.
    /// The rows no longer hold `_ts_valid_from` / `_ts_valid_until`.
    pub valid_time: Vec<Option<ValidInterval>>,
    /// Whether a DEFAULT materialized into `rows` was volatile. A plan that
    /// carries one is never admitted to the plan cache.
    pub volatile_defaults: bool,
    /// `ON CONFLICT DO NOTHING` semantics: duplicate-PK rows are skipped
    /// silently. `false` for plain `INSERT` (raises `unique_violation`).
    pub if_absent: bool,
    /// Raw column type strings from the catalog: `(column_name, type_str)`.
    /// Used by columnar converters to reconstruct the exact `ColumnType` for
    /// columns whose `SqlDataType` is ambiguous (e.g. both JSON and Bytes map
    /// to `SqlDataType::Bytes`). Empty for engines that don't need it.
    pub column_schema: Vec<(String, String)>,
    /// Declared `PRIMARY KEY` column name (if any), from `CollectionInfo::primary_key`.
    /// Used by the conversion layer to extract the document id from the
    /// correct column instead of guessing at `id`/`document_id`/`key`.
    pub primary_key: Option<String>,
}

/// Parameters for planning a SCAN operation.
pub struct ScanParams {
    pub collection: String,
    pub alias: Option<String>,
    pub filters: Vec<Filter>,
    pub projection: Vec<Projection>,
    pub sort_keys: Vec<SortKey>,
    pub limit: Option<usize>,
    pub offset: usize,
    pub distinct: bool,
    pub window_functions: Vec<WindowSpec>,
    /// Secondary indexes available on the scan's collection. Document
    /// engines consult this to rewrite equality-on-indexed-field into
    /// [`SqlPlan::DocumentIndexLookup`]. Other engines ignore it today.
    pub indexes: Vec<IndexSpec>,
    /// Bitemporal qualifier propagated from `plan_sql`. Engines without
    /// bitemporal storage support reject a non-default scope via
    /// `SqlError::Unsupported` — silently ignoring it would return
    /// current-state data when the user asked for history.
    pub temporal: crate::temporal::TemporalScope,
    /// Whether this collection was created with bitemporal storage. When
    /// `true`, engines that support bitemporal reads route the scan
    /// through versioned storage; when `false`, a non-default
    /// [`Self::temporal`] is rejected.
    pub bitemporal: bool,
    /// Whether the collection has a retention policy with AUTO_TIER on. A
    /// timeseries scan then carries the policy's tiers, so a raw read of a
    /// range only the tiers hold is refused.
    pub has_auto_tier: bool,
}

/// Parameters for planning a POINT GET operation.
pub struct PointGetParams {
    pub collection: String,
    pub alias: Option<String>,
    pub key_column: String,
    pub key_value: SqlValue,
    /// Resolved SELECT target list, propagated onto [`SqlPlan::PointGet`] so the
    /// physical plan self-describes its output columns.
    pub projection: Vec<Projection>,
}

/// Parameters for planning an UPDATE operation.
pub struct UpdateParams {
    pub collection: String,
    pub assignments: Vec<(String, SqlExpr)>,
    /// The valid-time change of the SET clause, apart from `assignments`.
    pub valid_time: ValidIntervalAssign,
    pub filters: Vec<Filter>,
    pub target_keys: Vec<SqlValue>,
    pub returning: Option<crate::types::ResolvedReturning>,
    pub volatile_defaults: bool,
    pub selection_query: Option<crate::types::DmlSelectionQuery>,
}

/// Parameters for planning an `UPDATE target SET ... FROM src WHERE ...` operation.
pub struct UpdateFromParams {
    pub collection: String,
    /// The FROM source plan (Scan, Join, …).
    pub source: Box<SqlPlan>,
    /// The name the statement gives the source. See
    /// `SqlPlan::UpdateFrom::source_alias`.
    pub source_alias: String,
    /// Column in target used as the equi-join key.
    pub target_join_col: String,
    /// Column in source used as the equi-join key.
    pub source_join_col: String,
    /// SET assignments — RHS may reference source columns.
    pub assignments: Vec<(String, SqlExpr)>,
    /// Filters that apply only to the target.
    pub target_filters: Vec<Filter>,
    pub returning: Option<crate::types::ResolvedReturning>,
    pub volatile_defaults: bool,
}

/// Parameters for planning a DELETE operation.
pub struct DeleteParams {
    pub collection: String,
    pub filters: Vec<Filter>,
    pub target_keys: Vec<SqlValue>,
    pub selection_query: Option<crate::types::DmlSelectionQuery>,
    pub limit: Option<usize>,
}

/// Parameters for planning a TRUNCATE operation.
pub struct TruncateParams {
    pub collection: String,
    pub restart_identity: bool,
}

/// Parameters for planning an INSERT ... SELECT.
pub struct InsertSelectParams {
    /// The target collection.
    pub collection: String,
    /// The planned source SELECT.
    pub source: Box<SqlPlan>,
    /// `(target_column, source_row_expression)` in target-column order. See
    /// `SqlPlan::InsertSelect::column_map`.
    pub column_map: Vec<(String, SqlExpr)>,
    /// `(target_column, source_output_column)` pairs. See
    /// `SqlPlan::InsertSelect::source_columns`.
    pub source_columns: Vec<(String, String)>,
}

/// Parameters for planning a MERGE operation.
pub struct MergeParams {
    pub collection: String,
    pub source: Box<SqlPlan>,
    pub target_join_col: String,
    pub source_join_col: String,
    pub source_alias: String,
    pub clauses: Vec<crate::types::MergePlanClause>,
    pub returning: Option<crate::types::ResolvedReturning>,
}

/// Parameters for planning an UPSERT operation.
pub struct UpsertParams {
    pub collection: String,
    pub columns: Vec<String>,
    /// Defaults materialized and literals coerced, as in
    /// `InsertParams::rows`.
    pub rows: Vec<Vec<(String, SqlValue)>>,
    /// Mirrors `InsertParams::valid_time`.
    pub valid_time: Vec<Option<ValidInterval>>,
    /// Mirrors `InsertParams::volatile_defaults`.
    pub volatile_defaults: bool,
    /// `ON CONFLICT (...) DO UPDATE SET` assignments. Empty for plain
    /// `UPSERT INTO ...`; populated when the caller is
    /// `INSERT ... ON CONFLICT ... DO UPDATE SET`.
    pub on_conflict_updates: Vec<(String, SqlExpr)>,
    /// The valid-time change of the `DO UPDATE SET` clause, apart from
    /// `on_conflict_updates`.
    pub on_conflict_valid_time: ValidIntervalAssign,
    /// Raw column type strings from the catalog: `(column_name, type_str)`.
    /// Mirrors `InsertParams::column_schema` — see that field for rationale.
    pub column_schema: Vec<(String, String)>,
    /// Declared `PRIMARY KEY` column name (if any). See `InsertParams::primary_key`.
    pub primary_key: Option<String>,
}

/// Parameters for planning an AGGREGATE operation.
pub struct AggregateParams {
    pub collection: String,
    pub alias: Option<String>,
    pub filters: Vec<Filter>,
    pub group_by: Vec<SqlExpr>,
    pub aggregates: Vec<AggregateExpr>,
    pub having: Vec<Filter>,
    pub limit: usize,
    /// The `time_bucket(...)` GROUP BY key, when `group_by` holds one.
    pub time_bucket: Option<TimeBucketKey>,
    /// ROLLUP / CUBE / GROUPING SETS expansion: each set holds the indices
    /// into `group_by` present in that set. `None` for a plain GROUP BY.
    pub grouping_sets: Option<Vec<Vec<usize>>>,
    /// The collection's declared columns, for engines whose native
    /// aggregation depends on column types.
    pub columns: Vec<ColumnInfo>,
    /// Whether HAVING computes an aggregate the SELECT list does not show.
    pub hidden_aggregates: bool,
    /// Whether the caller wraps the input rows in semi or anti joins below
    /// the aggregate. The plan must then be an aggregate over an input plan.
    pub input_joins: bool,
    /// Whether the collection has auto-tiering enabled.
    pub has_auto_tier: bool,
    /// Whether this collection was created with bitemporal storage.
    /// When `true`, the base scan inside the aggregate is allowed to
    /// carry a non-default temporal scope.
    pub bitemporal: bool,
    /// System-time / valid-time scope to propagate into the underlying
    /// scan so bitemporal aggregate queries project an as-of snapshot
    /// before grouping.
    pub temporal: crate::temporal::TemporalScope,
    /// The designated time-key column of a timeseries collection. The native
    /// grouped timeseries scan buckets by this column only.
    pub time_key: Option<String>,
    /// Secondary indexes declared on the collection, used to route ungrouped
    /// `COUNT(*)` / aggregates over indexed equalities (`#797`).
    pub indexes: Vec<IndexSpec>,
}

/// A `time_bucket(interval, column)` GROUP BY key.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct TimeBucketKey {
    /// Index of the key in `AggregateParams::group_by`.
    pub group_index: usize,
    /// Bucket width in milliseconds. 0 when the interval is not a literal
    /// the planner can read.
    pub interval_ms: i64,
}
