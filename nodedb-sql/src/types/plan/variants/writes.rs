// SPDX-License-Identifier: Apache-2.0

//! Write-plan payloads: `INSERT`, key-value `INSERT`, `UPSERT`.

use crate::types::query::EngineType;
use crate::types_expr::{SqlExpr, SqlValue};

use super::super::row_types::{KvInsertIntent, WriteRoute};
use super::super::valid_interval::{ValidInterval, ValidIntervalAssign};

/// Payload of [`SqlPlan::Insert`](crate::types::SqlPlan::Insert).
#[derive(Debug, Clone)]
pub struct InsertPlan {
    pub returning: Option<crate::types::ResolvedReturning>,
    pub collection: String,
    pub engine: EngineType,
    /// The lowering these rows take, chosen by the engine's `EngineRules`.
    /// The conversion layer reads it instead of re-deciding from `engine`.
    pub route: WriteRoute,
    /// Every declared DEFAULT already materialized and every literal
    /// coerced to its declared column type by the planner. No row holds
    /// `_ts_valid_from` / `_ts_valid_until`.
    pub rows: Vec<Vec<(String, SqlValue)>>,
    /// The valid-time interval of each row, one entry per row in row
    /// order. `None` takes the default interval.
    pub valid_time: Vec<Option<ValidInterval>>,
    /// Whether a DEFAULT materialized into `rows` was volatile. The
    /// planner evaluates declared defaults while building this plan, so a
    /// cached plan would replay one execution's value; a volatile plan is
    /// never cached.
    pub volatile_defaults: bool,
    /// `ON CONFLICT DO NOTHING` semantics: when true, duplicate-PK rows
    /// are silently skipped instead of raising `unique_violation`. Plain
    /// `INSERT` (no `ON CONFLICT` clause) sets this to `false`.
    pub if_absent: bool,
    /// Raw column type strings from the catalog: `(column_name, type_str)`.
    /// Forwarded from `InsertParams::column_schema`. Used by columnar
    /// converters to reconstruct the exact `ColumnType` for columns whose
    /// `SqlDataType` is ambiguous (e.g. JSON and Bytes both map to Bytes).
    pub column_schema: Vec<(String, String)>,
    /// Declared `PRIMARY KEY` column name (if any), from
    /// `InsertParams::primary_key`. Used by the conversion layer to
    /// extract the document id from the correct column instead of
    /// guessing at `id`/`document_id`/`key`.
    pub primary_key: Option<String>,
}

/// Payload of [`SqlPlan::KvInsert`](crate::types::SqlPlan::KvInsert).
#[derive(Debug, Clone)]
pub struct KvInsertPlan {
    pub returning: Option<crate::types::ResolvedReturning>,
    pub collection: String,
    pub entries: Vec<(SqlValue, Vec<(String, SqlValue)>)>,
    /// TTL in seconds per row (parallel to `entries`):
    /// - `None`: no `ttl` column or `ttl` is `NULL` (keep a live key's TTL;
    ///   new key is persistent).
    /// - `Some(0)`: explicit `ttl: 0` (clear any existing TTL).
    /// - `Some(n)`: explicit positive TTL of `n` seconds.
    pub ttl_secs: Vec<Option<u64>>,
    /// INSERT-vs-UPSERT distinction. `KvOp::Put` is a Redis-SET-style
    /// upsert by design; to honor SQL `INSERT` semantics the planner must
    /// tell the converter whether a duplicate key should raise (plain
    /// `INSERT`, `Insert`), be silently skipped (`ON CONFLICT DO NOTHING`,
    /// `InsertIfAbsent`), or overwrite (`UPSERT` / `ON CONFLICT DO
    /// UPDATE`, `Put`).
    pub intent: KvInsertIntent,
    /// `ON CONFLICT (key) DO UPDATE SET field = expr` assignments, carried
    /// through when `intent == Put` via the ON-CONFLICT-DO-UPDATE path.
    /// Empty for plain UPSERT (whole-value overwrite) and for INSERT
    /// variants.
    pub on_conflict_updates: Vec<(String, SqlExpr)>,
    /// Whether any DEFAULT materialized into `entries` came from a
    /// `Volatile` expression. The key-value planner evaluates declared
    /// defaults while building this plan, so a cached plan would replay
    /// one execution's value; a volatile plan is never cached.
    pub volatile_defaults: bool,
}

/// Payload of [`SqlPlan::Upsert`](crate::types::SqlPlan::Upsert).
#[derive(Debug, Clone)]
pub struct UpsertPlan {
    pub returning: Option<crate::types::ResolvedReturning>,
    pub collection: String,
    pub engine: EngineType,
    /// The lowering these rows take. Mirrors `Insert::route`.
    pub route: WriteRoute,
    /// Defaults materialized and literals coerced, as in `Insert::rows`.
    pub rows: Vec<Vec<(String, SqlValue)>>,
    /// Mirrors `Insert::valid_time`.
    pub valid_time: Vec<Option<ValidInterval>>,
    /// Mirrors `Insert::volatile_defaults`.
    pub volatile_defaults: bool,
    /// `ON CONFLICT (...) DO UPDATE SET field = expr` assignments.
    /// When empty, upsert is a plain merge: new columns overwrite existing.
    /// When non-empty, the engine applies these per-row against the
    /// *existing* document instead of merging the inserted values.
    pub on_conflict_updates: Vec<(String, SqlExpr)>,
    /// The valid-time change `DO UPDATE SET` makes to the existing row.
    /// No entry of `on_conflict_updates` names a valid-time column.
    pub on_conflict_valid_time: ValidIntervalAssign,
    /// Raw column type strings from the catalog: `(column_name, type_str)`.
    /// Mirrors `Insert::column_schema` — see that field for rationale.
    pub column_schema: Vec<(String, String)>,
    /// Declared `PRIMARY KEY` column name (if any). See `Insert::primary_key`.
    pub primary_key: Option<String>,
}

/// Pre-execution key-selection query for an `UPDATE` or `DELETE` whose `WHERE`
/// clause contains a subquery (`IN`, `NOT IN`, `EXISTS`, `NOT EXISTS`, scalar
/// comparison).
#[derive(Debug, Clone)]
pub struct DmlSelectionQuery {
    pub query: Box<crate::types::SqlPlan>,
    pub key_columns: Vec<String>,
    /// Top-level subquery-free `AND` conjuncts from the original `WHERE`
    /// predicate, preserved on the materialized `BulkUpdate`/`BulkDelete`
    /// so concurrent writers recheck them atomically at apply time.
    pub residual_filters: Vec<crate::types::Filter>,
}
