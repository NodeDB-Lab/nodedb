// SPDX-License-Identifier: Apache-2.0

//! Query structure types: projections, sort keys, aggregates, windows, engine/join/spatial enums.

use crate::types_expr::SqlExpr;

/// Database engine type for a collection.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum EngineType {
    DocumentSchemaless,
    DocumentStrict,
    KeyValue,
    Columnar,
    Timeseries,
    Spatial,
    /// ND sparse array engine — `CREATE ARRAY ...`. Routes through
    /// `ArrayRules` for SQL-level validation, but most table-shaped
    /// operations are unsupported on this engine (DML happens via
    /// dedicated `INSERT INTO ARRAY` / `DELETE FROM ARRAY` syntax).
    Array,
    /// A continuous aggregate read as a relation. Read-only: routes through
    /// `ContinuousAggregateRules`, which refuses every write.
    ContinuousAggregate,
    /// A streaming materialized view read as a relation. Read-only: routes
    /// through `StreamingMvRules`, which refuses every write.
    StreamingMaterializedView,
}

/// SQL join type.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum JoinType {
    Inner,
    Left,
    Right,
    Full,
    Semi,
    /// `NOT EXISTS`: left rows with no match. A NULL key only fails to match.
    Anti,
    /// `NOT IN (subquery)`: SQL null-aware anti join. A NULL key in a
    /// non-empty subquery rejects every outer row, and an outer NULL key is
    /// rejected unless the subquery is empty.
    AntiNullAware,
    Cross,
    /// A cross join that attaches a scalar subquery's single value to each
    /// outer row. Its output lists the outer side only. The right side
    /// yields at most one row, and zero rows attach NULL.
    ScalarCross,
    /// A keyed left join that attaches a correlated scalar subquery's value
    /// to each outer row. Its output lists the outer side only. More than
    /// one match for an outer row is SQLSTATE `21000`, and no match attaches NULL.
    ScalarLeft,
    /// Correlated `NOT IN (subquery)`: the NULL rules apply per correlation
    /// group. The value key comes last in the join keys.
    AntiNullAwareCorrelated,
}

impl JoinType {
    pub fn as_str(&self) -> &'static str {
        match self {
            Self::Inner => "inner",
            Self::Left => "left",
            Self::Right => "right",
            Self::Full => "full",
            Self::Semi => "semi",
            Self::Anti => "anti",
            Self::AntiNullAware => "anti_null_aware",
            Self::Cross | Self::ScalarCross => "cross",
            Self::ScalarLeft => "scalar_left",
            Self::AntiNullAwareCorrelated => "anti_null_aware_correlated",
        }
    }
}

/// Spatial predicate types.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum SpatialPredicate {
    DWithin,
    DWithin3D,
    Contains,
    Intersects,
    Within,
}

/// Projection item in SELECT.
#[derive(Debug, Clone)]
pub enum Projection {
    /// Simple column reference: `SELECT name`
    Column(String),
    /// All columns: `SELECT *`
    Star,
    /// Qualified star: `SELECT t.*`
    QualifiedStar(String),
    /// Computed expression: `SELECT price * qty AS total`
    Computed { expr: SqlExpr, alias: String },
    /// Expression the Control Plane evaluates per output row after the Data
    /// Plane returns the rows (a sequence accessor, possibly inside a larger
    /// expression). The Data Plane projects the base columns the expression
    /// references; the response stage evaluates `expr`, writes `alias`, and
    /// drops those base columns.
    CpComputed { expr: SqlExpr, alias: String },
}

/// Sort key for ORDER BY.
#[derive(Debug, Clone)]
pub struct SortKey {
    pub expr: SqlExpr,
    pub ascending: bool,
    pub nulls_first: bool,
}

/// Aggregate expression: `COUNT(*)`, `SUM(amount)`, etc.
#[derive(Debug, Clone)]
pub struct AggregateExpr {
    pub function: String,
    pub args: Vec<SqlExpr>,
    pub alias: String,
    pub distinct: bool,
    /// For the synthetic `GROUPING(col)` pseudo-aggregate: the index of `col`
    /// in the canonical group-by key list. The executor uses this index to read
    /// the grouping-set bitmask and return 0 (present) or 1 (NULL-filled).
    /// `None` for all ordinary aggregate functions.
    pub grouping_col_index: Option<usize>,
    /// Lowercase source text of a `FILTER (WHERE ...)` predicate. The
    /// planner folds the predicate into `args` as
    /// `CASE WHEN <predicate> THEN <arg> END`, so a row the predicate does
    /// not admit feeds NULL, which every aggregate skips. The text is part
    /// of the output key only.
    pub filter_text: Option<String>,
    /// Lowercase source text of a computed argument (`v * 2`). `None` for a
    /// column or wildcard argument. Part of the aggregate's output key, so
    /// two computed aggregates of one function get distinct keys.
    pub arg_text: Option<String>,
}

/// Records SELECT-list interleaving of GROUP BY keys and aggregate
/// expressions so the output-schema builder emits columns in the user's
/// SELECT order instead of a hardcoded group-keys-first order.
/// `GroupKey(i)` indexes `Aggregate::group_by[i]`; `Aggregate(j)` indexes
/// `Aggregate::aggregates[j]`. Empty = no projection was in scope when the
/// plan was built (engine-rules base plan); output_schema falls back to
/// group-keys-first, matching pre-fix behavior.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum AggOutputSlot {
    GroupKey(usize),
    Aggregate(usize),
}

/// Window function specification.
#[derive(Debug, Clone)]
pub struct WindowSpec {
    pub function: String,
    pub args: Vec<SqlExpr>,
    pub partition_by: Vec<SqlExpr>,
    pub order_by: Vec<SortKey>,
    pub alias: String,
    /// Frame specification (`ROWS`/`RANGE` BETWEEN ... AND ...).
    /// Defaults to `RANGE UNBOUNDED PRECEDING TO CURRENT ROW`
    /// when the SQL omits a frame clause.
    pub frame: nodedb_query::WindowFrame,
}
