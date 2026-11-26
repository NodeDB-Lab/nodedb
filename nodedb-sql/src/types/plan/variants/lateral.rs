// SPDX-License-Identifier: Apache-2.0

//! LATERAL join plan payloads.

use crate::temporal::TemporalScope;
use crate::types::filter::Filter;
use crate::types::query::{Projection, SortKey};

use super::lateral_on::LateralOnSubquery;
use super::plan::SqlPlan;

/// Payload of [`SqlPlan::LateralTopK`](crate::types::SqlPlan::LateralTopK).
#[derive(Debug, Clone)]
pub struct LateralTopKPlan {
    /// Plan producing outer rows.
    pub outer: Box<SqlPlan>,
    /// Alias used to qualify outer table columns (e.g. `"u"`).
    pub outer_alias: Option<String>,
    /// Inner collection to scan.
    pub inner_collection: String,
    /// The inner SELECT list, the columns `lateral_alias.*` exposes. A column
    /// of the inner relation is unqualified. A column of the outer relation
    /// keeps its qualifier. A star keeps every stored column. A renamed
    /// column names its source column. The join evaluates each evaluated
    /// entry per inner row, over the inner row and the outer row.
    pub inner_projection: Vec<Projection>,
    /// Pre-filter applied to inner rows (non-correlated filters).
    pub inner_filters: Vec<Filter>,
    /// Sort keys for the inner per-outer-row result.
    pub inner_order_by: Vec<SortKey>,
    /// Maximum number of inner rows per outer row.
    pub inner_limit: usize,
    /// Equi-join pairs `(outer_col, inner_col)`.
    pub correlation_keys: Vec<(String, String)>,
    /// Alias under which inner rows are presented.
    pub lateral_alias: String,
    /// Post-lateral projection.
    pub projection: Vec<Projection>,
    /// The ON predicate of `JOIN LATERAL`, over the merged row. A merged row
    /// that fails it is dropped. A LEFT join keeps an outer row none passes,
    /// with no inner fields. Empty for the comma form and for `ON true`.
    pub join_filters: Vec<Filter>,
    /// The subqueries of a LEFT join's ON predicate. Each merged row passes
    /// every one of them and `join_filters`. Empty for any other join.
    pub on_subqueries: Vec<LateralOnSubquery>,
    /// LEFT join semantics: preserve outer rows even when inner is empty.
    pub left_join: bool,
    /// The statement's `AS OF`. Each inner scan reads at its system time, the
    /// cut `outer` reads at. A loop's inner plan carries its own.
    pub temporal: TemporalScope,
}

/// Payload of [`SqlPlan::LateralLoop`](crate::types::SqlPlan::LateralLoop).
#[derive(Debug, Clone)]
pub struct LateralLoopPlan {
    /// Plan producing outer rows.
    pub outer: Box<SqlPlan>,
    /// Alias used to qualify outer table columns.
    pub outer_alias: Option<String>,
    /// Inner subquery plan (correlation predicates are injected at runtime).
    /// Its sort keys and limit order and cut each outer row's inner rows. Its
    /// SELECT list names the lateral relation's columns, and the join
    /// evaluates each evaluated entry per inner row.
    pub inner: Box<SqlPlan>,
    /// Correlated predicates extracted from the inner WHERE that reference
    /// outer columns.  Each entry is `(inner_field, outer_field)`.
    pub correlation_predicates: Vec<(String, String)>,
    /// Alias under which inner rows are presented.
    pub lateral_alias: String,
    /// Post-lateral projection.
    pub projection: Vec<Projection>,
    /// Maximum outer rows allowed. Queries exceeding this return an error.
    pub outer_row_cap: usize,
    /// The ON predicate of `JOIN LATERAL`, over the merged row. A merged row
    /// that fails it is dropped. A LEFT join keeps an outer row none passes,
    /// with no inner fields. Empty for the comma form and for `ON true`.
    pub join_filters: Vec<Filter>,
    /// See [`LateralTopKPlan::on_subqueries`].
    pub on_subqueries: Vec<LateralOnSubquery>,
    /// LEFT join semantics: preserve outer rows even when inner is empty.
    pub left_join: bool,
}
