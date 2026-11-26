// SPDX-License-Identifier: Apache-2.0

//! A subquery in the ON clause of a LEFT JOIN LATERAL.
//!
//! A LEFT LATERAL tests its ON predicate per merged row, after the inner
//! ORDER BY and LIMIT, before it decides to null-extend an outer row. So an
//! ON subquery runs once per statement, and the join tests each merged row
//! against its result.

use crate::types::filter::Filter;

use super::plan::SqlPlan;

/// One subquery of a LEFT JOIN LATERAL's ON predicate.
#[derive(Debug, Clone)]
pub struct LateralOnSubquery {
    /// The subquery's plan. It reads no column of the merged row, so it runs
    /// once for the whole join.
    pub plan: SqlPlan,
    /// Equality keys as `(merged_field, inner_field)` pairs. A merged row
    /// matches a subquery row when every pair holds equal non-NULL values.
    /// Empty for an uncorrelated EXISTS and for a scalar.
    pub keys: Vec<(String, String)>,
    /// How a merged row tests against the subquery's rows.
    pub kind: LateralOnKind,
    /// The comparison a scalar subquery takes part in, over the merged row
    /// with the scalar's value under `LateralOnKind::Scalar::row_field`.
    /// Empty for every other kind.
    pub filters: Vec<Filter>,
}

/// How a merged row tests against an ON subquery's rows.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum LateralOnKind {
    /// `IN (SELECT ...)` and `EXISTS`: some subquery row matches the keys.
    Semi,
    /// `NOT EXISTS`: no subquery row matches the keys.
    Anti,
    /// `NOT IN (SELECT ...)`: no subquery row matches, and no NULL makes the
    /// comparison unknown.
    AntiNullAware,
    /// A scalar subquery in a comparison. Zero rows give NULL. More than one
    /// row is a cardinality error, SQLSTATE `21000`.
    Scalar {
        /// The field each subquery row carries the value under.
        value_field: String,
        /// The field the comparison reads the value from in the merged row.
        row_field: String,
    },
}
