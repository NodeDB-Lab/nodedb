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
    /// once for the whole join. A correlated subquery projects each
    /// correlation column under a working key, and `keys` reads them.
    pub plan: SqlPlan,
    /// Equality keys as `(merged_field, inner_field)` pairs. A merged row
    /// matches a subquery row when every pair holds equal non-NULL values.
    /// Empty for an uncorrelated EXISTS and for an uncorrelated scalar.
    pub keys: Vec<(String, String)>,
    /// How a merged row tests against the subquery's rows.
    pub kind: LateralOnKind,
    /// The comparisons the scalar subqueries take part in, over the merged
    /// row with every scalar value attached under its row field. The last
    /// scalar test of a join holds them all. Empty for every other test.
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
    /// Correlated `NOT IN`. The last key pair is the value. Every other pair
    /// is a correlation key that picks the merged row's group of subquery
    /// rows. The NULL rules of `NOT IN` apply within that group:
    /// - An empty group passes, a NULL correlation value included.
    /// - A NULL probe value in a non-empty group rejects the row.
    /// - A NULL value in the group rejects the row.
    AntiNullAwareCorrelated,
    /// An uncorrelated scalar subquery in a comparison. Zero rows give NULL.
    /// More than one row is a cardinality error, SQLSTATE `21000`.
    Scalar {
        /// The field each subquery row carries the value under.
        value_field: String,
        /// The field the comparison reads the value from in the merged row.
        row_field: String,
    },
    /// A correlated scalar subquery in a comparison. `keys` pick the one
    /// subquery row of the merged row's correlation values.
    /// - No row attaches NULL to both row fields.
    /// - More than one row is a cardinality error, SQLSTATE `21000`.
    ///
    /// The comparison reads the empty-group value of an aggregate through a
    /// CASE over the presence field.
    ScalarKeyed {
        /// The field each subquery row carries the value under.
        value_field: String,
        /// The field the comparison reads the value from in the merged row.
        row_field: String,
        /// The field each subquery row carries its group's `count(*)` under.
        /// A shape with no aggregate carries none, and the row reads NULL.
        present_field: String,
        /// The field the comparison reads the presence marker from.
        present_row_field: String,
    },
}
