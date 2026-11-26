// SPDX-License-Identifier: Apache-2.0

//! The ON subqueries a LEFT JOIN LATERAL tests per merged row.
//!
//! A LEFT LATERAL tests its ON predicate per merged row, after the inner
//! ORDER BY and LIMIT, before it null-extends an outer row. The executor runs
//! each subquery plan once before the outer loop. It then tests every merged
//! row against the subquery's rows.

/// One subquery of a LEFT JOIN LATERAL's ON predicate.
#[derive(
    Debug,
    Clone,
    PartialEq,
    serde::Serialize,
    serde::Deserialize,
    zerompk::ToMessagePack,
    zerompk::FromMessagePack,
)]
pub struct LateralOnSubquery {
    /// The subquery's plan. It reads no column of the merged row, so it
    /// runs once for the whole join.
    pub plan: Box<crate::physical_plan::PhysicalPlan>,
    /// Equality keys as `(merged_field, inner_field)` pairs. Empty for an
    /// uncorrelated EXISTS and for a scalar.
    pub keys: Vec<(String, String)>,
    /// How a merged row tests against the subquery's rows.
    pub test: LateralOnTest,
    /// The comparison a scalar subquery takes part in, as msgpack
    /// `ScanFilter`s over the merged row with every scalar value attached.
    /// Empty for every other test.
    pub filters: Vec<u8>,
}

/// How a merged row tests against an ON subquery's rows.
#[derive(
    Debug,
    Clone,
    PartialEq,
    Eq,
    serde::Serialize,
    serde::Deserialize,
    zerompk::ToMessagePack,
    zerompk::FromMessagePack,
)]
pub enum LateralOnTest {
    /// `IN (SELECT ...)` and `EXISTS`: some subquery row matches the keys.
    Semi,
    /// `NOT EXISTS`: no subquery row matches the keys.
    Anti,
    /// `NOT IN (SELECT ...)`: no subquery row matches, and no NULL makes the
    /// comparison unknown.
    AntiNullAware,
    /// A scalar subquery in a comparison. Zero rows give NULL. More than one
    /// row fails the query with SQLSTATE `21000`.
    Scalar {
        /// The field each subquery row carries the value under.
        value_field: String,
        /// The field the comparison reads the value from in the merged row.
        row_field: String,
    },
}
