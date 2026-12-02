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
    /// uncorrelated EXISTS and for an uncorrelated scalar.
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
    /// Correlated `NOT IN`. The last key pair is the value. Every other pair
    /// is a correlation key that picks the merged row's group of subquery
    /// rows. The NULL rules of `NOT IN` apply within that group:
    /// - An empty group passes, a NULL correlation value included.
    /// - A NULL probe value in a non-empty group rejects the row.
    /// - A NULL value in the group rejects the row.
    AntiNullAwareCorrelated,
    /// An uncorrelated scalar subquery in a comparison. Zero rows give NULL.
    /// More than one row fails the query with SQLSTATE `21000`.
    Scalar {
        /// The field each subquery row carries the value under.
        value_field: String,
        /// The field the comparison reads the value from in the merged row.
        row_field: String,
    },
    /// A correlated scalar subquery in a comparison. The keys pick the one
    /// subquery row of each merged row's correlation values.
    /// - No row attaches NULL to both row fields.
    /// - More than one row fails the query with SQLSTATE `21000`.
    ///
    /// The executor reads each merged row's group only when the row reaches
    /// this test, so a key no merged row reads raises no error.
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
