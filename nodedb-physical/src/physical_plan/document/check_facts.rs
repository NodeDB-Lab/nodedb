// SPDX-License-Identifier: Apache-2.0

//! The types that carry a subquery `CHECK` to the Data Plane.
//!
//! The Control Plane runs the subquery and ships its values with the write.
//! The Data Plane judges the post-image against them.

use nodedb_types::Value;

/// The `operand [NOT] IN (subquery)` form of a `CHECK`, without its subquery.
#[derive(
    Debug,
    Clone,
    PartialEq,
    Eq,
    PartialOrd,
    Ord,
    serde::Serialize,
    serde::Deserialize,
    zerompk::ToMessagePack,
    zerompk::FromMessagePack,
)]
pub struct CheckMembershipWire {
    /// The left operand, with no `NEW.` qualifier.
    pub operand_sql: String,
    /// `true` for `NOT IN`.
    pub negated: bool,
}

/// The values the subquery of one `CHECK` returned for one write.
///
/// A constraint takes these values when both its name and its text match, so
/// values resolved for another definition judge nothing.
#[derive(
    Debug,
    Clone,
    PartialEq,
    serde::Serialize,
    serde::Deserialize,
    zerompk::ToMessagePack,
    zerompk::FromMessagePack,
)]
pub struct CheckFacts {
    /// Constraint name.
    pub constraint: String,
    /// Constraint text, as the catalog stores it.
    pub check_sql: String,
    /// The distinct values of the subquery, as one array. A SQL NULL is one
    /// element.
    pub values: Value,
}
