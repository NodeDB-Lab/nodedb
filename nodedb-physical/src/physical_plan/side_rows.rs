// SPDX-License-Identifier: Apache-2.0

//! What the rows of a join side are, as the planner states it.

/// The keys the rows of a join side carry before the join merges them.
///
/// The planner knows it from the query. A later step takes this statement and
/// reads nothing into an empty collection name or a missing alias.
#[derive(
    Debug,
    Clone,
    Copy,
    Default,
    PartialEq,
    Eq,
    serde::Serialize,
    serde::Deserialize,
    zerompk::ToMessagePack,
    zerompk::FromMessagePack,
)]
#[msgpack(c_enum)]
#[repr(u8)]
pub enum SideRows {
    /// Rows of one relation, keyed by bare column names.
    #[default]
    Plain = 0,
    /// Rows of a nested join. Each key carries the qualifier of its relation,
    /// and the outer query reads it by that qualifier.
    Chain = 1,
    /// Rows of a named relation with a body of its own. The outer query reads
    /// them by that name, so a qualifier from inside the body ends here.
    Derived = 2,
}
