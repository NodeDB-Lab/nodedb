// SPDX-License-Identifier: BUSL-1.1

//! Where each `*` of a projection sits in the output columns, and which row
//! keys it reaches.

use std::ops::Range;

/// The `*` entries of one projection, in SELECT-list order.
#[derive(Clone, Debug, Default)]
pub struct StarLayout {
    /// True when every `*` expands into relations that accept no undeclared
    /// column. The schema's `columns` then list each star's columns in
    /// storage order.
    ///
    /// False for a star over a schemaless relation. Its rows carry fields no
    /// catalog declares, so the shaper derives that star's columns from them.
    pub expanded: bool,
    /// One span per `*`, in SELECT-list order.
    pub spans: Vec<StarSpan>,
    /// The row keys the projection's own computed entries write. A star
    /// derived from the rows never lists them.
    pub computed_keys: Vec<String>,
}

/// One `*` of a projection.
#[derive(Clone, Debug)]
pub struct StarSpan {
    /// The schema columns the `*` announces.
    pub columns: Range<usize>,
    /// The row keys the `*` reaches.
    pub reach: StarReach,
    /// Per-side breakdown of `columns` in FROM order, when the span expands
    /// over known relations. Empty for legacy or hand-built spans.
    pub sides: Vec<StarSpanSide>,
}

/// One relation a `*` span expands over, in FROM order.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct StarSpanSide {
    /// Row-key prefix (`<qualifier>.<column>`), or `None` for a
    /// single-relation star.
    pub qualifier: Option<String>,
    /// Sub-range of `OutputSchema::columns` holding this side's announced
    /// columns, in declared order.
    pub columns: Range<usize>,
    /// True when `columns` lists every column this side declares, so the
    /// shaper emits `columns` in declared order even when another side in
    /// the same query is open.
    pub closed: bool,
    /// True when row keys under `qualifier` not covered by `columns` still
    /// belong to this side.
    pub unlisted_keys: bool,
    /// Identity row key of an open side (for example `t.id` or `t.sku`),
    /// emitted first among that side's keys when present in the rows.
    pub identity_key: Option<String>,
}

impl StarSpan {
    /// Whether the side at `index` also shows the fields that
    /// [`Self::names_no_side`] finds. It is the last open side.
    pub fn shows_fields_of_no_side(&self, index: usize) -> bool {
        self.sides.len() > 1 && self.sides.iter().rposition(|side| !side.closed) == Some(index)
    }

    /// Whether `key` is a field with a dot in its name, which the merged row
    /// of a join holds with no side before it.
    pub fn names_no_side(&self, key: &str) -> bool {
        key.split_once('.').is_some_and(|(prefix, _)| {
            self.sides
                .iter()
                .all(|side| side.qualifier.as_deref().is_some_and(|q| q != prefix))
        })
    }
}

/// The row keys one `*` reaches.
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum StarReach {
    /// Every key of the row. A star over one relation reaches its whole row.
    WholeRow,
    /// The keys `<qualifier>.<column>` of the join sides these qualifiers
    /// name.
    Sides(Vec<String>),
}

impl StarReach {
    /// True when the star reaches the row key `key`.
    pub fn reaches(&self, key: &str) -> bool {
        match self {
            Self::WholeRow => true,
            Self::Sides(qualifiers) => key
                .split_once('.')
                .is_some_and(|(qualifier, _)| qualifiers.iter().any(|q| q == qualifier)),
        }
    }

    /// The column name the star shows the row key `key` under. A join side's
    /// key shows its bare column name.
    pub fn display_name<'a>(&self, key: &'a str) -> &'a str {
        match self {
            Self::WholeRow => key,
            Self::Sides(_) => key.split_once('.').map_or(key, |(_, column)| column),
        }
    }
}

#[cfg(test)]
#[path = "star_layout_tests.rs"]
mod tests;
