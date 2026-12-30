// SPDX-License-Identifier: Apache-2.0

//! SQL row comparison for `NOT IN`, under [`nodedb_types::Value::sql_order`].
//!
//! For a probe tuple `p` and a set tuple `t`, `p = t` is TRUE when every
//! component pair orders `Equal`, FALSE when some pair orders unequal, and
//! UNKNOWN otherwise. A NULL or incomparable pair is UNKNOWN. `p NOT IN (s)`
//! is TRUE only when `p = t` is FALSE for every `t`, or `s` is empty. So `p`
//! is rejected exactly when some `t` *possibly matches* it: every component
//! pair orders `Equal` or has no order.
//!
//! [`NotInIndex`] answers that over a set of tuples. It groups the tuples
//! by NULL pattern. For a probe, the compared components of a group are the
//! ones non-NULL on both sides:
//! - No compared component: every tuple of the group possibly matches.
//! - Every compared column of the group holds only kinds that compare with
//!   the probe's value: only an all-`Equal` tuple matches. The group finds
//!   it through bucket keys, see [`super::keys`].
//! - Otherwise some tuple can be incomparable with the probe: the group is
//!   scanned pair by pair.
//!
//! A single-column `NOT IN` is the one-column case. A set with a NULL
//! rejects every probe, a NULL probe is rejected by a non-empty set, and a
//! probe is rejected by an incomparable set value such as `5` against
//! `true`.

use std::cell::RefCell;
use std::cmp::Ordering;
use std::collections::HashMap;

use nodedb_types::Value;

use super::keys::{JoinKey, KeyScratch, for_each_row_key, join_row_keys};
use super::kinds::ColumnKinds;
use crate::expr::EvalError;

/// The most key columns a `NOT IN` compares: one bit per column.
pub const MAX_NOT_IN_COLUMNS: usize = 64;

/// The tuples of one NULL pattern.
#[derive(Debug, Default)]
struct Group {
    /// Each tuple's id and values.
    tuples: Vec<(usize, Vec<Value>)>,
    /// The kinds of each column's non-NULL values.
    kinds: Vec<ColumnKinds>,
    /// Compared mask → bucket key of the compared components → tuple
    /// positions. Built on first use of a mask.
    projections: RefCell<HashMap<u64, HashMap<JoinKey, Vec<usize>>>>,
}

/// Buffers a probe of a [`NotInIndex`] reuses.
#[derive(Debug, Default)]
struct NotInScratch {
    keys: KeyScratch,
    positions: Vec<usize>,
    hits: Vec<usize>,
}

/// Set tuples answering whether any possibly matches a probe tuple.
#[derive(Debug)]
pub struct NotInIndex {
    width: usize,
    len: usize,
    groups: HashMap<u64, Group>,
    /// Probe buffers, reused across probes.
    scratch: RefCell<NotInScratch>,
}

impl NotInIndex {
    /// An empty index over tuples of `width` columns. More than
    /// [`MAX_NOT_IN_COLUMNS`] columns is an error.
    pub fn new(width: usize) -> Result<Self, EvalError> {
        if width > MAX_NOT_IN_COLUMNS {
            return Err(EvalError::ArgumentValue {
                function: "not in",
                position: 1,
                reason: format!("compares at most {MAX_NOT_IN_COLUMNS} key columns, got {width}"),
            });
        }
        Ok(Self {
            width,
            len: 0,
            groups: HashMap::new(),
            scratch: RefCell::default(),
        })
    }

    /// Add the tuple `id`. A NULL component is NULL.
    pub fn insert(&mut self, id: usize, values: Vec<Value>) {
        let mask = null_mask(&values);
        let group = self.groups.entry(mask).or_insert_with(|| Group {
            kinds: vec![ColumnKinds::default(); self.width],
            ..Group::default()
        });
        for (kinds, value) in group.kinds.iter_mut().zip(&values) {
            kinds.add(value);
        }
        group.projections.get_mut().clear();
        group.tuples.push((id, values));
        self.len += 1;
    }

    /// The number of tuples.
    pub fn len(&self) -> usize {
        self.len
    }

    /// Whether the index holds no tuple.
    pub fn is_empty(&self) -> bool {
        self.len == 0
    }

    /// Whether some tuple possibly matches `probe`.
    pub fn possibly_matches(&self, probe: &[Value]) -> bool {
        let mut scratch = self.scratch.borrow_mut();
        let mut hits = std::mem::take(&mut scratch.hits);
        let mut found = false;
        for (&mask, group) in &self.groups {
            hits.clear();
            group.matches(mask, probe, self.width, true, &mut scratch, &mut hits);
            if !hits.is_empty() {
                found = true;
                break;
            }
        }
        scratch.hits = hits;
        found
    }

    /// Replace `out` with the ids of every tuple that possibly matches
    /// `probe`.
    pub fn possible_matches_into(&self, probe: &[Value], out: &mut Vec<usize>) {
        out.clear();
        let mut scratch = self.scratch.borrow_mut();
        for (&mask, group) in &self.groups {
            group.matches(mask, probe, self.width, false, &mut scratch, out);
        }
    }
}

impl Group {
    /// Append to `out` the ids of this group's tuples that possibly match
    /// `probe`. With `first`, at most one.
    fn matches(
        &self,
        mask: u64,
        probe: &[Value],
        width: usize,
        first: bool,
        scratch: &mut NotInScratch,
        out: &mut Vec<usize>,
    ) {
        let compared = full_mask(width) & !mask & !null_mask(probe);
        let limit = if first { 1 } else { usize::MAX };
        if compared == 0 {
            out.extend(self.tuples.iter().take(limit).map(|(id, _)| *id));
            return;
        }
        let scan = columns(compared).any(|i| match (self.kinds.get(i), probe.get(i)) {
            (Some(kinds), Some(value)) => kinds.may_be_incomparable(value),
            _ => false,
        });
        if scan {
            let possible = |values: &Vec<Value>| {
                columns(compared).all(|i| match (probe.get(i), values.get(i)) {
                    (Some(p), Some(t)) => {
                        !matches!(p.sql_order(t), Some(Ordering::Less | Ordering::Greater))
                    }
                    _ => true,
                })
            };
            out.extend(
                self.tuples
                    .iter()
                    .filter(|(_, values)| possible(values))
                    .take(limit)
                    .map(|(id, _)| *id),
            );
            return;
        }
        let NotInScratch {
            keys, positions, ..
        } = scratch;
        positions.clear();
        let mut projections = self.projections.borrow_mut();
        let by_key = projections.entry(compared).or_insert_with(|| {
            let mut by_key: HashMap<JoinKey, Vec<usize>> = HashMap::new();
            for (position, (_, values)) in self.tuples.iter().enumerate() {
                for key in join_row_keys(&project(values, compared)) {
                    by_key.entry(key).or_default().push(position);
                }
            }
            by_key
        });
        for_each_row_key(
            columns(compared).filter_map(|i| probe.get(i)),
            keys,
            |key| {
                if let Some(found) = by_key.get(key) {
                    positions.extend_from_slice(found);
                }
            },
        );
        positions.sort_unstable();
        positions.dedup();
        out.extend(
            positions
                .iter()
                .filter_map(|&position| self.tuples.get(position))
                .filter(|(_, values)| projected_match(values, probe, compared))
                .take(limit)
                .map(|(id, _)| *id),
        );
    }
}

/// Whether the components of `values` and `probe` that `mask` selects match
/// under `sql_order`: every pair `Equal`, as [`super::keys::join_values_match`]
/// reads them. A column only one side holds does not match.
fn projected_match(values: &[Value], probe: &[Value], mask: u64) -> bool {
    columns(mask).all(|i| match (values.get(i), probe.get(i)) {
        (Some(t), Some(p)) => t.sql_order(p) == Some(Ordering::Equal),
        (None, None) => true,
        _ => false,
    })
}

/// The bit mask of the NULL components of `values`.
fn null_mask(values: &[Value]) -> u64 {
    values
        .iter()
        .enumerate()
        .filter(|(_, value)| matches!(value, Value::Null))
        .fold(0, |mask, (i, _)| mask | (1 << i))
}

/// The mask with one bit per column of a `width`-column tuple.
fn full_mask(width: usize) -> u64 {
    match width {
        MAX_NOT_IN_COLUMNS => u64::MAX,
        n => (1u64 << n) - 1,
    }
}

/// The column positions `mask` selects, in order.
fn columns(mask: u64) -> impl Iterator<Item = usize> {
    (0..MAX_NOT_IN_COLUMNS).filter(move |i| mask & (1 << i) != 0)
}

/// The components of `values` that `mask` selects, in order.
fn project(values: &[Value], mask: u64) -> Vec<Value> {
    columns(mask)
        .filter_map(|i| values.get(i).cloned())
        .collect()
}

#[cfg(test)]
mod tests {
    use super::*;

    use Value::{Integer as I, Null};

    fn text(s: &str) -> Value {
        Value::String(s.into())
    }

    fn index(width: usize, tuples: Vec<Vec<Value>>) -> NotInIndex {
        let mut index = NotInIndex::new(width).expect("width");
        for (id, tuple) in tuples.into_iter().enumerate() {
            index.insert(id, tuple);
        }
        index
    }

    /// The single-column rules of `NOT IN`.
    #[test]
    fn single_column_follows_three_valued_logic() {
        let set = index(1, vec![vec![text("5")], vec![I(7)]]);
        assert!(set.possibly_matches(&[I(5)]), "5 = '5' is unknown");
        assert!(
            set.possibly_matches(&[text("5.0")]),
            "'5.0' <> '5' as text and '5.0' = 7 is unknown"
        );
        assert!(set.possibly_matches(&[I(6)]), "6 = '5' is unknown");
        assert!(set.possibly_matches(&[Null]), "NULL NOT IN a non-empty set");
        assert!(set.possibly_matches(&[text("abc")]), "'abc' = 7 is unknown");

        let bools = index(1, vec![vec![Value::Bool(true)]]);
        assert!(bools.possibly_matches(&[I(5)]), "5 = true is unknown");
        assert!(!bools.possibly_matches(&[Value::Bool(false)]));

        let with_null = index(1, vec![vec![I(1)], vec![Null]]);
        assert!(with_null.possibly_matches(&[I(9)]));

        let empty = index(1, Vec::new());
        assert!(!empty.possibly_matches(&[Null]));
    }

    /// The composite cases of SQL row comparison.
    #[test]
    fn composite_follows_row_comparison() {
        let rejects =
            |probe: Vec<Value>, set: Vec<Vec<Value>>| index(2, set).possibly_matches(&probe);
        assert!(!rejects(vec![I(1), I(1)], vec![vec![I(2), Null]]));
        assert!(rejects(vec![I(1), I(1)], vec![vec![I(1), Null]]));
        assert!(!rejects(vec![I(1), Null], vec![vec![I(2), I(2)]]));
        assert!(rejects(vec![I(1), Null], vec![vec![I(1), I(2)]]));
        assert!(rejects(vec![I(3), I(4)], vec![vec![Null, Null]]));
        assert!(!rejects(vec![I(3), I(4)], vec![vec![I(3), I(5)]]));
        assert!(rejects(
            vec![I(3), I(4)],
            vec![vec![I(3), Value::Bool(true)]]
        ));
        assert!(!rejects(
            vec![I(3), I(4)],
            vec![vec![I(2), Value::Bool(true)]]
        ));
        assert!(rejects(vec![text("3"), I(4)], vec![vec![I(3), text("4")]]));
    }

    #[test]
    fn possible_matches_lists_every_tuple() {
        let set = index(1, vec![vec![I(5)], vec![text("5")], vec![I(6)]]);
        let mut ids = Vec::new();
        set.possible_matches_into(&[text("5.0")], &mut ids);
        ids.sort_unstable();
        assert_eq!(ids, vec![0, 2]);
        set.possible_matches_into(&[I(5)], &mut ids);
        ids.sort_unstable();
        assert_eq!(ids, vec![0, 1]);
    }
}
