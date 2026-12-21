// SPDX-License-Identifier: BUSL-1.1

//! Sort-merge join pairing under the join match rule.
//!
//! Rows pair when every key column pair orders `Equal` under
//! `Value::sql_order`: the relation the hash join matches on. Each side
//! sorts by route key (see [`nodedb_query::join_match::join_route_key`]),
//! so every pair that can match falls in one run of equal route keys. Each
//! pair in a run is confirmed with `sql_order`. A row with a NULL, missing
//! or equal-nothing key component pairs with no row. An outer join
//! null-extends it.
//!
//! The stored-column order of a pre-sorted input is not route order across
//! kinds (`'10'` sorts before `'9'` as text, after it as a number), so each
//! side is always sorted by route key.

use std::cmp::Ordering;

use nodedb_query::EvalError;
use nodedb_query::join_match::{JoinKey, join_key_order, join_route_key, join_values_match};
use nodedb_query::msgpack_scan::join_key_values;
use nodedb_types::Value;

pub(super) use super::merge_left_only::{CompositeTuples, LeftOnlyMode};
use super::merge_left_only::{LeftOnlyInput, left_only_rows};

/// One row's route key and key values. `None` for a key with a NULL,
/// missing or equal-nothing component.
pub(super) type MatchKey = Option<(JoinKey, Vec<Value>)>;

/// Each row's match key, read through its object format. A row that is not
/// a decodable object is an error.
pub(super) fn rows_match_keys(
    docs: &[(String, Vec<u8>)],
    keys: &[&str],
) -> Result<Vec<MatchKey>, EvalError> {
    docs.iter()
        .map(|(_, bytes)| {
            let values = join_key_values(bytes, keys)?;
            if values.iter().any(|value| matches!(value, Value::Null)) {
                return Ok(None);
            }
            Ok(join_route_key(&values).map(|route| (route, values)))
        })
        .collect()
}

/// Order two present keys by route key. `Equal` for every pair that can
/// match, and for some that do not: [`keys_match`] decides.
pub(super) fn compare_present(a: &(JoinKey, Vec<Value>), b: &(JoinKey, Vec<Value>)) -> Ordering {
    join_key_order(&a.0, &b.0)
}

/// Whether two present keys match under `sql_order`.
pub(super) fn keys_match(a: &(JoinKey, Vec<Value>), b: &(JoinKey, Vec<Value>)) -> bool {
    join_values_match(&a.1, &b.1)
}

/// One output row of a sort-merge join, by input row index.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(super) enum Pair {
    Matched(usize, usize),
    LeftOnly(usize),
    RightOnly(usize),
}

/// How a sort-merge join pairs its sides.
pub(super) struct MergeSpec {
    /// Semi or anti: emit qualifying left rows instead of pairs.
    pub(super) left_only: Option<LeftOnlyMode>,
    /// LEFT or FULL: emit unmatched left rows.
    pub(super) is_left: bool,
    /// RIGHT or FULL: emit unmatched right rows.
    pub(super) is_right: bool,
    /// The most pairs to emit.
    pub(super) limit: usize,
    /// Each side's key tuples for a composite `NOT IN`; `None` otherwise.
    pub(super) composite: Option<CompositeTuples>,
}

/// Indices of the rows with a present key, sorted by route key, and the
/// indices of the rows with a NULL key. The sort is stable, so rows of one
/// route key keep their input order.
fn split_and_sort(keys: &[MatchKey]) -> (Vec<usize>, Vec<usize>) {
    let (mut present, null): (Vec<usize>, Vec<usize>) =
        (0..keys.len()).partition(|&index| keys[index].is_some());
    present.sort_by(|&a, &b| match (&keys[a], &keys[b]) {
        (Some(a), Some(b)) => compare_present(a, b),
        _ => Ordering::Equal,
    });
    (present, null)
}

/// The end of the run of `indices[start..]` whose key equals the key at
/// `indices[start]`.
fn key_group_end(indices: &[usize], keys: &[MatchKey], start: usize) -> usize {
    let Some(Some(pivot)) = indices.get(start).map(|&index| &keys[index]) else {
        return start;
    };
    let mut end = start + 1;
    while let Some(Some(current)) = indices.get(end).map(|&index| &keys[index]) {
        if compare_present(pivot, current).is_ne() {
            break;
        }
        end += 1;
    }
    end
}

/// Pair the rows of both sides by match key, in merge order, then the
/// NULL-key rows an outer join null-extends.
pub(super) fn merge_pairs(
    left: &[MatchKey],
    right: &[MatchKey],
    spec: MergeSpec,
) -> Result<Vec<Pair>, EvalError> {
    let (left_indices, left_null) = split_and_sort(left);
    let (right_indices, right_null) = split_and_sort(right);
    if let Some(mode) = spec.left_only {
        return left_only_rows(LeftOnlyInput {
            left,
            right,
            left_indices: &left_indices,
            left_null: &left_null,
            right_indices: &right_indices,
            mode,
            limit: spec.limit,
            composite: spec.composite,
        });
    }
    let mut pairs = Vec::new();
    let mut right_matched = vec![false; right.len()];
    let (mut li, mut ri) = (0usize, 0usize);
    while li < left_indices.len() && ri < right_indices.len() && pairs.len() < spec.limit {
        let (left_idx, right_idx) = (left_indices[li], right_indices[ri]);
        let order = match (&left[left_idx], &right[right_idx]) {
            (Some(a), Some(b)) => compare_present(a, b),
            _ => Ordering::Equal,
        };
        match order {
            Ordering::Less => {
                if spec.is_left {
                    pairs.push(Pair::LeftOnly(left_idx));
                }
                li += 1;
            }
            Ordering::Greater => {
                if spec.is_right {
                    right_matched[right_idx] = true;
                    pairs.push(Pair::RightOnly(right_idx));
                }
                ri += 1;
            }
            Ordering::Equal => {
                let left_end = key_group_end(&left_indices, left, li);
                let right_end = key_group_end(&right_indices, right, ri);
                // One route key holds every pair that can match, and some
                // that do not: each pair is confirmed.
                'outer: for &lj in &left_indices[li..left_end] {
                    let mut left_matched = false;
                    for &rj in &right_indices[ri..right_end] {
                        let (Some(a), Some(b)) = (&left[lj], &right[rj]) else {
                            continue;
                        };
                        if !keys_match(a, b) {
                            continue;
                        }
                        if pairs.len() >= spec.limit {
                            break 'outer;
                        }
                        left_matched = true;
                        right_matched[rj] = true;
                        pairs.push(Pair::Matched(lj, rj));
                    }
                    if !left_matched && spec.is_left && pairs.len() < spec.limit {
                        pairs.push(Pair::LeftOnly(lj));
                    }
                }
                if spec.is_right {
                    for &rj in &right_indices[ri..right_end] {
                        if !right_matched[rj] && pairs.len() < spec.limit {
                            right_matched[rj] = true;
                            pairs.push(Pair::RightOnly(rj));
                        }
                    }
                }
                li = left_end;
                ri = right_end;
            }
        }
    }
    if spec.is_left {
        for &index in left_indices[li..].iter().chain(&left_null) {
            if pairs.len() >= spec.limit {
                break;
            }
            pairs.push(Pair::LeftOnly(index));
        }
    }
    if spec.is_right {
        for &index in right_indices[ri..].iter().chain(&right_null) {
            if pairs.len() >= spec.limit {
                break;
            }
            if !right_matched[index] {
                pairs.push(Pair::RightOnly(index));
            }
        }
    }
    Ok(pairs)
}

#[cfg(test)]
#[path = "merge_pairs_tests.rs"]
mod tests;
