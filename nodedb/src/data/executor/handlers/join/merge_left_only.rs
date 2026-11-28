// SPDX-License-Identifier: BUSL-1.1

//! Semi and anti sort-merge joins: emit left rows by whether each matches.

use nodedb_query::EvalError;

use super::merge_pairs::{MatchKey, Pair, compare_present, keys_match};
use super::null_aware_tuple::{KeyTuple, PossibleMatchIndex};

/// A join that emits only left rows, by whether each has a match.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(super) enum LeftOnlyMode {
    /// `EXISTS` / `IN`: left rows with a match.
    Semi,
    /// `NOT EXISTS`: left rows without a match, NULL keys included.
    Anti,
    /// `NOT IN`: as `Anti`, but a NULL in a non-empty right side rejects
    /// every left row, and a NULL left key is rejected unless the right side
    /// is empty.
    AntiNullAware,
}

impl LeftOnlyMode {
    /// The mode a physical join type names, `None` for a pairing join.
    pub(super) fn from_join_type(join_type: &str) -> Option<Self> {
        match join_type {
            "semi" => Some(Self::Semi),
            "anti" => Some(Self::Anti),
            super::hash::NULL_AWARE_ANTI => Some(Self::AntiNullAware),
            _ => None,
        }
    }
}

/// The sorted sides of a semi or anti sort-merge join.
pub(super) struct LeftOnlyInput<'a> {
    pub(super) left: &'a [MatchKey],
    pub(super) right: &'a [MatchKey],
    pub(super) left_indices: &'a [usize],
    pub(super) left_null: &'a [usize],
    pub(super) right_indices: &'a [usize],
    pub(super) mode: LeftOnlyMode,
    pub(super) limit: usize,
    /// Each side's key tuples, for a `NOT IN`: SQL row comparison decides
    /// it, not the match keys.
    pub(super) composite: Option<CompositeTuples>,
}

/// Both sides' key tuples of a `NOT IN`, positionally aligned with the
/// rows.
#[derive(Debug, Default)]
pub(super) struct CompositeTuples {
    pub(super) left: Vec<KeyTuple>,
    pub(super) right: Vec<KeyTuple>,
}

/// Left rows of a `NOT IN`, in input order: a row is kept when the right
/// side is empty, or no right tuple possibly equals it under SQL row
/// comparison. A NULL or incomparable pair is UNKNOWN and drops the row.
fn not_in_rows(tuples: CompositeTuples, limit: usize) -> Result<Vec<Pair>, EvalError> {
    let CompositeTuples { left, right } = tuples;
    let mut index = PossibleMatchIndex::default();
    for tuple in right {
        index.insert(tuple)?;
    }
    Ok(left
        .iter()
        .enumerate()
        .filter(|(_, tuple)| index.is_empty() || !index.possibly_matches(tuple))
        .take(limit)
        .map(|(l, _)| Pair::LeftOnly(l))
        .collect())
}

/// Left rows a semi or anti join emits, in merge order, then NULL-key rows.
pub(super) fn left_only_rows(input: LeftOnlyInput<'_>) -> Result<Vec<Pair>, EvalError> {
    let LeftOnlyInput {
        left,
        right,
        left_indices,
        left_null,
        right_indices,
        mode,
        limit,
        composite,
    } = input;
    let semi = match mode {
        LeftOnlyMode::Semi => true,
        LeftOnlyMode::Anti => false,
        // `NOT IN` reads NULL and incomparable pairs, which the match keys
        // do not carry: SQL row comparison over the key tuples decides it.
        LeftOnlyMode::AntiNullAware => {
            let tuples = composite.ok_or_else(|| EvalError::ArgumentValue {
                function: "not in",
                position: 1,
                reason: "a sort-merge NOT IN carries no key tuples".into(),
            })?;
            return not_in_rows(tuples, limit);
        }
    };
    let mut matched = vec![false; left.len()];
    let mut ri = 0usize;
    for &l in left_indices {
        let Some(left_key) = &left[l] else { continue };
        while let Some(Some(right_key)) = right_indices.get(ri).map(|&r| &right[r]) {
            if compare_present(right_key, left_key).is_lt() {
                ri += 1;
            } else {
                break;
            }
        }
        // Every right row of the left row's route key is a candidate. Each
        // is confirmed under `sql_order`.
        matched[l] = right_indices[ri..]
            .iter()
            .map_while(|&r| {
                right[r]
                    .as_ref()
                    .filter(|right_key| compare_present(left_key, right_key).is_eq())
            })
            .any(|right_key| keys_match(left_key, right_key));
    }
    // A NULL-key row matches nothing: a semi join drops it, an anti join
    // keeps it.
    Ok(left_indices
        .iter()
        .map(|&l| (l, matched[l]))
        .chain(left_null.iter().map(|&l| (l, false)))
        .filter(|&(_, has_match)| has_match == semi)
        .take(limit)
        .map(|(l, _)| Pair::LeftOnly(l))
        .collect())
}
