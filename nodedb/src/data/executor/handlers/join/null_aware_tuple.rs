// SPDX-License-Identifier: BUSL-1.1

//! SQL row comparison for a `NOT IN` key, over row bytes.
//!
//! For a probe tuple `p` and a build tuple `b`, `p = b` is TRUE when every
//! component pair orders `Equal`, FALSE when some pair orders unequal, and
//! UNKNOWN otherwise. A NULL or incomparable pair is UNKNOWN. `p NOT IN
//! (build)` is TRUE only when `p = b` is FALSE for every `b`, or the build
//! side is empty. So `p` is rejected exactly when some `b` *possibly
//! matches* it.
//!
//! The rule lives in [`nodedb_query::join_match::NotInIndex`]. This module
//! reads key tuples from rows and holds the indexes the joins share.

use nodedb_query::EvalError;
use nodedb_query::join_match::{MAX_NOT_IN_COLUMNS, NotInIndex};
use nodedb_query::msgpack_scan::join_key_values;
use nodedb_types::Value;

/// One key tuple: each component's value, NULL for NULL or missing.
#[derive(Debug, Clone, PartialEq)]
pub(super) struct KeyTuple {
    components: Vec<Value>,
}

impl KeyTuple {
    /// The key tuple of `keys` in the object row `doc`. More than
    /// [`MAX_NOT_IN_COLUMNS`] columns is an error.
    pub(super) fn of_row<S: AsRef<str>>(doc: &[u8], keys: &[S]) -> Result<Self, EvalError> {
        if keys.len() > MAX_NOT_IN_COLUMNS {
            return Err(EvalError::ArgumentValue {
                function: "not in",
                position: 1,
                reason: format!(
                    "compares at most {MAX_NOT_IN_COLUMNS} key columns, got {}",
                    keys.len()
                ),
            });
        }
        Ok(Self {
            components: join_key_values(doc, keys)?,
        })
    }

    /// The components, in key order.
    pub(super) fn components(&self) -> &[Value] {
        &self.components
    }

    /// Whether any component is NULL.
    pub(super) fn has_null(&self) -> bool {
        self.components
            .iter()
            .any(|component| matches!(component, Value::Null))
    }
}

/// Build tuples answering whether any possibly matches a probe tuple.
#[derive(Debug, Default)]
pub(super) struct PossibleMatchIndex {
    index: Option<NotInIndex>,
}

impl PossibleMatchIndex {
    /// Add one build tuple.
    pub(super) fn insert(&mut self, tuple: KeyTuple) -> Result<(), EvalError> {
        let width = tuple.components.len();
        let index = match &mut self.index {
            Some(index) => index,
            slot => slot.insert(NotInIndex::new(width)?),
        };
        let id = index.len();
        index.insert(id, tuple.components);
        Ok(())
    }

    /// Whether the index holds no tuple.
    pub(super) fn is_empty(&self) -> bool {
        self.index.as_ref().is_none_or(NotInIndex::is_empty)
    }

    /// Whether some build tuple possibly matches `probe`.
    pub(super) fn possibly_matches(&self, probe: &KeyTuple) -> bool {
        self.index
            .as_ref()
            .is_some_and(|index| index.possibly_matches(&probe.components))
    }
}

/// Probe tuples awaiting a check against a stream of build tuples.
#[derive(Debug, Default)]
pub(super) struct PendingNullProbes {
    held: Option<NotInIndex>,
    rejected: Vec<bool>,
    /// The probes the last build tuple possibly matched, reused per tuple.
    hits: Vec<usize>,
}

impl PendingNullProbes {
    /// Hold probe number `index` (its position in the caller's list).
    pub(super) fn hold(&mut self, index: usize, tuple: &KeyTuple) -> Result<(), EvalError> {
        let width = tuple.components.len();
        let held = match &mut self.held {
            Some(held) => held,
            slot => slot.insert(NotInIndex::new(width)?),
        };
        held.insert(index, tuple.components.clone());
        if self.rejected.len() <= index {
            self.rejected.resize(index + 1, false);
        }
        Ok(())
    }

    /// Reject every held probe the build tuple possibly matches. Possible
    /// match is symmetric, so the held probes answer it as a set.
    pub(super) fn check_build(&mut self, build: &KeyTuple) {
        let Some(held) = self.held.as_ref() else {
            return;
        };
        held.possible_matches_into(&build.components, &mut self.hits);
        for &i in &self.hits {
            if let Some(rejected) = self.rejected.get_mut(i) {
                *rejected = true;
            }
        }
    }

    /// Whether probe number `index` was rejected.
    pub(super) fn is_rejected(&self, index: usize) -> bool {
        self.rejected.get(index).copied().unwrap_or(false)
    }
}

#[cfg(test)]
#[path = "null_aware_tuple_tests.rs"]
mod tests;
