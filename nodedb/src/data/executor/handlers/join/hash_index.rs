// SPDX-License-Identifier: BUSL-1.1

//! Hash join build index: bucket keys to build row indices.

use std::cell::RefCell;

use nodedb_query::EvalError;
use nodedb_query::join_match::{JoinBuckets, NotInIndex, ProbeScratch};
use nodedb_query::msgpack_scan::{join_key_values, join_key_values_into};
use nodedb_types::Value;

/// Build side of hash join, under the join match rule of
/// [`nodedb_query::join_match`].
///
/// Each build row files under every bucket key of its key values, read
/// through the row's object format. A probe reads every bucket key of its
/// own, and each candidate is confirmed with `Value::sql_order`: a pair
/// matches when every key column pair orders `Equal`. So `'5'` matches `5`
/// and `5.0`, and `'5'` does not match `'5.0'`. A row with a NULL or
/// missing key component is never filed and never matches.
pub(super) struct HashIndex {
    buckets: JoinBuckets,
    /// Build rows indexed or skipped, NULL keys included.
    pub(super) rows: usize,
    /// Whether any build row has a NULL or missing key component.
    has_null_key: bool,
    /// The build key columns, for a `NOT IN`'s row comparison.
    keys: Vec<String>,
    /// Every build tuple for `NOT IN`, built on the first `NOT IN` probe.
    /// `None` until then and for every other join.
    not_in: RefCell<Option<NotInIndex>>,
}

impl HashIndex {
    /// Index `docs` by `keys`. A row that is not a decodable object is an
    /// error. With no keys the index holds nothing: [`HashIndex::probe`]
    /// then answers every build row.
    pub(super) fn build(docs: &[(String, Vec<u8>)], keys: &[&str]) -> Result<Self, EvalError> {
        let mut index = Self {
            buckets: JoinBuckets::default(),
            rows: docs.len(),
            has_null_key: false,
            keys: keys.iter().map(|key| (*key).to_owned()).collect(),
            not_in: RefCell::new(None),
        };
        if keys.is_empty() {
            return Ok(index);
        }
        for (i, (_, value)) in docs.iter().enumerate() {
            let values = join_key_values(value, keys)?;
            if values.iter().any(|value| matches!(value, Value::Null)) {
                index.has_null_key = true;
                continue;
            }
            index.buckets.insert(i, values);
        }
        Ok(index)
    }

    /// Find all build doc indices whose key values match the probe key.
    /// A probe row with a NULL or missing key component matches none.
    ///
    /// A join with no equi-key at all (`ON a.x > b.y`, or a cross join) has
    /// nothing to hash on: every build row is a candidate, and the residual ON
    /// predicate decides which pairs survive. Treating "no keys requested" as
    /// "no key matched" would drop every pair and answer such a join with
    /// zero rows.
    #[cfg(test)]
    pub(super) fn probe(
        &self,
        probe_doc: &[u8],
        probe_keys: &[&str],
        build_docs: &[(String, Vec<u8>)],
    ) -> Result<Vec<usize>, EvalError> {
        let mut scratch = ProbeScratch::default();
        self.probe_row(probe_doc, probe_keys, build_docs, &mut scratch)?;
        Ok(scratch.matching.hits)
    }

    /// [`Self::probe`] into `scratch.matching.hits`, reusing the buffers of
    /// `scratch`. Returns whether the probe key has a NULL or missing
    /// component. Each matching build row is listed once, in build order.
    pub(super) fn probe_row(
        &self,
        probe_doc: &[u8],
        probe_keys: &[&str],
        build_docs: &[(String, Vec<u8>)],
        scratch: &mut ProbeScratch,
    ) -> Result<bool, EvalError> {
        let ProbeScratch { values, matching } = scratch;
        if probe_keys.is_empty() {
            matching.hits.clear();
            matching.hits.extend(0..build_docs.len());
            return Ok(false);
        }
        join_key_values_into(probe_doc, probe_keys, values)?;
        if values.iter().any(|value| matches!(value, Value::Null)) {
            matching.hits.clear();
            return Ok(true);
        }
        self.buckets.matches_into(values, matching);
        Ok(false)
    }

    /// Whether a null-aware anti join (`NOT IN`) over this build side
    /// admits no probe row at all: the build side is non-empty and holds a
    /// NULL key, so `x NOT IN (...)` is never true.
    ///
    /// Single-column keys only: a composite key compares row-wise, see
    /// [`Self::not_in_rejects`].
    pub(super) fn rejects_every_null_aware_probe(&self) -> bool {
        self.keys.len() == 1 && self.rows > 0 && self.has_null_key
    }

    /// Whether `NOT IN` rejects the probe row `probe_doc`: some build tuple
    /// possibly equals it under SQL row comparison, every component pair
    /// `Equal` or without an order. A NULL, and a pair of incomparable kinds
    /// such as `5` and `true`, has no order. An empty build side rejects
    /// none.
    ///
    /// The first call indexes every build tuple, one pass over
    /// `build_docs`. See [`nodedb_query::join_match::NotInIndex`] for the
    /// cost of each probe.
    pub(super) fn not_in_rejects(
        &self,
        probe_doc: &[u8],
        probe_keys: &[&str],
        build_docs: &[(String, Vec<u8>)],
        scratch: &mut ProbeScratch,
    ) -> Result<bool, EvalError> {
        if self.rows == 0 {
            return Ok(false);
        }
        let probe = &mut scratch.values;
        join_key_values_into(probe_doc, probe_keys, probe)?;
        let mut not_in = self.not_in.borrow_mut();
        if not_in.is_none() {
            let mut built = NotInIndex::new(self.keys.len())?;
            for (i, (_, value)) in build_docs.iter().enumerate() {
                built.insert(i, join_key_values(value, &self.keys)?);
            }
            *not_in = Some(built);
        }
        Ok(not_in
            .as_ref()
            .is_some_and(|index| index.possibly_matches(probe)))
    }
}

#[cfg(test)]
#[path = "hash_index_tests.rs"]
mod tests;
