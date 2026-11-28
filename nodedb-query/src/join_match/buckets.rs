// SPDX-License-Identifier: Apache-2.0

//! An equality join's build side: rows filed by bucket key, each match
//! confirmed with [`nodedb_types::Value::sql_order`].

use std::collections::HashMap;

use nodedb_types::Value;

use super::keys::{JoinKey, KeyScratch, for_each_row_key, join_row_keys, join_values_match};

/// Build rows filed under every bucket key of their key values.
#[derive(Debug, Default)]
pub struct JoinBuckets {
    buckets: HashMap<JoinKey, Vec<usize>>,
    /// Each filed row's id and key values, by filing position.
    rows: Vec<(usize, Vec<Value>)>,
}

/// Buffers [`JoinBuckets::matches_into`] reuses across probes.
#[derive(Debug, Default)]
pub struct MatchScratch {
    keys: KeyScratch,
    positions: Vec<usize>,
    /// The ids the last probe matched.
    pub hits: Vec<usize>,
}

/// Buffers a probe loop reuses across rows: the key values read from a row,
/// and the match buffers.
#[derive(Debug, Default)]
pub struct ProbeScratch {
    pub values: Vec<Value>,
    pub matching: MatchScratch,
}

impl JoinBuckets {
    /// File the row `id` with key values `values`. `false` when the row has
    /// no bucket key: a NULL or equal-nothing component, so it matches no
    /// row.
    pub fn insert(&mut self, id: usize, values: Vec<Value>) -> bool {
        let keys = join_row_keys(&values);
        if keys.is_empty() {
            return false;
        }
        let position = self.rows.len();
        self.rows.push((id, values));
        for key in keys {
            self.buckets.entry(key).or_default().push(position);
        }
        true
    }

    /// Find the ids of the filed rows whose key values match `probe`, once
    /// each, in filing order, and leave them in `scratch.hits`. A probe with
    /// a NULL component matches none.
    pub fn matches_into(&self, probe: &[Value], scratch: &mut MatchScratch) {
        let MatchScratch {
            keys,
            positions,
            hits,
        } = scratch;
        positions.clear();
        hits.clear();
        for_each_row_key(probe, keys, |key| {
            if let Some(found) = self.buckets.get(key) {
                positions.extend_from_slice(found);
            }
        });
        positions.sort_unstable();
        positions.dedup();
        hits.extend(
            positions
                .iter()
                .filter_map(|&position| self.rows.get(position))
                .filter(|(_, values)| join_values_match(values, probe))
                .map(|(id, _)| *id),
        );
    }

    /// The number of filed rows.
    pub fn len(&self) -> usize {
        self.rows.len()
    }

    /// Whether no row is filed.
    pub fn is_empty(&self) -> bool {
        self.rows.is_empty()
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn matched(buckets: &JoinBuckets, probe: &[Value]) -> Vec<usize> {
        let mut scratch = MatchScratch::default();
        buckets.matches_into(probe, &mut scratch);
        scratch.hits
    }

    fn text(s: &str) -> Value {
        Value::String(s.into())
    }

    /// Each probe matches the rows `sql_order` reports equal, once each.
    #[test]
    fn a_probe_matches_by_sql_order() {
        let mut buckets = JoinBuckets::default();
        for (id, value) in [
            text("5"),
            Value::Integer(5),
            Value::Float(5.0),
            text("5.0"),
            text("abc"),
            Value::Null,
        ]
        .into_iter()
        .enumerate()
        {
            buckets.insert(id, vec![value]);
        }
        assert_eq!(buckets.len(), 5);
        assert_eq!(matched(&buckets, &[Value::Integer(5)]), vec![0, 1, 2, 3]);
        assert_eq!(matched(&buckets, &[text("5")]), vec![0, 1, 2]);
        assert_eq!(matched(&buckets, &[text("5.0")]), vec![1, 2, 3]);
        assert_eq!(matched(&buckets, &[text("abc")]), vec![4]);
        assert!(matched(&buckets, &[Value::Null]).is_empty());
        assert!(matched(&buckets, &[Value::Bool(true)]).is_empty());
    }
}
