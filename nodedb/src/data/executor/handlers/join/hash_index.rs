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
mod tests {
    use nodedb_types::Value;

    use super::*;

    fn row(fields: &[(&str, Value)]) -> Value {
        Value::Object(
            fields
                .iter()
                .map(|(key, value)| ((*key).to_owned(), value.clone()))
                .collect(),
        )
    }

    fn native(fields: &[(&str, Value)]) -> Vec<u8> {
        zerompk::to_msgpack_vec(&row(fields)).expect("native row")
    }

    fn plain(fields: &[(&str, Value)]) -> Vec<u8> {
        nodedb_types::value_to_msgpack(&row(fields)).expect("plain row")
    }

    /// A plain build row and a native probe row with equivalent keys match,
    /// in both orientations, and a distinct value does not.
    #[test]
    fn plain_and_native_rows_with_equal_keys_match() {
        for value in [
            Value::Integer(9_007_199_254_740_993),
            Value::String("k1".into()),
            Value::Array(vec![Value::Integer(4), Value::String("text".into())]),
        ] {
            let fields = [("k", value.clone()), ("side", Value::Integer(1))];
            for (build, probe) in [
                (plain(&fields), native(&fields)),
                (native(&fields), plain(&fields)),
            ] {
                let build_docs = vec![(String::new(), build)];
                let index = HashIndex::build(&build_docs, &["k"]).expect("build");
                assert_eq!(
                    index.probe(&probe, &["k"], &build_docs).expect("probe"),
                    vec![0],
                    "{value:?}"
                );
            }
        }
        // Text that reads as the number matches it, as a WHERE `=` does.
        let build_docs = vec![(String::new(), plain(&[("k", Value::Integer(1))]))];
        let index = HashIndex::build(&build_docs, &["k"]).expect("build");
        let other = native(&[("k", Value::String("1".into()))]);
        assert_eq!(
            index.probe(&other, &["k"], &build_docs).expect("probe"),
            vec![0]
        );
        let unequal = native(&[("k", Value::String("x".into()))]);
        assert!(
            index
                .probe(&unequal, &["k"], &build_docs)
                .expect("probe")
                .is_empty()
        );
    }

    /// Native rows key by their typed values, never by the tagged array that
    /// encodes them, and composite keys match field by field.
    #[test]
    fn native_composite_keys_read_typed_values() {
        let decimal = Value::Decimal("123456789.123456789".parse().expect("decimal"));
        let build_docs = vec![
            (
                String::new(),
                native(&[("a", decimal.clone()), ("b", Value::Integer(2))]),
            ),
            (
                String::new(),
                native(&[("a", decimal.clone()), ("b", Value::Integer(3))]),
            ),
        ];
        let index = HashIndex::build(&build_docs, &["a", "b"]).expect("build");
        let probe = native(&[("x.a", decimal), ("x.b", Value::Integer(3))]);
        assert_eq!(
            index
                .probe(&probe, &["x.a", "x.b"], &build_docs)
                .expect("probe"),
            vec![1]
        );
    }

    /// Numbers match as a WHERE `=` compares them: across types by value,
    /// `-0.0` with `0.0`, and a float with the decimal that rounds to it.
    /// PostgreSQL casts `numeric` to `float8` for `float8 = numeric`, so
    /// `Float(0.1)` matches `Decimal(0.1)`.
    #[test]
    fn cross_type_numbers_match_as_where_compares_them() {
        let build = vec![
            (
                String::new(),
                native(&[("k", Value::Decimal("5.00".parse().expect("d")))]),
            ),
            (String::new(), native(&[("k", Value::Float(0.0))])),
            (
                String::new(),
                native(&[("k", Value::Decimal("0.1".parse().expect("d")))]),
            ),
        ];
        let index = HashIndex::build(&build, &["k"]).expect("build");
        let probe = |value: Value| {
            index
                .probe(&native(&[("k", value)]), &["k"], &build)
                .expect("probe")
        };
        assert_eq!(probe(Value::Integer(5)), vec![0]);
        assert_eq!(probe(Value::Float(5.0)), vec![0]);
        assert_eq!(probe(Value::Float(-0.0)), vec![1]);
        assert_eq!(probe(Value::Float(0.1)), vec![2]);
        assert!(probe(Value::Float(0.2)).is_empty());
        assert_eq!(probe(Value::Decimal("0.10".parse().expect("d"))), vec![2]);
    }

    #[test]
    fn malformed_rows_return_errors() {
        let bad = vec![(String::new(), vec![0x92, 7, 0x81, 0xa1, b'k'])];
        assert!(HashIndex::build(&bad, &["k"]).is_err());
        let good = vec![(String::new(), plain(&[("k", Value::Integer(1))]))];
        let index = HashIndex::build(&good, &["k"]).expect("build");
        assert!(index.probe(&bad[0].1, &["k"], &good).is_err());
    }
}
