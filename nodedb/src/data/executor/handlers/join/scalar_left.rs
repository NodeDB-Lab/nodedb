// SPDX-License-Identifier: BUSL-1.1

//! Scalar left join probe: attach a correlated scalar subquery's value to
//! each outer row.
//!
//! The build side holds one row per correlation key at most. Each probe row
//! counts its key matches before any residual predicate runs. Two or more
//! matches fail the query with SQLSTATE `21000`. No match attaches NULL, and
//! one match attaches that row. Every probe row is counted, even after the
//! output reaches its row limit, so the verdict never depends on where the
//! probe stops.

use nodedb_query::EvalError;
use nodedb_query::join_match::ProbeScratch;

use super::hash::{ProbeParams, residual_admits};
use super::hash_index::HashIndex;
use super::merge_join_docs_binary;
use crate::bridge::envelope::ErrorCode;

/// The detail of SQLSTATE `21000` for a scalar subquery of several rows.
pub(super) const TOO_MANY_SCALAR_ROWS: &str =
    "more than one row returned by a subquery used as an expression";

/// Why a join probe produced no rows.
#[derive(Debug)]
pub(super) enum JoinProbeFault {
    /// A row or a residual predicate failed to evaluate.
    Eval(EvalError),
    /// A probe row matched two or more rows of a scalar side.
    TooManyScalarRows,
    /// The statement's execution deadline passed while probing.
    DeadlineExceeded,
}

impl From<EvalError> for JoinProbeFault {
    fn from(error: EvalError) -> Self {
        Self::Eval(error)
    }
}

impl From<JoinProbeFault> for ErrorCode {
    fn from(fault: JoinProbeFault) -> Self {
        match fault {
            JoinProbeFault::Eval(error) => ErrorCode::from(error),
            JoinProbeFault::TooManyScalarRows => ErrorCode::CardinalityViolation {
                detail: TOO_MANY_SCALAR_ROWS.into(),
            },
            JoinProbeFault::DeadlineExceeded => ErrorCode::DeadlineExceeded,
        }
    }
}

impl From<JoinProbeFault> for crate::Error {
    fn from(fault: JoinProbeFault) -> Self {
        match fault {
            JoinProbeFault::Eval(error) => crate::Error::from(error),
            JoinProbeFault::TooManyScalarRows => crate::Error::CardinalityViolation {
                detail: TOO_MANY_SCALAR_ROWS.into(),
            },
            JoinProbeFault::DeadlineExceeded => {
                crate::Error::DataPlane(ErrorCode::DeadlineExceeded)
            }
        }
    }
}

/// The one row of `docs` that `index` matches to `row` by `probe_keys`.
/// `None` for no match, a NULL key included. Two or more matches are
/// [`JoinProbeFault::TooManyScalarRows`].
pub(super) fn scalar_match<'d>(
    index: &HashIndex,
    row: &[u8],
    probe_keys: &[&str],
    docs: &'d [(String, Vec<u8>)],
    scratch: &mut ProbeScratch,
) -> Result<Option<&'d [u8]>, JoinProbeFault> {
    index.probe_row(row, probe_keys, docs, scratch)?;
    match scratch.matching.hits.as_slice() {
        [] => Ok(None),
        [only] => Ok(Some(docs[*only].1.as_slice())),
        [_, _, ..] => Err(JoinProbeFault::TooManyScalarRows),
    }
}

/// Probe `p.index` as a scalar left join and return the joined rows.
pub(super) fn probe_scalar_left(p: &ProbeParams<'_>) -> Result<Vec<Vec<u8>>, JoinProbeFault> {
    let mut results = Vec::new();
    let mut scratch = ProbeScratch::default();
    for (_, value) in p.probe_docs {
        if p.deadline.expired() {
            return Err(JoinProbeFault::DeadlineExceeded);
        }
        let matched = scalar_match(p.index, value, p.probe_keys, p.index_docs, &mut scratch)?;
        if !p.has_room(&results) {
            continue;
        }
        let merged =
            merge_join_docs_binary(value, matched, p.probe_collection, p.index_collection)?;
        if residual_admits(p.join_filters.as_ref(), &merged)? {
            p.emit(&mut results, merged);
        }
    }
    Ok(results)
}

#[cfg(test)]
mod tests {
    use nodedb_types::Value;

    use super::super::hash::HashIndex;
    use super::*;

    fn row(fields: &[(&str, Value)]) -> Vec<u8> {
        let object = Value::Object(
            fields
                .iter()
                .map(|(key, value)| ((*key).to_owned(), value.clone()))
                .collect(),
        );
        zerompk::to_msgpack_vec(&object).expect("row")
    }

    fn probe(
        outer: &[(String, Vec<u8>)],
        side: &[(String, Vec<u8>)],
        limit: usize,
    ) -> Result<Vec<Vec<u8>>, JoinProbeFault> {
        let index = HashIndex::build(side, &["c"]).expect("build");
        let deadline = crate::data::executor::deadline::DeadlineCheck::none();
        probe_scalar_left(&ProbeParams {
            probe_docs: outer,
            index: &index,
            index_docs: side,
            probe_keys: &["k"],
            join_type: nodedb_physical::physical_plan::SCALAR_LEFT_JOIN,
            limit,
            probe_collection: "u",
            index_collection: "q",
            join_filters: None,
            emit_unmatched_right: false,
            output_budget: None,
            deadline: &deadline,
        })
    }

    fn keyed(key: &str) -> (String, Vec<u8>) {
        (String::new(), row(&[("k", Value::String(key.into()))]))
    }

    fn value(key: &str, v: i64) -> (String, Vec<u8>) {
        (
            String::new(),
            row(&[("c", Value::String(key.into())), ("v", Value::Integer(v))]),
        )
    }

    /// One match attaches its row, no match attaches NULL, and a NULL key
    /// matches nothing. Every outer row is kept.
    #[test]
    fn each_outer_row_keeps_its_one_value_or_null() {
        let outer = vec![
            keyed("a"),
            keyed("b"),
            (String::new(), row(&[("k", Value::Null)])),
        ];
        let side = vec![value("a", 1)];
        let rows = probe(&outer, &side, usize::MAX).expect("probe");
        assert_eq!(rows.len(), 3);
    }

    /// Two values for one outer row's key is a cardinality error, even past
    /// the row limit.
    #[test]
    fn two_values_for_one_key_fail_even_past_the_limit() {
        let outer = vec![keyed("b"), keyed("a")];
        let side = vec![value("a", 1), value("a", 2), value("b", 3)];
        assert!(matches!(
            probe(&outer, &side, 1),
            Err(JoinProbeFault::TooManyScalarRows)
        ));
        // Two values on a key no outer row reads are no error.
        let rows = probe(&[keyed("b")], &side, usize::MAX).expect("probe");
        assert_eq!(rows.len(), 1);
    }
}
