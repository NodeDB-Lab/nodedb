// SPDX-License-Identifier: BUSL-1.1

//! Correlated `NOT IN` probe: `x NOT IN (SELECT v ... WHERE inner = outer)`.
//!
//! The last join key is the value key. Every other key is a correlation
//! key. The build rows group by correlation identity. An outer row reads
//! every group whose correlation values match its own under the join match
//! rule (see [`nodedb_query::join_match`]), and the `NOT IN` rules apply
//! over the values those groups hold:
//! - A build row with a NULL correlation column belongs to no group.
//! - An outer row with a NULL correlation column reads no group, so it is
//!   kept.
//! - An outer row that reads no group is kept.
//! - Otherwise a NULL outer value, a NULL value in a group, the outer value
//!   found in a group, or a group value incomparable with the outer value
//!   drops the row. Any other row is kept.

use std::collections::HashMap;

use nodedb_query::EvalError;
use nodedb_query::join_match::{JoinBuckets, NotInIndex, ProbeScratch};
use nodedb_query::msgpack_scan::{join_key_values_into, join_values_identity};
use nodedb_types::Value;

use super::hash::ProbeParams;
use super::merge_join_docs_binary;
use super::scalar_left::JoinProbeFault;

/// Probe `p.probe_docs` against `p.index_docs` as a correlated `NOT IN`.
///
/// `build_keys` are the build-side key columns, value key last, in the
/// order of `p.probe_keys`. The index in `p` is not read: the groups here
/// are built from the build rows directly.
pub(super) fn probe_null_aware_correlated(
    p: &ProbeParams<'_>,
    build_keys: &[&str],
) -> Result<Vec<Vec<u8>>, JoinProbeFault> {
    let groups = CorrelatedNotIn::build(p.index_docs, build_keys)?;
    let mut results = Vec::new();
    let mut scratch = ProbeScratch::default();
    for (_, row) in p.probe_docs {
        if p.deadline.expired() {
            return Err(JoinProbeFault::DeadlineExceeded);
        }
        if !p.has_room(&results) {
            break;
        }
        if groups.keeps(row, p.probe_keys, &mut scratch)? {
            p.emit(
                &mut results,
                merge_join_docs_binary(row, None, p.probe_collection, "")?,
            );
        }
    }
    Ok(results)
}

/// The `NOT IN` values of every group of a correlated build side. The hash
/// join and the LATERAL ON test share it.
pub(super) struct CorrelatedNotIn {
    /// Each group's correlation values, filed by bucket key.
    by_correlation: JoinBuckets,
    /// Each group's values, by group number.
    groups: Vec<NotInIndex>,
}

impl CorrelatedNotIn {
    /// The groups of `docs` by `build_keys`: correlation keys, value key
    /// last.
    pub(super) fn build(
        docs: &[(String, Vec<u8>)],
        build_keys: &[&str],
    ) -> Result<Self, EvalError> {
        split_value_key(build_keys)?;
        let mut by_identity: HashMap<String, usize> = HashMap::new();
        let mut by_correlation = JoinBuckets::default();
        let mut groups: Vec<NotInIndex> = Vec::new();
        // Each row decodes once: the correlation values, then the value.
        let mut row_values: Vec<Value> = Vec::with_capacity(build_keys.len());
        for (row_number, (_, row)) in docs.iter().enumerate() {
            join_key_values_into(row, build_keys, &mut row_values)?;
            let Some(value) = row_values.pop() else {
                continue;
            };
            let corr = row_values.as_slice();
            if corr
                .iter()
                .any(|component| matches!(component, Value::Null))
            {
                continue;
            }
            let identity = join_values_identity(corr)?;
            let group = match by_identity.get(&identity) {
                Some(&group) => group,
                None => {
                    let group = groups.len();
                    groups.push(NotInIndex::new(1)?);
                    by_correlation.insert(group, corr.to_vec());
                    by_identity.insert(identity, group);
                    group
                }
            };
            if let Some(values) = groups.get_mut(group) {
                values.insert(row_number, vec![value]);
            }
        }
        Ok(Self {
            by_correlation,
            groups,
        })
    }

    /// Whether `NOT IN` holds for the probe row `row`. `probe_keys` are its
    /// correlation keys, value key last, in the order of the build keys.
    pub(super) fn keeps(
        &self,
        row: &[u8],
        probe_keys: &[&str],
        scratch: &mut ProbeScratch,
    ) -> Result<bool, EvalError> {
        split_value_key(probe_keys)?;
        let ProbeScratch { values, matching } = scratch;
        join_key_values_into(row, probe_keys, values)?;
        let Some(value) = values.pop() else {
            return Ok(true);
        };
        self.by_correlation.matches_into(values, matching);
        Ok(matching
            .hits
            .iter()
            .filter_map(|&group| self.groups.get(group))
            .all(|values| !values.possibly_matches(std::slice::from_ref(&value))))
    }
}

/// The value key, last, and the correlation keys before it.
fn split_value_key<'k>(keys: &'k [&'k str]) -> Result<(&'k str, &'k [&'k str]), EvalError> {
    match keys.split_last() {
        Some((value, corr)) => Ok((value, corr)),
        None => Err(EvalError::ArgumentValue {
            function: "join",
            position: 1,
            reason: "a correlated NOT IN join carries no value key".into(),
        }),
    }
}

#[cfg(test)]
#[path = "null_aware_correlated_tests.rs"]
mod tests;
