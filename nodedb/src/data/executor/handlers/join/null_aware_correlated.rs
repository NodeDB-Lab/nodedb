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
mod tests {
    use nodedb_types::Value;

    use super::super::hash::HashIndex;
    use super::*;

    fn row(fields: &[(&str, Value)]) -> (String, Vec<u8>) {
        let object = Value::Object(
            fields
                .iter()
                .map(|(key, value)| ((*key).to_owned(), value.clone()))
                .collect(),
        );
        (
            String::new(),
            zerompk::to_msgpack_vec(&object).expect("row"),
        )
    }

    fn text(s: &str) -> Value {
        Value::String(s.into())
    }

    /// Rows kept by `NOT IN` of each outer `(id, name)` against its group of
    /// `(user_id, tag)` rows.
    fn kept(outer: &[(String, Vec<u8>)], side: &[(String, Vec<u8>)]) -> usize {
        let index = HashIndex::build(side, &[]).expect("build");
        let deadline = crate::data::executor::deadline::DeadlineCheck::none();
        probe_null_aware_correlated(
            &ProbeParams {
                probe_docs: outer,
                index: &index,
                index_docs: side,
                probe_keys: &["id", "name"],
                join_type: nodedb_physical::physical_plan::ANTI_NULL_AWARE_CORRELATED_JOIN,
                limit: usize::MAX,
                probe_collection: "u",
                index_collection: "",
                join_filters: None,
                emit_unmatched_right: false,
                output_budget: None,
                deadline: &deadline,
            },
            &["user_id", "tag"],
        )
        .expect("probe")
        .len()
    }

    /// Each NULL rule applies within the outer row's own group.
    #[test]
    fn null_rules_apply_per_group() {
        let side = vec![
            row(&[("user_id", text("u1")), ("tag", text("gold"))]),
            row(&[("user_id", text("u2")), ("tag", text("silver"))]),
            // A NULL correlation column belongs to no group.
            row(&[("user_id", Value::Null), ("tag", text("ann"))]),
            row(&[("user_id", text("u2")), ("tag", Value::Null)]),
        ];
        let user = |id: Value, name: Value| row(&[("id", id), ("name", name)]);
        // u1's group lacks "ann": kept.
        assert_eq!(kept(&[user(text("u1"), text("ann"))], &side), 1);
        // u1's group holds "gold": dropped.
        assert_eq!(kept(&[user(text("u1"), text("gold"))], &side), 0);
        // u2's group holds a NULL: dropped.
        assert_eq!(kept(&[user(text("u2"), text("bob"))], &side), 0);
        // u3 has no group: kept, even with a NULL value.
        assert_eq!(kept(&[user(text("u3"), Value::Null)], &side), 1);
        // A NULL correlation column reads an empty group: kept.
        assert_eq!(kept(&[user(Value::Null, text("ann"))], &side), 1);
        // A NULL value against a non-empty group: dropped.
        assert_eq!(kept(&[user(text("u1"), Value::Null)], &side), 0);
    }
}
