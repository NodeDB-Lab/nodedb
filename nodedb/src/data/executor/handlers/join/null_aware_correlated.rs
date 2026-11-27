// SPDX-License-Identifier: BUSL-1.1

//! Correlated `NOT IN` probe: `x NOT IN (SELECT v ... WHERE inner = outer)`.
//!
//! The last join key is the value key. Every other key is a correlation
//! key, and each correlation identity names one group of build rows. The
//! NULL rules of `NOT IN` apply within the group an outer row reads:
//! - A build row with a NULL correlation column belongs to no group.
//! - An outer row with a NULL correlation column reads an empty group, so
//!   it is kept.
//! - An outer row whose group is empty is kept.
//! - Otherwise a NULL outer value, a NULL value in the group, or the outer
//!   value found in the group drops the row. Any other row is kept.

use std::collections::{HashMap, HashSet};

use nodedb_query::EvalError;
use nodedb_query::msgpack_scan::join_match_identity;

use super::hash::ProbeParams;
use super::merge_join_docs_binary;

/// Probe `p.probe_docs` against `p.index_docs` as a correlated `NOT IN`.
///
/// `build_keys` are the build-side key columns, value key last, in the
/// order of `p.probe_keys`. The index in `p` is not read: the groups here
/// are built from the build rows directly.
pub(super) fn probe_null_aware_correlated(
    p: &ProbeParams<'_>,
    build_keys: &[&str],
) -> Result<Vec<Vec<u8>>, EvalError> {
    let groups = CorrelatedNotIn::build(p.index_docs, build_keys)?;
    let mut results = Vec::new();
    for (_, row) in p.probe_docs {
        if !p.has_room(&results) {
            break;
        }
        if groups.keeps(row, p.probe_keys)? {
            p.emit(
                &mut results,
                merge_join_docs_binary(row, None, p.probe_collection, "")?,
            );
        }
    }
    Ok(results)
}

/// What `NOT IN` reads of one group of build rows.
#[derive(Default)]
struct GroupFacts {
    /// Whether any row of the group has a NULL value.
    has_null: bool,
    /// The identity of every non-NULL value in the group.
    values: HashSet<String>,
}

/// The `NOT IN` facts of every group of a correlated build side, keyed by
/// correlation identity. The hash join and the LATERAL ON test share it.
pub(super) struct CorrelatedNotIn {
    groups: HashMap<String, GroupFacts>,
}

impl CorrelatedNotIn {
    /// The groups of `docs` by `build_keys`: correlation keys, value key
    /// last.
    pub(super) fn build(
        docs: &[(String, Vec<u8>)],
        build_keys: &[&str],
    ) -> Result<Self, EvalError> {
        let (value_key, corr_keys) = split_value_key(build_keys)?;
        let mut groups: HashMap<String, GroupFacts> = HashMap::new();
        for (_, row) in docs {
            let Some(corr) = join_match_identity(row, corr_keys)? else {
                continue;
            };
            let facts = groups.entry(corr).or_default();
            match join_match_identity(row, &[value_key])? {
                Some(value) => {
                    facts.values.insert(value);
                }
                None => facts.has_null = true,
            }
        }
        Ok(Self { groups })
    }

    /// Whether `NOT IN` holds for the probe row `row`. `probe_keys` are its
    /// correlation keys, value key last, in the order of the build keys.
    pub(super) fn keeps(&self, row: &[u8], probe_keys: &[&str]) -> Result<bool, EvalError> {
        let (value_key, corr_keys) = split_value_key(probe_keys)?;
        let Some(corr) = join_match_identity(row, corr_keys)? else {
            return Ok(true);
        };
        let Some(group) = self.groups.get(&corr) else {
            return Ok(true);
        };
        let Some(value) = join_match_identity(row, &[value_key])? else {
            return Ok(false);
        };
        Ok(!group.has_null && !group.values.contains(&value))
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
