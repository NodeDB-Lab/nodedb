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
