// SPDX-License-Identifier: BUSL-1.1

use super::*;

fn entry(id: i64, version: Option<i64>, new_id: Option<i64>) -> ResolvedUpdateEntry {
    (
        Value::Integer(id),
        vec![Value::Integer(new_id.unwrap_or(id))],
        version,
        new_id.map(Value::Integer),
    )
}

/// Rejects a surrogate laid on the row that stays. Mutation: zip `bound` with
/// all rows in `align_surrogates`.
#[test]
fn each_moved_row_takes_its_surrogate_and_the_others_take_none() {
    let split = split_entries(
        "items",
        vec![
            entry(1, Some(10), Some(5)),
            entry(2, Some(20), None),
            entry(3, Some(30), Some(6)),
        ],
    )
    .expect("split");
    assert_eq!(split.expected_versions, vec![10, 20, 30]);
    assert_eq!(
        split.new_identities,
        vec![Some("5".to_string()), None, Some("6".to_string())]
    );

    let bound = vec![Surrogate::new(105), Surrogate::new(106)];
    assert_eq!(
        align_surrogates("items", &split.new_identities, bound).expect("align"),
        vec![Some(Surrogate::new(105)), None, Some(Surrogate::new(106))]
    );
}

/// Rejects a write that leaves a moved row unbound. Mutation: drop the length
/// test in `align_surrogates`.
#[test]
fn a_binding_that_misses_a_moved_row_is_refused() {
    let identities = vec![Some("5".to_string()), Some("6".to_string())];
    let refused = align_surrogates("items", &identities, vec![Surrogate::new(105)]);
    assert!(matches!(refused, Err(crate::Error::Internal { .. })));
}

/// Rejects a write that holds versions for some rows only. Mutation: drop the
/// length test in `split_entries`.
#[test]
fn entries_with_versions_on_some_rows_are_refused() {
    let refused = split_entries(
        "items",
        vec![entry(1, Some(10), None), entry(2, None, None)],
    );
    assert!(matches!(refused, Err(crate::Error::Internal { .. })));

    let block = split_entries("items", vec![entry(1, None, None), entry(2, None, None)])
        .expect("a block resolve reports no version");
    assert!(block.expected_versions.is_empty());
}

/// Rejects an identity INSERT does not bind, under which the moved row and a
/// later INSERT of the key take two surrogates. Mutation: join the parts with
/// a comma.
#[test]
fn a_composite_key_binds_the_identity_insert_binds() {
    let key = Value::Array(vec![Value::String("eu".into()), Value::Integer(12)]);
    assert_eq!(
        new_key_identity("items", &key).expect("identity"),
        composite_identity(&["eu".to_string(), "12".to_string()])
    );
    assert!(matches!(
        new_key_identity("items", &Value::Null),
        Err(crate::Error::RejectedConstraint { .. })
    ));
}
