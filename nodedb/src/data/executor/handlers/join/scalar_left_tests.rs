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
