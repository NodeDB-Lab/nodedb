use nodedb_types::Value;

use super::*;

fn row(value: Value) -> Vec<u8> {
    zerompk::to_msgpack_vec(&Value::Object(
        [("k".to_owned(), value)].into_iter().collect(),
    ))
    .expect("row")
}

fn pair(a: Value, b: Value) -> Vec<u8> {
    zerompk::to_msgpack_vec(&Value::Object(
        [("a".to_owned(), a), ("b".to_owned(), b)]
            .into_iter()
            .collect(),
    ))
    .expect("row")
}

#[test]
fn facts_follow_not_in_rules() {
    let keys = ["k".to_owned()];
    let mut empty = NullAwareFacts::default();
    assert!(!empty.rejects_every_probe(&keys));
    assert!(empty.admits_probe(&row(Value::Null), &keys).expect("probe"));

    let mut plain = NullAwareFacts::default();
    assert!(
        plain
            .record_build(&row(Value::Integer(1)), &keys)
            .expect("build")
    );
    assert!(
        plain
            .admits_probe(&row(Value::Integer(2)), &keys)
            .expect("probe")
    );
    assert!(!plain.admits_probe(&row(Value::Null), &keys).expect("probe"));

    assert!(!plain.record_build(&row(Value::Null), &keys).expect("build"));
    assert!(plain.rejects_every_probe(&keys));
    assert!(
        !plain
            .admits_probe(&row(Value::Integer(2)), &keys)
            .expect("probe")
    );
}

/// A probe that can meet an incomparable build value in another
/// partition is held, and the finish rejects it.
#[test]
fn an_incomparable_build_value_rejects_at_the_finish() {
    let keys = ["k".to_owned()];
    let mut facts = NullAwareFacts::default();
    assert!(
        facts
            .record_build(&row(Value::Bool(true)), &keys)
            .expect("build")
    );
    assert!(
        facts
            .record_build(&row(Value::Integer(7)), &keys)
            .expect("build")
    );
    assert!(facts.admits_probe(&row(Value::Bool(false)), &keys).is_ok());
    assert!(
        !facts
            .admits_probe(&row(Value::Integer(5)), &keys)
            .expect("probe")
    );
    assert!(facts.holds_probes());
    facts
        .check_build_row(&row(Value::Bool(true)), &keys)
        .expect("check");
    facts
        .check_build_row(&row(Value::Integer(7)), &keys)
        .expect("check");
    assert!(
        facts.surviving_probes().is_empty(),
        "5 NOT IN (true, 7) is unknown"
    );
}

/// A composite key holds NULL-bearing probe rows for the finish and
/// rejects them only on a possible row match.
#[test]
fn composite_facts_compare_row_wise() {
    use Value::{Integer as I, Null};
    let keys = ["a".to_owned(), "b".to_owned()];
    let mut facts = NullAwareFacts::default();
    assert!(!facts.record_build(&pair(I(2), Null), &keys).expect("build"));
    assert!(facts.record_build(&pair(I(5), I(6)), &keys).expect("build"));
    assert!(!facts.rejects_every_probe(&keys));
    // (1,1) vs (2,NULL): FALSE, so the row goes on to its partition.
    assert!(facts.admits_probe(&pair(I(1), I(1)), &keys).expect("probe"));
    // (2,7) vs (2,NULL): UNKNOWN, so the row is dropped.
    assert!(!facts.admits_probe(&pair(I(2), I(7)), &keys).expect("probe"));
    // NULL-bearing probes are held; (5,NULL) meets build row (5,6).
    assert!(!facts.admits_probe(&pair(I(5), Null), &keys).expect("probe"));
    assert!(!facts.admits_probe(&pair(I(9), Null), &keys).expect("probe"));
    assert!(facts.holds_probes());
    facts
        .check_build_row(&pair(I(5), I(6)), &keys)
        .expect("check");
    assert_eq!(facts.surviving_probes(), vec![pair(I(9), Null)]);
}
