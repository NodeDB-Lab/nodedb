use super::*;

fn tuple(a: Value, b: Value) -> KeyTuple {
    let row = zerompk::to_msgpack_vec(&Value::Object(
        [("a".to_owned(), a), ("b".to_owned(), b)]
            .into_iter()
            .collect(),
    ))
    .expect("row");
    KeyTuple::of_row(&row, &["a", "b"]).expect("tuple")
}

fn rejects(probe: KeyTuple, build: Vec<KeyTuple>) -> bool {
    let mut index = PossibleMatchIndex::default();
    for b in build {
        index.insert(b).expect("insert");
    }
    index.possibly_matches(&probe)
}

use Value::{Integer as I, Null};

/// The four composite cases of SQL row comparison.
#[test]
fn possible_matches_follow_sql_row_comparison() {
    assert!(
        !rejects(tuple(I(1), I(1)), vec![tuple(I(2), Null)]),
        "(1,1) kept"
    );
    assert!(
        rejects(tuple(I(1), I(1)), vec![tuple(I(1), Null)]),
        "(1,1) dropped"
    );
    assert!(
        !rejects(tuple(I(1), Null), vec![tuple(I(2), I(2))]),
        "(1,NULL) kept"
    );
    assert!(
        rejects(tuple(I(1), Null), vec![tuple(I(1), I(2))]),
        "(1,NULL) dropped"
    );
    assert!(
        rejects(tuple(I(1), I(1)), vec![tuple(I(1), I(1))]),
        "exact match"
    );
    assert!(
        rejects(tuple(I(3), I(4)), vec![tuple(Null, Null)]),
        "all-NULL build"
    );
    assert!(!rejects(tuple(I(3), I(4)), vec![tuple(I(3), I(5))]));
}

/// Held NULL-bearing probes are rejected by a streamed build tuple on the
/// same terms.
#[test]
fn pending_probes_match_streamed_build_tuples() {
    let mut pending = PendingNullProbes::default();
    pending.hold(0, &tuple(I(1), Null)).expect("hold");
    pending.hold(1, &tuple(I(9), Null)).expect("hold");
    pending.hold(2, &tuple(Null, Null)).expect("hold");
    pending.check_build(&tuple(I(1), I(2)));
    assert!(pending.is_rejected(0));
    assert!(!pending.is_rejected(1));
    assert!(
        pending.is_rejected(2),
        "an all-NULL probe meets any build row"
    );
}
