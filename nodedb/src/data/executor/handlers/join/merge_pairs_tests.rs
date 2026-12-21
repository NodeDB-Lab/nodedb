use super::*;

fn native(value: Value) -> Vec<u8> {
    zerompk::to_msgpack_vec(&Value::Object(
        [("k".to_owned(), value)].into_iter().collect(),
    ))
    .expect("native row")
}

fn plain(value: Value) -> Vec<u8> {
    nodedb_types::value_to_msgpack(&Value::Object(
        [("k".to_owned(), value)].into_iter().collect(),
    ))
    .expect("plain row")
}

fn keys(rows: Vec<Vec<u8>>) -> Vec<MatchKey> {
    let docs: Vec<(String, Vec<u8>)> = rows.into_iter().map(|row| (String::new(), row)).collect();
    rows_match_keys(&docs, &["k"]).expect("keys")
}

fn spec(is_left: bool, is_right: bool) -> MergeSpec {
    MergeSpec {
        left_only: None,
        is_left,
        is_right,
        limit: usize::MAX,
        composite: None,
    }
}

fn pairs(left: &[MatchKey], right: &[MatchKey], spec: MergeSpec) -> Vec<Pair> {
    merge_pairs(left, right, spec).expect("pairs")
}

fn sorted(mut pairs: Vec<Pair>) -> Vec<Pair> {
    pairs.sort_by_key(|pair| format!("{pair:?}"));
    pairs
}

#[test]
fn plain_and_native_keys_pair() {
    for value in [
        Value::Integer(9_007_199_254_740_993),
        Value::String("key".into()),
        Value::Array(vec![Value::Integer(1), Value::Integer(2)]),
    ] {
        let left = keys(vec![native(value.clone())]);
        let right = keys(vec![plain(value.clone())]);
        assert_eq!(
            pairs(&left, &right, spec(false, false)),
            vec![Pair::Matched(0, 0)],
            "{value:?}"
        );
    }
}

/// Numbers pair as a WHERE `=` compares them: across types by value,
/// `-0.0` with `0.0`, and a float with the decimal that rounds to it.
/// PostgreSQL casts `numeric` to `float8` for `float8 = numeric`, so
/// `Float(0.1)` pairs with `Decimal(0.1)`.
#[test]
fn cross_type_numbers_pair_as_where_compares_them() {
    let left = keys(vec![
        native(Value::Integer(5)),
        native(Value::Float(-0.0)),
        native(Value::Float(0.1)),
        native(Value::Float(1.5)),
    ]);
    let right = keys(vec![
        native(Value::Decimal("5.00".parse().expect("decimal"))),
        native(Value::Float(5.0)),
        native(Value::Float(0.0)),
        native(Value::Decimal("0.1".parse().expect("decimal"))),
        native(Value::Decimal("1.50".parse().expect("decimal"))),
    ]);
    assert_eq!(
        sorted(pairs(&left, &right, spec(false, false))),
        sorted(vec![
            Pair::Matched(0, 0),
            Pair::Matched(0, 1),
            Pair::Matched(1, 2),
            Pair::Matched(2, 3),
            Pair::Matched(3, 4),
        ])
    );
}

/// A NULL or missing key pairs with nothing. An inner join drops the
/// row, and each outer side null-extends its own NULL-key rows.
#[test]
fn null_keys_never_pair() {
    let empty = zerompk::to_msgpack_vec(&Value::Object(Default::default())).expect("empty");
    let left = keys(vec![
        native(Value::Null),
        empty.clone(),
        native(Value::Integer(1)),
    ]);
    let right = keys(vec![plain(Value::Null), empty, plain(Value::Integer(1))]);
    assert_eq!(
        pairs(&left, &right, spec(false, false)),
        vec![Pair::Matched(2, 2)]
    );
    assert_eq!(
        sorted(pairs(&left, &right, spec(true, false))),
        sorted(vec![
            Pair::Matched(2, 2),
            Pair::LeftOnly(0),
            Pair::LeftOnly(1)
        ])
    );
    assert_eq!(
        sorted(pairs(&left, &right, spec(false, true))),
        sorted(vec![
            Pair::Matched(2, 2),
            Pair::RightOnly(0),
            Pair::RightOnly(1)
        ])
    );
    assert_eq!(
        sorted(pairs(&left, &right, spec(true, true))),
        sorted(vec![
            Pair::Matched(2, 2),
            Pair::LeftOnly(0),
            Pair::LeftOnly(1),
            Pair::RightOnly(0),
            Pair::RightOnly(1),
        ])
    );
}

#[test]
fn composite_key_with_a_null_component_never_pairs() {
    let row = |a: Value, b: Value| {
        zerompk::to_msgpack_vec(&Value::Object(
            [("a".to_owned(), a), ("b".to_owned(), b)]
                .into_iter()
                .collect(),
        ))
        .expect("row")
    };
    let docs = vec![(String::new(), row(Value::Integer(1), Value::Null))];
    let left = rows_match_keys(&docs, &["a", "b"]).expect("keys");
    assert_eq!(left, vec![None]);
    assert!(pairs(&left, &left, spec(false, false)).is_empty());
}

#[test]
fn exact_numeric_order_groups_ties() {
    let left = keys(vec![
        native(Value::Decimal(rust_decimal::Decimal::from_i128_with_scale(
            90071992547409930001,
            4,
        ))),
        native(Value::Integer(9_007_199_254_740_993)),
        native(Value::Float(9_007_199_254_740_992.0)),
        plain(Value::Integer(9_007_199_254_740_993)),
    ]);
    let right = keys(vec![native(Value::Integer(9_007_199_254_740_993))]);
    assert_eq!(
        pairs(&left, &right, spec(false, false)),
        vec![Pair::Matched(1, 0), Pair::Matched(3, 0)]
    );
    // Rows sort by the `f64` each value rounds to. The integer rounds to
    // 9007199254740992, as the float is, so rows 1, 2 and 3 share one
    // route key and keep their input order. The decimal rounds to
    // 9007199254740994 and sorts last. `sql_order` tells the tied rows
    // apart.
    let (order, _) = split_and_sort(&left);
    assert_eq!(order, vec![1, 2, 3, 0]);
}

fn left_only(mode: LeftOnlyMode) -> MergeSpec {
    MergeSpec {
        left_only: Some(mode),
        ..spec(false, false)
    }
}

/// Semi, `NOT EXISTS` and `NOT IN` over the sort-merge path agree with
/// SQL, NULL keys and an empty subquery included.
#[test]
fn semi_and_anti_modes_follow_sql() {
    let outer = keys(vec![
        native(Value::Integer(1)),
        native(Value::Integer(2)),
        native(Value::Null),
    ]);
    let sub = keys(vec![plain(Value::Integer(1))]);
    let null_sub = keys(vec![plain(Value::Integer(1)), plain(Value::Null)]);
    let outer_rows = vec![
        native(Value::Integer(1)),
        native(Value::Integer(2)),
        native(Value::Null),
    ];
    let tuples = |rows: &[Vec<u8>]| {
        rows.iter()
            .map(|row| super::super::null_aware_tuple::KeyTuple::of_row(row, &["k"]))
            .collect::<Result<Vec<_>, _>>()
            .expect("tuples")
    };
    let sub_rows = vec![plain(Value::Integer(1))];
    let null_rows = vec![plain(Value::Integer(1)), plain(Value::Null)];
    let not_in = |right: &[Vec<u8>]| {
        let spec = MergeSpec {
            composite: Some(CompositeTuples {
                left: tuples(&outer_rows),
                right: tuples(right),
            }),
            ..left_only(LeftOnlyMode::AntiNullAware)
        };
        pairs(&outer, &[], spec)
    };
    let run = |right: &[MatchKey], mode| pairs(&outer, right, left_only(mode));
    assert_eq!(run(&sub, LeftOnlyMode::Semi), vec![Pair::LeftOnly(0)]);
    assert_eq!(
        run(&sub, LeftOnlyMode::Anti),
        vec![Pair::LeftOnly(1), Pair::LeftOnly(2)]
    );
    assert_eq!(not_in(&sub_rows), vec![Pair::LeftOnly(1)]);
    assert!(not_in(&null_rows).is_empty());
    assert_eq!(
        run(&null_sub, LeftOnlyMode::Anti),
        vec![Pair::LeftOnly(1), Pair::LeftOnly(2)]
    );
    assert_eq!(not_in(&[]).len(), 3);
    let bool_rows = vec![plain(Value::Bool(true))];
    assert!(
        not_in(&bool_rows).is_empty(),
        "a number NOT IN a set holding a bool is unknown"
    );
    assert!(run(&[], LeftOnlyMode::Semi).is_empty());
}

/// A composite `NOT IN` in the sort-merge path follows SQL row
/// comparison, the same as the hash join.
#[test]
fn composite_not_in_compares_row_wise() {
    use super::super::null_aware_tuple::KeyTuple;
    use Value::{Integer as I, Null};
    let tuple = |a: Value, b: Value| {
        let row = zerompk::to_msgpack_vec(&Value::Object(
            [("a".to_owned(), a), ("b".to_owned(), b)]
                .into_iter()
                .collect(),
        ))
        .expect("row");
        KeyTuple::of_row(&row, &["a", "b"]).expect("tuple")
    };
    let kept = |probe: KeyTuple, build: Vec<KeyTuple>| {
        let spec = MergeSpec {
            composite: Some(CompositeTuples {
                left: vec![probe],
                right: build,
            }),
            ..left_only(LeftOnlyMode::AntiNullAware)
        };
        // The match keys play no part in a composite `NOT IN`.
        !pairs(&[None], &[], spec).is_empty()
    };
    assert!(
        kept(tuple(I(1), I(1)), vec![tuple(I(2), Null)]),
        "(1,1) NOT IN ((2,NULL))"
    );
    assert!(
        !kept(tuple(I(1), I(1)), vec![tuple(I(1), Null)]),
        "(1,1) NOT IN ((1,NULL))"
    );
    assert!(
        kept(tuple(I(1), Null), vec![tuple(I(2), I(2))]),
        "(1,NULL) NOT IN ((2,2))"
    );
    assert!(
        !kept(tuple(I(1), Null), vec![tuple(I(1), I(2))]),
        "(1,NULL) NOT IN ((1,2))"
    );
    assert!(kept(tuple(I(1), Null), Vec::new()), "empty subquery");
}

#[test]
fn join_types_name_their_left_only_modes() {
    assert_eq!(
        LeftOnlyMode::from_join_type("semi"),
        Some(LeftOnlyMode::Semi)
    );
    assert_eq!(
        LeftOnlyMode::from_join_type("anti"),
        Some(LeftOnlyMode::Anti)
    );
    assert_eq!(
        LeftOnlyMode::from_join_type(super::super::hash::NULL_AWARE_ANTI),
        Some(LeftOnlyMode::AntiNullAware)
    );
    assert_eq!(LeftOnlyMode::from_join_type("inner"), None);
}

#[test]
fn limit_bounds_pairs() {
    let left = keys(vec![native(Value::Integer(1)), native(Value::Integer(1))]);
    let right = keys(vec![native(Value::Integer(1))]);
    let mut bounded = spec(false, false);
    bounded.limit = 1;
    assert_eq!(pairs(&left, &right, bounded), vec![Pair::Matched(0, 0)]);
}

/// The hash join and the sort-merge join pair exactly the same rows over
/// mixed numeric types, signed zeros, NULLs and plain/native rows.
#[test]
fn hash_and_sort_merge_agree() {
    let values = [
        Value::Integer(5),
        Value::Float(5.0),
        Value::Decimal("5.00".parse().expect("decimal")),
        Value::Float(-0.0),
        Value::Integer(0),
        Value::Float(0.1),
        Value::Decimal("0.1".parse().expect("decimal")),
        Value::Decimal("1.50".parse().expect("decimal")),
        Value::Float(1.5),
        Value::Null,
        Value::String("5".into()),
    ];
    let left_rows: Vec<(String, Vec<u8>)> = values
        .iter()
        .map(|value| (String::new(), native(value.clone())))
        .collect();
    let right_rows: Vec<(String, Vec<u8>)> = values
        .iter()
        .map(|value| (String::new(), plain(value.clone())))
        .chain(
            values
                .iter()
                .map(|value| (String::new(), native(value.clone()))),
        )
        .collect();
    let index = super::super::hash::HashIndex::build(&right_rows, &["k"]).expect("build");
    let mut by_hash = Vec::new();
    for (l, (_, doc)) in left_rows.iter().enumerate() {
        for r in index.probe(doc, &["k"], &right_rows).expect("probe") {
            by_hash.push(Pair::Matched(l, r));
        }
    }
    let left = rows_match_keys(&left_rows, &["k"]).expect("left");
    let right = rows_match_keys(&right_rows, &["k"]).expect("right");
    let by_merge = pairs(&left, &right, spec(false, false));
    assert_eq!(sorted(by_hash.clone()), sorted(by_merge));
    // Right rows `11..` are the native twins of `values`. A plain row
    // holds a decimal as the decimal ext, so it matches like its twin.
    let native_right = |position: usize| values.len() + position;
    assert!(by_hash.contains(&Pair::Matched(0, 2)));
    assert!(by_hash.contains(&Pair::Matched(7, 8)));
    assert!(by_hash.contains(&Pair::Matched(0, native_right(2))));
    assert!(by_hash.contains(&Pair::Matched(1, native_right(0))));
    assert!(by_hash.contains(&Pair::Matched(3, native_right(4))));
    assert!(by_hash.contains(&Pair::Matched(7, native_right(8))));
    assert!(by_hash.contains(&Pair::Matched(5, 5)));
    // `Float(0.1) = Decimal(0.1)` holds in a WHERE: the decimal casts to
    // the float it rounds to.
    assert!(by_hash.contains(&Pair::Matched(5, native_right(6))));
    assert!(
        !by_hash
            .iter()
            .any(|pair| matches!(pair, Pair::Matched(9, _)))
    );
}

#[test]
fn malformed_rows_return_errors() {
    let docs = vec![(String::new(), vec![0x92, 7, 0x81, 0xa1, b'k'])];
    assert!(rows_match_keys(&docs, &["k"]).is_err());
}
