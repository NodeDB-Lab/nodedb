use nodedb_types::Value;

use super::*;

fn row(fields: &[(&str, Value)]) -> Value {
    Value::Object(
        fields
            .iter()
            .map(|(key, value)| ((*key).to_owned(), value.clone()))
            .collect(),
    )
}

fn native(fields: &[(&str, Value)]) -> Vec<u8> {
    zerompk::to_msgpack_vec(&row(fields)).expect("native row")
}

fn plain(fields: &[(&str, Value)]) -> Vec<u8> {
    nodedb_types::value_to_msgpack(&row(fields)).expect("plain row")
}

/// A plain build row and a native probe row with equivalent keys match,
/// in both orientations, and a distinct value does not.
#[test]
fn plain_and_native_rows_with_equal_keys_match() {
    for value in [
        Value::Integer(9_007_199_254_740_993),
        Value::String("k1".into()),
        Value::Array(vec![Value::Integer(4), Value::String("text".into())]),
    ] {
        let fields = [("k", value.clone()), ("side", Value::Integer(1))];
        for (build, probe) in [
            (plain(&fields), native(&fields)),
            (native(&fields), plain(&fields)),
        ] {
            let build_docs = vec![(String::new(), build)];
            let index = HashIndex::build(&build_docs, &["k"]).expect("build");
            assert_eq!(
                index.probe(&probe, &["k"], &build_docs).expect("probe"),
                vec![0],
                "{value:?}"
            );
        }
    }
    // Under #785, numeric text is distinct from numbers; equal floats match ints.
    let build_docs = vec![(String::new(), plain(&[("k", Value::Integer(1))]))];
    let index = HashIndex::build(&build_docs, &["k"]).expect("build");
    let same_num = native(&[("k", Value::Float(1.0))]);
    assert_eq!(
        index.probe(&same_num, &["k"], &build_docs).expect("probe"),
        vec![0]
    );
    let text_num = native(&[("k", Value::String("1".into()))]);
    assert!(
        index
            .probe(&text_num, &["k"], &build_docs)
            .expect("probe")
            .is_empty()
    );
    let unequal = native(&[("k", Value::String("x".into()))]);
    assert!(
        index
            .probe(&unequal, &["k"], &build_docs)
            .expect("probe")
            .is_empty()
    );
}

/// Native rows key by their typed values, never by the tagged array that
/// encodes them, and composite keys match field by field.
#[test]
fn native_composite_keys_read_typed_values() {
    let decimal = Value::Decimal("123456789.123456789".parse().expect("decimal"));
    let build_docs = vec![
        (
            String::new(),
            native(&[("a", decimal.clone()), ("b", Value::Integer(2))]),
        ),
        (
            String::new(),
            native(&[("a", decimal.clone()), ("b", Value::Integer(3))]),
        ),
    ];
    let index = HashIndex::build(&build_docs, &["a", "b"]).expect("build");
    let probe = native(&[("x.a", decimal), ("x.b", Value::Integer(3))]);
    assert_eq!(
        index
            .probe(&probe, &["x.a", "x.b"], &build_docs)
            .expect("probe"),
        vec![1]
    );
}

/// Numbers match as a WHERE `=` compares them: across types by value,
/// `-0.0` with `0.0`, and a float with the decimal that rounds to it.
/// PostgreSQL casts `numeric` to `float8` for `float8 = numeric`, so
/// `Float(0.1)` matches `Decimal(0.1)`.
#[test]
fn cross_type_numbers_match_as_where_compares_them() {
    let build = vec![
        (
            String::new(),
            native(&[("k", Value::Decimal("5.00".parse().expect("d")))]),
        ),
        (String::new(), native(&[("k", Value::Float(0.0))])),
        (
            String::new(),
            native(&[("k", Value::Decimal("0.1".parse().expect("d")))]),
        ),
    ];
    let index = HashIndex::build(&build, &["k"]).expect("build");
    let probe = |value: Value| {
        index
            .probe(&native(&[("k", value)]), &["k"], &build)
            .expect("probe")
    };
    assert_eq!(probe(Value::Integer(5)), vec![0]);
    assert_eq!(probe(Value::Float(5.0)), vec![0]);
    assert_eq!(probe(Value::Float(-0.0)), vec![1]);
    assert_eq!(probe(Value::Float(0.1)), vec![2]);
    assert!(probe(Value::Float(0.2)).is_empty());
    assert_eq!(probe(Value::Decimal("0.10".parse().expect("d"))), vec![2]);
}

#[test]
fn malformed_rows_return_errors() {
    let bad = vec![(String::new(), vec![0x92, 7, 0x81, 0xa1, b'k'])];
    assert!(HashIndex::build(&bad, &["k"]).is_err());
    let good = vec![(String::new(), plain(&[("k", Value::Integer(1))]))];
    let index = HashIndex::build(&good, &["k"]).expect("build");
    assert!(index.probe(&bad[0].1, &["k"], &good).is_err());
}
