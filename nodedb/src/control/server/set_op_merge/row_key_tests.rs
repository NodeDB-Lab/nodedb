use super::*;

fn row(pairs: &[(&str, Value)]) -> Vec<u8> {
    let fields: Vec<(&str, &Value)> = pairs.iter().map(|(k, v)| (*k, v)).collect();
    nodedb_types::ordered_map_to_msgpack(&fields).unwrap()
}

fn columns(branches: &[&[&str]]) -> Vec<Vec<String>> {
    branches
        .iter()
        .map(|keys| keys.iter().map(|k| (*k).to_string()).collect())
        .collect()
}

/// Positions come from each branch's columns, never from names or map
/// order: `SELECT b, a` row {b:1,a:2} and `SELECT x, y` row {x:1,y:2}
/// match, and {x:2,y:1} does not.
#[test]
fn rows_compare_by_declared_position() {
    let declared = columns(&[&["b", "a"], &["x", "y"]]);
    let compare = RowComparison::for_branches(&declared, 2).unwrap();
    let left = compare
        .identity(
            0,
            &row(&[("b", Value::Integer(1)), ("a", Value::Integer(2))]),
        )
        .unwrap();
    let same = compare
        .identity(
            1,
            &row(&[("y", Value::Integer(2)), ("x", Value::Integer(1))]),
        )
        .unwrap();
    let swapped = compare
        .identity(
            1,
            &row(&[("x", Value::Integer(2)), ("y", Value::Integer(1))]),
        )
        .unwrap();
    assert_eq!(left, same);
    assert_ne!(left, swapped);
}

/// Branches of different column counts are SQL's arity error.
#[test]
fn branches_of_different_arity_are_refused() {
    let declared = columns(&[&["a", "b"], &["x"]]);
    assert!(matches!(
        RowComparison::for_branches(&declared, 2),
        Err(crate::Error::BadRequest { .. })
    ));
}

/// Typed values compare by canonical identity: a native Decimal 5.0, a
/// Decimal 5.00, an integer 5 and a float 5 are one value; the string
/// "5.0" is a different one.
#[test]
fn numbers_compare_by_exact_value_and_strings_stay_strings() {
    let declared = columns(&[&["v"]]);
    let compare = RowComparison::for_branches(&declared, 1).unwrap();
    let native = |value: Value| {
        zerompk::to_msgpack_vec(&Value::Object([("v".to_string(), value)].into())).unwrap()
    };
    let five = compare
        .identity(0, &native(Value::Decimal("5.0".parse().unwrap())))
        .unwrap();
    for other in [
        native(Value::Decimal("5.00".parse().unwrap())),
        native(Value::Integer(5)),
        row(&[("v", Value::Float(5.0))]),
    ] {
        assert_eq!(compare.identity(0, &other).unwrap(), five);
    }
    let text = compare
        .identity(0, &row(&[("v", Value::String("5.0".into()))]))
        .unwrap();
    assert_ne!(text, five);
}

/// A schemaless `*` branch compares every branch by column name,
/// whatever the map order or encoding.
#[test]
fn star_branches_compare_by_name() {
    let declared = columns(&[&[], &["a", "b"]]);
    let compare = RowComparison::for_branches(&declared, 2).unwrap();
    let typed = Value::Object(
        [
            ("a".to_string(), Value::Integer(1)),
            (
                "b".to_string(),
                Value::Object(
                    [
                        ("x".to_string(), Value::Integer(1)),
                        ("y".to_string(), Value::Integer(2)),
                    ]
                    .into(),
                ),
            ),
        ]
        .into(),
    );
    let native = zerompk::to_msgpack_vec(&typed).unwrap();
    let reordered = nodedb_types::ordered_map_to_msgpack(&[
        ("b", &typed.get("b").cloned().unwrap()),
        ("a", &Value::Integer(1)),
    ])
    .unwrap();
    assert_eq!(
        compare.identity(0, &native).unwrap(),
        compare.identity(1, &reordered).unwrap()
    );
}

#[test]
fn a_malformed_native_row_is_an_error() {
    let declared = columns(&[&["a"]]);
    let compare = RowComparison::for_branches(&declared, 1).unwrap();
    let malformed = [0x92, 0x07, 0x81, 0xa1, b'a', 0x92, 0x63, 0x01];
    assert!(matches!(
        compare.identity(0, &malformed),
        Err(crate::Error::Codec { .. })
    ));
}
