use super::*;

fn encode(value: &rmpv::Value) -> Vec<u8> {
    let mut buf = Vec::new();
    rmpv::encode::write_value(&mut buf, value).expect("encode");
    buf
}

#[test]
fn aliased_keys_take_their_select_list_name() {
    let group_by = vec![
        GroupKeySpec::column("station"),
        GroupKeySpec::column("host"),
        GroupKeySpec {
            output_name: "group_2".into(),
            field: None,
            expr: None,
        },
    ];
    let aliases = vec![Some("s".into()), None, Some("b".into())];
    let renames = group_key_renames(&group_by, &aliases, &[]);
    assert_eq!(
        renames,
        vec![
            ("station".to_string(), "s".to_string()),
            ("group_2".to_string(), "b".to_string()),
        ]
    );
    let payload = encode(&rmpv::Value::Array(vec![rmpv::Value::Map(vec![
        (rmpv::Value::from("station"), rmpv::Value::from("TMR")),
        (rmpv::Value::from("host"), rmpv::Value::from("h1")),
        (rmpv::Value::from("group_2"), rmpv::Value::from(7)),
        (rmpv::Value::from("n"), rmpv::Value::from(2)),
    ])]));
    let renamed = rename_row_keys(&payload, &renames).expect("rename");
    assert_eq!(
        crate::util::bounded_msgpack::read_value(&renamed).expect("decode"),
        rmpv::Value::Array(vec![rmpv::Value::Map(vec![
            (rmpv::Value::from("s"), rmpv::Value::from("TMR")),
            (rmpv::Value::from("host"), rmpv::Value::from("h1")),
            (rmpv::Value::from("b"), rmpv::Value::from(7)),
            (rmpv::Value::from("n"), rmpv::Value::from(2)),
        ])])
    );
}

#[test]
fn a_self_alias_renames_nothing() {
    let renames = group_key_renames(
        &[GroupKeySpec::column("station")],
        &[Some("station".into())],
        &[],
    );
    assert!(renames.is_empty());
}

#[test]
fn native_rows_keep_their_encoding_and_value_types() {
    use nodedb_types::Value;
    use std::collections::HashMap;

    let decimal = rust_decimal::Decimal::new(1234, 2);
    let row = Value::Object(HashMap::from([
        ("group_0".to_string(), Value::Decimal(decimal)),
        ("n".to_string(), Value::Integer(2)),
    ]));
    let payload =
        crate::data::executor::response_codec::encode_native_rows(&[row]).expect("encode rows");
    let renamed = rename_row_keys(&payload, &[("group_0".into(), "b".into())]).expect("rename");

    let (count, start) = nodedb_query::msgpack_scan::array_header(&renamed, 0).expect("row array");
    assert_eq!(count, 1);
    let row_bytes = &renamed[start..];
    let view = ObjectView::new(row_bytes).expect("one object");
    assert_eq!(view.format(), ObjectFormat::Native);
    assert_eq!(
        nodedb_types::decode_object(row_bytes).expect("decode"),
        Value::Object(HashMap::from([
            ("b".to_string(), Value::Decimal(decimal)),
            ("n".to_string(), Value::Integer(2)),
        ]))
    );
}

fn count_as(user_alias: &str) -> AggregateSpec {
    AggregateSpec {
        function: "count".into(),
        alias: "count(*)".into(),
        user_alias: Some(user_alias.into()),
        field: "*".into(),
        expr: None,
        param: None,
    }
}

/// `SELECT a AS x, b AS x, count(*) AS n ... GROUP BY a, b` and
/// `SELECT a AS n, count(*) AS n ...` keep every cell: a rename never
/// lands on a key another cell of the row ends under.
#[test]
fn a_taken_alias_renames_nothing_and_every_cell_survives() {
    let group_by = vec![GroupKeySpec::column("a"), GroupKeySpec::column("b")];
    let renames = group_key_renames(
        &group_by,
        &[Some("x".into()), Some("x".into())],
        &[count_as("n")],
    );
    assert_eq!(renames, vec![("a".to_string(), "x".to_string())]);
    let payload = encode(&rmpv::Value::Array(vec![rmpv::Value::Map(vec![
        (rmpv::Value::from("a"), rmpv::Value::from(1)),
        (rmpv::Value::from("b"), rmpv::Value::from(2)),
        (rmpv::Value::from("n"), rmpv::Value::from(3)),
    ])]));
    assert_eq!(
        crate::util::bounded_msgpack::read_value(
            &rename_row_keys(&payload, &renames).expect("rename")
        )
        .expect("decode"),
        rmpv::Value::Array(vec![rmpv::Value::Map(vec![
            (rmpv::Value::from("x"), rmpv::Value::from(1)),
            (rmpv::Value::from("b"), rmpv::Value::from(2)),
            (rmpv::Value::from("n"), rmpv::Value::from(3)),
        ])])
    );

    let renames = group_key_renames(
        &[GroupKeySpec::column("a")],
        &[Some("n".into())],
        &[count_as("n")],
    );
    assert!(renames.is_empty());
}

#[test]
fn a_row_that_is_not_an_object_is_an_error() {
    let payload = encode(&rmpv::Value::Array(vec![rmpv::Value::from(7)]));
    assert!(rename_row_keys(&payload, &[("a".into(), "b".into())]).is_err());
}
