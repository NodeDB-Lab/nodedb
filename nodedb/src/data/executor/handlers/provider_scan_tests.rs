use super::*;

fn kept<'a>(names: &'a [String], join_sides: &'a [String]) -> RowProjection<'a> {
    RowProjection {
        names,
        join_sides,
        bare_sides: &[],
    }
}
use nodedb_types::Value;

#[test]
fn native_provider_projection_preserves_types_and_qualified_names() {
    let value = Value::Bytes(vec![0, 255]);
    let row = zerompk::to_msgpack_vec(&Value::Object(
        [
            ("a.payload".into(), value.clone()),
            ("a.other".into(), Value::Integer(3)),
        ]
        .into_iter()
        .collect(),
    ))
    .expect("native row");
    let projected = project_row_by_names(&row, &kept(&["payload".into()], &[])).expect("project");
    let doc = nodedb_types::object_msgpack::decode_object(&projected).expect("object");
    assert_eq!(doc.get("a.payload"), Some(&value));
    assert!(doc.get("a.other").is_none());
    let payload = encode_binary_rows(std::slice::from_ref(&row));
    assert_eq!(decode_flat_row_array(&payload).expect("rows"), vec![row]);
}

#[test]
fn distinct_keys_match_plain_and_native_shapes_without_losing_rich_types() {
    let plain = nodedb_types::json_to_msgpack(&serde_json::json!({"a.key": 42, "other": 1}))
        .expect("plain row");
    let native = zerompk::to_msgpack_vec(&Value::Object(
        [
            ("a.key".into(), Value::Integer(42)),
            ("other".into(), Value::Integer(2)),
        ]
        .into_iter()
        .collect(),
    ))
    .expect("native row");
    let projection = ["key".into()];
    assert_eq!(
        distinct_row_key(&plain, &kept(&projection, &[])).expect("plain key"),
        distinct_row_key(&native, &kept(&projection, &[])).expect("native key")
    );
    let uuid = zerompk::to_msgpack_vec(&Value::Object(
        [("key".into(), Value::Uuid("uuid".into()))]
            .into_iter()
            .collect(),
    ))
    .expect("uuid row");
    let text = zerompk::to_msgpack_vec(&Value::Object(
        [("key".into(), Value::String("uuid".into()))]
            .into_iter()
            .collect(),
    ))
    .expect("text row");
    assert_ne!(
        distinct_row_key(&uuid, &kept(&[], &[])).expect("uuid key"),
        distinct_row_key(&text, &kept(&[], &[])).expect("text key")
    );
}

#[test]
fn provider_rows_reject_truncation_and_nonobjects() {
    for payload in [&[0x91][..], &[0x91, 1][..], &[0x90, 0xc0][..]] {
        assert!(decode_flat_row_array(payload).is_err());
    }
}

/// An unmatched row of an outer join holds only its own side. A column of the
/// missing side is NULL there, though the other side has a column of that name.
/// A qualifier that is no side, such as a derived table alias, still reads the
/// bare name.
#[test]
fn a_missing_join_side_projects_as_null_and_never_as_the_other_side() {
    let fields = serde_json::json!({"x.id": 2, "x.name": "siti", "id": 2, "name": "siti"});
    let plain = nodedb_types::json_to_msgpack(&fields).expect("plain row");
    let native = zerompk::to_msgpack_vec(&Value::Object(
        [
            ("x.id".into(), Value::Integer(2)),
            ("x.name".into(), Value::String("siti".into())),
            ("id".into(), Value::Integer(2)),
            ("name".into(), Value::String("siti".into())),
        ]
        .into_iter()
        .collect(),
    ))
    .expect("native row");
    let sides = ["x".to_string(), "y".to_string()];
    for row in [plain, native] {
        let projected =
            project_row_by_names(&row, &kept(&["y.name".into(), "x.id".into()], &sides))
                .expect("project");
        let doc = nodedb_types::object_msgpack::decode_object(&projected).expect("object");
        assert_eq!(doc.get("y.name"), Some(&Value::Null));
        assert_eq!(doc.get("x.id"), Some(&Value::Integer(2)));
        assert_eq!(doc.get("name"), None);

        let derived =
            project_row_by_names(&row, &kept(&["t.name".into()], &sides)).expect("project");
        let doc = nodedb_types::object_msgpack::decode_object(&derived).expect("object");
        assert_eq!(doc.get("name"), Some(&Value::String("siti".into())));
    }
}

/// `SELECT y.* FROM x JOIN y` in a derived table: the outer query reads
/// `id`, and the other side's `id` is not that column. A field the list names
/// under its qualifier keeps it.
#[test]
fn a_star_of_one_side_is_written_under_bare_names() {
    let row = zerompk::to_msgpack_vec(&Value::Object(
        [
            ("x.id".into(), Value::Integer(1)),
            ("x.k".into(), Value::Integer(2)),
            ("y.id".into(), Value::Integer(3)),
            ("y.k".into(), Value::Integer(4)),
        ]
        .into_iter()
        .collect(),
    ))
    .expect("row");
    let projected = project_row_by_names(
        &row,
        &RowProjection {
            names: &["y.*".into(), "x.k".into()],
            join_sides: &["x".into(), "y".into()],
            bare_sides: &["y".into()],
        },
    )
    .expect("project");
    let doc = nodedb_types::object_msgpack::decode_object(&projected).expect("object");
    assert!(doc.get("x.id").is_none() && doc.get("y.id").is_none());
    assert_eq!(doc.get("id"), Some(&Value::Integer(3)));
    assert_eq!(doc.get("k"), Some(&Value::Integer(4)));
    assert_eq!(doc.get("x.k"), Some(&Value::Integer(2)));
}
