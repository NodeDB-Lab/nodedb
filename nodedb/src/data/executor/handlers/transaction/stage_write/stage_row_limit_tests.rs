use std::collections::HashMap;

use nodedb_types::columnar::{ColumnDef, ColumnType};
use nodedb_types::{NdbDateTime, NdbDuration, Value};

use super::*;
use crate::data::executor::doc_format::decode_document_value;
use crate::data::executor::strict_format::value_to_binary_tuple;

#[test]
fn the_skip_holds_up_to_the_boundary_and_renders_past_it() {
    let constant = 4_321;
    // `ceil(G·edge) <= R - constant` holds exactly while
    // `edge <= (R - constant)·DEN / NUM`.
    let edge = (MAX_ROW_IMAGE_BYTES - constant) * NATIVE_CELL_GROWTH_DEN / NATIVE_CELL_GROWTH_NUM;
    assert!(renders_within_limit(edge, constant));
    assert!(!renders_within_limit(edge + 1, constant));
    assert!(!renders_within_limit(usize::MAX, constant));
}

/// The fields that grow most when they render.
fn growing_fields() -> Vec<(&'static str, Value)> {
    vec![
        (
            "u",
            Value::Uuid("01234567-89ab-cdef-0123-456789abcdef".into()),
        ),
        ("d", Value::Duration(NdbDuration::from_micros(i64::MIN + 1))),
        ("t", Value::DateTime(NdbDateTime::from_micros(0))),
        ("v", Value::Array(vec![Value::Float(1.5); 16])),
        (
            "a",
            Value::Array(vec![Value::DateTime(NdbDateTime::from_micros(0)); 64]),
        ),
        ("s", Value::String(String::new())),
    ]
}

fn row(fields: &[(&str, Value)]) -> Value {
    Value::Object(
        fields
            .iter()
            .map(|(name, value)| (name.to_string(), value.clone()))
            .collect::<HashMap<_, _>>(),
    )
}

#[test]
fn a_strict_tuple_renders_within_the_growth_bound() {
    let schema = StrictSchema::new(vec![
        ColumnDef::required("u", ColumnType::Uuid),
        ColumnDef::nullable("d", ColumnType::Duration),
        ColumnDef::nullable("t", ColumnType::Timestamptz),
        ColumnDef::nullable("v", ColumnType::Vector(16)),
        ColumnDef::nullable("a", ColumnType::Array),
        ColumnDef::nullable("s", ColumnType::String),
        ColumnDef::nullable("absent", ColumnType::String),
    ])
    .expect("strict schema");
    let tuple = value_to_binary_tuple(&row(&growing_fields()), &schema, "c").expect("row encodes");
    let image = strict_row_to_msgpack(&tuple, &schema)
        .expect("tuple renders")
        .expect("a tuple converts");
    assert!(
        image.len() <= render_growth(tuple.len()) + strict_render_constant(&schema),
        "{} bytes from a tuple of {}",
        image.len(),
        tuple.len()
    );
}

#[test]
fn a_tagged_schemaless_body_renders_within_the_growth_bound() {
    // Tagged array cells with a system time grow at G itself.
    let cell = Value::ArrayCell(nodedb_types::ArrayCell {
        coords: Vec::new(),
        attrs: Vec::new(),
        system_time: Some(0),
    });
    let mut fields = growing_fields();
    fields.push(("c", Value::Array(vec![cell; 4_096])));
    let body = zerompk::to_msgpack_vec(&row(&fields)).expect("tagged body");
    let mut value = decode_document_value(&body).expect("body decodes");
    if let Value::Object(fields) = &mut value {
        fields.insert("id".into(), Value::String("row-1".into()));
    }
    let image = nodedb_types::value_to_msgpack(&value).expect("image");
    assert!(
        image.len() <= render_growth(body.len()) + identity_render_constant("id", "row-1"),
        "{} bytes from a body of {}",
        image.len(),
        body.len()
    );
}
