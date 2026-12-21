use super::*;
use nodedb_array::schema::ArraySchemaBuilder;
use nodedb_array::schema::attr_spec::{AttrSpec, AttrType};
use nodedb_array::schema::dim_spec::DimSpec;
use nodedb_array::types::domain::{Domain, DomainBound};

fn schema() -> ArraySchema {
    ArraySchemaBuilder::new("img")
        .dim(DimSpec::new(
            "x",
            DimType::Int64,
            Domain::new(DomainBound::Int64(0), DomainBound::Int64(3)),
        ))
        .dim(DimSpec::new(
            "t",
            DimType::TimestampMs,
            Domain::new(
                DomainBound::TimestampMs(0),
                DomainBound::TimestampMs(10_000),
            ),
        ))
        .attr(AttrSpec::new("nir", AttrType::Float64, true))
        .attr(AttrSpec::new("red", AttrType::Float64, true))
        .tile_extents(vec![2, 1000])
        .build()
        .expect("schema")
}

fn decode(bytes: &[u8]) -> std::collections::HashMap<String, Value> {
    match nodedb_types::value_from_msgpack(bytes).expect("row decodes") {
        Value::Object(map) => map,
        other => panic!("row is not an object: {other:?}"),
    }
}

/// The map keys in the order the row bytes hold them.
fn key_order(bytes: &[u8]) -> Vec<String> {
    let (count, mut pos) = nodedb_query::msgpack_scan::map_header(bytes, 0).expect("map");
    let mut keys = Vec::with_capacity(count);
    for _ in 0..count {
        keys.push(
            nodedb_query::msgpack_scan::read_str(bytes, pos)
                .expect("key")
                .to_string(),
        );
        pos = nodedb_query::msgpack_scan::skip_value(bytes, pos).expect("skip key");
        pos = nodedb_query::msgpack_scan::skip_value(bytes, pos).expect("skip value");
    }
    keys
}

#[test]
fn every_dim_and_attr_is_a_named_field_in_schema_order() {
    let bytes = named_cell_row(
        &schema(),
        vec![Value::Integer(2), Value::Integer(1500)],
        vec![Value::Float(0.8), Value::Float(0.2)],
        None,
        None,
    )
    .expect("row");
    assert_eq!(key_order(&bytes), ["x", "t", "nir", "red"]);
    let row = decode(&bytes);
    assert_eq!(row["x"], Value::Integer(2));
    assert_eq!(
        row["t"],
        Value::NaiveDateTime(NdbDateTime::from_millis(1500).expect("ms"))
    );
    assert_eq!(row["nir"], Value::Float(0.8));
    assert_eq!(row["red"], Value::Float(0.2));
}

#[test]
fn a_projection_names_attrs_in_its_order_and_audit_rows_carry_system_time() {
    let proj = Projection::new(vec![1]);
    let bytes = named_cell_row(
        &schema(),
        vec![Value::Integer(0), Value::Integer(0)],
        vec![Value::Float(0.2)],
        Some(&proj),
        Some(300 * 1_000_000 + 7),
    )
    .expect("row");
    assert_eq!(key_order(&bytes), ["x", "t", "red", SYSTEM_TIME_FIELD]);
    let row = decode(&bytes);
    assert_eq!(row["red"], Value::Float(0.2));
    assert_eq!(row[SYSTEM_TIME_FIELD], Value::Integer(300));
}

#[test]
fn a_short_cell_is_an_error() {
    assert!(
        named_cell_row(
            &schema(),
            vec![Value::Integer(0)],
            vec![Value::Float(0.8), Value::Float(0.2)],
            None,
            None,
        )
        .is_err()
    );
}
