use super::*;
use nodedb_types::NdbDateTime;

#[test]
fn instants_round_trip_both_kinds() {
    for v in [
        Value::DateTime(NdbDateTime::from_micros(1_583_402_400_000_000)),
        Value::NaiveDateTime(NdbDateTime::from_micros(1_583_402_400_000_000)),
    ] {
        let ext = value_to_rmpv(&v);
        assert!(matches!(ext, rmpv::Value::Ext(1 | 2, ref b) if b.len() == 8));
        assert_eq!(rmpv_to_value(&ext), v);
    }
}

#[test]
fn negative_micros_round_trip() {
    let v = Value::NaiveDateTime(NdbDateTime::from_micros(-86_400_000_000));
    assert_eq!(rmpv_to_value(&value_to_rmpv(&v)), v);
}

#[test]
fn instant_ext_matches_the_native_encoding() {
    let v = Value::DateTime(NdbDateTime::from_micros(42));
    let mut via_rmpv = Vec::new();
    rmpv::encode::write_value(&mut via_rmpv, &value_to_rmpv(&v)).expect("encode");
    let native = nodedb_types::value_to_msgpack(&v).expect("native");
    assert_eq!(via_rmpv, native);
}

#[test]
fn geometry_round_trips_as_the_native_ext() {
    use nodedb_types::geometry::{Geometry, Ordinates, Srid, SridGeometry};
    let g = SridGeometry::with_ordinates(
        Srid::WGS84,
        Geometry::point(1.0, 2.0),
        Ordinates::new(Some(vec![3.0]), None),
    )
    .expect("geometry");
    let v = Value::Geometry(g);
    assert_eq!(rmpv_to_value(&value_to_rmpv(&v)), v);
    let mut via_rmpv = Vec::new();
    rmpv::encode::write_value(&mut via_rmpv, &value_to_rmpv(&v)).expect("encode");
    assert_eq!(
        via_rmpv,
        nodedb_types::value_to_msgpack(&v).expect("native")
    );
}

#[test]
fn nested_object_and_array_round_trip() {
    let mut inner = HashMap::new();
    inner.insert("n".to_string(), Value::Integer(-7));
    inner.insert("b".to_string(), Value::Bytes(vec![9, 8]));
    let mut outer = HashMap::new();
    outer.insert(
        "arr".to_string(),
        Value::Array(vec![
            Value::Null,
            Value::Bool(true),
            Value::Float(1.5),
            Value::String("x".into()),
            Value::Object(inner),
        ]),
    );
    let v = Value::Object(outer);
    assert_eq!(rmpv_to_value(&value_to_rmpv(&v)), v);
}

#[test]
fn unknown_ext_reads_as_null() {
    assert_eq!(rmpv_to_value(&rmpv::Value::Ext(7, vec![0; 8])), Value::Null);
}

#[test]
fn u64_beyond_i64_reads_as_its_bits() {
    let v = rmpv::Value::Integer(rmpv::Integer::from(u64::MAX));
    assert_eq!(rmpv_to_value(&v), Value::Integer(-1));
}
