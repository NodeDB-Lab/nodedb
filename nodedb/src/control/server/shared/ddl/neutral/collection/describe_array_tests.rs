use super::*;
use nodedb_array::schema::{
    ArrayGeoref, ArraySchemaBuilder, AttrSpec, AttrType, DimSpec, GeoTransform,
};
use nodedb_array::types::domain::Domain;

fn schema(georef: Option<ArrayGeoref>) -> ArraySchema {
    let dim = |name: &str| {
        DimSpec::new(
            name,
            DimType::Int64,
            Domain::new(DomainBound::Int64(0), DomainBound::Int64(1023)),
        )
    };
    let mut builder = ArraySchemaBuilder::new("scene")
        .dim(dim("row"))
        .dim(dim("col"))
        .attr(AttrSpec::new("b1", AttrType::UInt16, false))
        .tile_extents(vec![256, 256]);
    if let Some(georef) = georef {
        builder = builder.georef(georef);
    }
    builder.build().unwrap()
}

fn field(rows: &[Map<String, JsonValue>], name: &str) -> Option<String> {
    rows.iter()
        .find(|r| r.get("field") == Some(&JsonValue::String(name.into())))
        .and_then(|r| r.get("type"))
        .and_then(|t| t.as_str().map(str::to_string))
}

#[test]
fn rows_list_dims_attrs_and_storage() {
    let rows = rows(&schema(None));
    assert_eq!(field(&rows, "row").as_deref(), Some("INT64 DIM [0..1023]"));
    assert_eq!(field(&rows, "b1").as_deref(), Some("UINT16"));
    assert_eq!(field(&rows, "__storage").as_deref(), Some("array"));
    assert_eq!(field(&rows, "__tile_extents").as_deref(), Some("256, 256"));
    assert_eq!(field(&rows, "__georef"), None);
}

#[test]
fn attr_rows_show_their_metadata() {
    let schema = ArraySchemaBuilder::new("scene")
        .dim(DimSpec::new(
            "row",
            DimType::Int64,
            Domain::new(DomainBound::Int64(0), DomainBound::Int64(9)),
        ))
        .attr(AttrSpec::new("red", AttrType::UInt16, true).with_meta(
            nodedb_array::schema::AttrMeta {
                nodata: Some(0.0),
                scale: Some(0.0000275),
                offset: Some(-0.2),
                units: Some("reflectance".into()),
            },
        ))
        .attr(AttrSpec::new("qa", AttrType::Int8, true))
        .tile_extents(vec![10])
        .build()
        .unwrap();
    let rows = rows(&schema);
    assert_eq!(
        field(&rows, "red").as_deref(),
        Some("UINT16 NODATA 0.0 SCALE 2.75e-5 OFFSET -0.2 UNITS 'reflectance'")
    );
    assert_eq!(field(&rows, "qa").as_deref(), Some("INT8"));
}

#[test]
fn rows_show_the_georef() {
    let rows = rows(&schema(Some(ArrayGeoref {
        srid: nodedb_types::geometry::Srid::new(32647).expect("srid"),
        x_dim: 1,
        y_dim: 0,
        transform: Some(GeoTransform([600_000.0, 10.0, 0.0, 700_000.0, 0.0, -10.0])),
    })));
    assert_eq!(
        field(&rows, "__georef").as_deref(),
        Some("SRID 32647, X col, Y row, TRANSFORM (600000.0, 10.0, 0.0, 700000.0, 0.0, -10.0)")
    );
}
