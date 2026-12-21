use super::*;
use nodedb_array::schema::{ArraySchema, ArraySchemaBuilder, AttrSpec, AttrType, DimSpec, DimType};
use nodedb_array::types::domain::{Domain, DomainBound};
use nodedb_sql::types_array::{ArrayAttrMetaChange, ArrayAttrMetaKey};

fn stored() -> ArraySchema {
    ArraySchemaBuilder::new("scene")
        .dim(DimSpec::new(
            "row",
            DimType::Int64,
            Domain::new(DomainBound::Int64(0), DomainBound::Int64(1023)),
        ))
        .attr(AttrSpec::new("red", AttrType::UInt16, true))
        .tile_extents(vec![256])
        .build()
        .unwrap()
}

fn set(meta: ArrayAttrMetaAst) -> ArrayAttrMetaAlter {
    ArrayAttrMetaAlter {
        attr: "red".into(),
        change: ArrayAttrMetaChange::Set(meta),
    }
}

#[test]
fn set_then_drop_keeps_content() {
    let plain = zerompk::to_msgpack_vec(&stored()).unwrap();
    let landsat = ArrayAttrMetaAst {
        nodata: Some(0.0),
        scale: Some(0.0000275),
        offset: Some(-0.2),
        units: Some("reflectance".into()),
    };
    let with = remeta_schema("ALTER ARRAY scene", &plain, &set(landsat.clone())).unwrap();
    let schema: ArraySchema = zerompk::from_msgpack(&with).unwrap();
    assert_eq!(meta_ast(&schema.attrs[0].meta), landsat);
    assert_eq!(
        schema.content_msgpack().unwrap(),
        stored().content_msgpack().unwrap()
    );
    let drop_all = ArrayAttrMetaAlter {
        attr: "red".into(),
        change: ArrayAttrMetaChange::Drop(vec![
            ArrayAttrMetaKey::Nodata,
            ArrayAttrMetaKey::Scale,
            ArrayAttrMetaKey::Offset,
            ArrayAttrMetaKey::Units,
        ]),
    };
    let dropped = remeta_schema("ALTER ARRAY scene", &with, &drop_all).unwrap();
    assert_eq!(dropped, plain);
}

#[test]
fn an_unrepresentable_nodata_is_data_exception() {
    let plain = zerompk::to_msgpack_vec(&stored()).unwrap();
    let err = remeta_schema(
        "ALTER ARRAY scene",
        &plain,
        &set(ArrayAttrMetaAst {
            nodata: Some(-1.0),
            ..ArrayAttrMetaAst::default()
        }),
    )
    .unwrap_err();
    assert!(matches!(err, crate::Error::DataException { .. }), "{err:?}");
}

#[test]
fn sql_form_names_every_clause() {
    let text = meta_sql(&ArrayAttrMetaAst {
        nodata: Some(f64::NAN),
        scale: Some(0.5),
        offset: None,
        units: Some("it's".into()),
    });
    assert_eq!(text, " NODATA NAN SCALE 0.5 UNITS 'it''s'");
    assert_eq!(meta_sql(&ArrayAttrMetaAst::default()), "");
}
