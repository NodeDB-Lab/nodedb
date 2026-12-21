use super::*;

#[test]
fn the_view_and_rows_carry_over() {
    let catalog = ArrayCatalogView {
        name: "scene".into(),
        dims: vec![ArrayDimAst {
            name: "t".into(),
            dtype: ArrayDimType::TimestampMs,
            lo: ArrayDomainBound::TimestampMs(0),
            hi: ArrayDomainBound::TimestampMs(9),
        }],
        attrs: vec![ArrayAttrAst {
            name: "red".into(),
            dtype: ArrayAttrType::UInt16,
            nullable: true,
            meta: ArrayAttrMetaAst {
                nodata: Some(0.0),
                ..Default::default()
            },
        }],
        tile_extents: vec![8],
        georef: Some(ArrayGeorefAst {
            srid: 32_647,
            x_dim: "col".into(),
            y_dim: "row".into(),
            transform: Some([0.0, 1.0, 0.0, 0.0, 0.0, -1.0]),
        }),
    };
    let view = array_view(&catalog);
    assert_eq!(view.dims[0].dtype, DimType::TimestampMs);
    assert_eq!(view.dims[0].hi, DomainBound::TimestampMs(9));
    assert_eq!(view.attrs[0].dtype, AttrType::UInt16);
    assert_eq!(view.attrs[0].meta.nodata, Some(0.0));
    let georef = view.georef.expect("georef");
    assert_eq!(
        georef.transform,
        Some(GeoTransform([0.0, 1.0, 0.0, 0.0, 0.0, -1.0]))
    );

    let row = insert_row(LoadRow {
        coords: vec![CoordLiteral::Int64(3), CoordLiteral::Float64(1.5)],
        attrs: vec![AttrLiteral::Int64(7), AttrLiteral::Null],
    });
    assert_eq!(
        row.coords,
        vec![ArrayCoordLiteral::Int64(3), ArrayCoordLiteral::Float64(1.5)]
    );
    assert_eq!(
        row.attrs,
        vec![ArrayAttrLiteral::Int64(7), ArrayAttrLiteral::Null]
    );

    let alter = meta_alter(&AdoptedMeta {
        attr: "red".into(),
        meta: AttrMeta {
            scale: Some(2.0),
            ..Default::default()
        },
    });
    assert_eq!(alter.attr, "red");
    assert!(matches!(
        alter.change,
        ArrayAttrMetaChange::Set(ArrayAttrMetaAst {
            scale: Some(2.0),
            ..
        })
    ));
}
