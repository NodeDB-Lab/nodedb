use super::*;
use nodedb_array::schema::{ArraySchemaBuilder, AttrSpec, DimSpec};
use nodedb_array::types::domain::{Domain, DomainBound};

fn schema() -> ArraySchema {
    ArraySchemaBuilder::new("scene")
        .dim(DimSpec::new(
            "y",
            EngineDimType::Int64,
            Domain::new(DomainBound::Int64(0), DomainBound::Int64(15)),
        ))
        .attr(AttrSpec::new("b1", EngineAttrType::UInt16, true))
        .attr(AttrSpec::new("ndvi", EngineAttrType::Float32, true))
        .tile_extents(vec![16])
        .build()
        .expect("schema")
}

#[test]
fn literals_narrow_to_the_declared_type() {
    let cells = coerce_attrs(
        &[
            ArrayAttrLiteral::Int64(65535),
            ArrayAttrLiteral::Float64(0.1),
        ],
        &schema(),
    )
    .expect("in range");
    assert_eq!(
        cells,
        vec![CellValue::UInt16(65535), CellValue::Float32(0.1)]
    );
}

#[test]
fn a_value_past_the_width_is_22003() {
    let err = coerce_attrs(
        &[ArrayAttrLiteral::Int64(65536), ArrayAttrLiteral::Null],
        &schema(),
    )
    .expect_err("past UINT16");
    assert!(matches!(err, crate::Error::NumericValueOutOfRange { .. }));
    let err = coerce_attrs(
        &[ArrayAttrLiteral::Float64(1.5), ArrayAttrLiteral::Null],
        &schema(),
    )
    .expect_err("float into UINT16");
    assert!(matches!(err, crate::Error::PlanError { .. }));
}
