use super::*;
use nodedb_array::schema::{
    ArrayGeoref, ArraySchemaBuilder, AttrSpec, AttrType, DimSpec, GeoTransform,
};
use nodedb_array::types::domain::Domain;
use nodedb_sql::types_array::{ArrayCoordLiteral, NamedDimRange};
use nodedb_types::geometry::Srid;

fn schema() -> ArraySchema {
    ArraySchemaBuilder::new("grid")
        .dim(DimSpec::new(
            "lon".to_string(),
            DimType::Float64,
            Domain::new(DomainBound::Float64(0.0), DomainBound::Float64(100.0)),
        ))
        .dim(DimSpec::new(
            "row".to_string(),
            DimType::Int64,
            Domain::new(DomainBound::Int64(0), DomainBound::Int64(99)),
        ))
        .dim(DimSpec::new(
            "ts".to_string(),
            DimType::TimestampMs,
            Domain::new(DomainBound::TimestampMs(0), DomainBound::TimestampMs(1_000)),
        ))
        .attr(AttrSpec::new("v".to_string(), AttrType::Float64, true))
        .tile_extents(vec![10, 10, 100])
        .build()
        .expect("schema build")
}

/// A 16x16 pixel raster of 1-degree WGS 84 pixels from (100°E, 8°N).
fn pixel_schema() -> ArraySchema {
    let dim = |name: &str| {
        DimSpec::new(
            name.to_string(),
            DimType::Int64,
            Domain::new(DomainBound::Int64(0), DomainBound::Int64(15)),
        )
    };
    ArraySchemaBuilder::new("img")
        .dim(dim("row"))
        .dim(dim("col"))
        .attr(AttrSpec::new("b1".to_string(), AttrType::Float64, true))
        .tile_extents(vec![4, 4])
        .build()
        .expect("schema build")
        .with_georef(Some(ArrayGeoref {
            srid: Srid::WGS84,
            x_dim: 1,
            y_dim: 0,
            transform: Some(GeoTransform([100.0, 1.0, 0.0, 8.0, 0.0, -1.0])),
        }))
        .expect("georef")
}

fn zone(x: &str, y: &str) -> ArrayZoneAst {
    ArrayZoneAst {
        polygons: vec![vec![vec![
            [1.5, 2.5],
            [7.25, 2.5],
            [7.25, 6.5],
            [1.5, 6.5],
            [1.5, 2.5],
        ]]],
        x_dim: x.into(),
        y_dim: y.into(),
        srid: None,
    }
}

fn lon_lat_zone(x0: f64, y0: f64, x1: f64, y1: f64) -> ArrayZoneAst {
    ArrayZoneAst {
        polygons: vec![vec![vec![[x0, y0], [x1, y0], [x1, y1], [x0, y1], [x0, y0]]]],
        x_dim: "col".into(),
        y_dim: "row".into(),
        srid: Some(4326),
    }
}

fn range(r: &ArrayRegion, dim: usize) -> Option<(DomainBound, DomainBound)> {
    r.slice.dim_ranges[dim]
        .as_ref()
        .map(|r| (r.lo.clone(), r.hi.clone()))
}

#[test]
fn the_whole_array_has_no_region() {
    let region = resolve_region(
        "grid",
        &ArraySliceAst::default(),
        None,
        &schema(),
        &nodedb_crs::CrsContext::builtin_only(),
    )
    .unwrap();
    assert!(region.is_none());
}

#[test]
fn a_zone_narrows_the_box_to_its_bounding_box() {
    let region = resolve_region(
        "grid",
        &ArraySliceAst::default(),
        Some(&zone("lon", "row")),
        &schema(),
        &nodedb_crs::CrsContext::builtin_only(),
    )
    .unwrap()
    .expect("region");
    assert_eq!(
        range(&region, 0),
        Some((DomainBound::Float64(1.5), DomainBound::Float64(7.25)))
    );
    assert_eq!(
        range(&region, 1),
        Some((DomainBound::Int64(3), DomainBound::Int64(6))),
        "an INT64 dim takes the ceiling of the low edge and the floor of the high edge"
    );
    assert!(range(&region, 2).is_none());
    let zone = region.zone.expect("zone");
    assert_eq!((zone.x_dim, zone.y_dim), (0, 1));
    assert_eq!(zone.polygons.len(), 1);
    assert!(zone.frame.is_none());
}

#[test]
fn the_zone_box_intersects_the_slice_box() {
    let slice = ArraySliceAst {
        dim_ranges: vec![NamedDimRange {
            dim: "lon".into(),
            lo: ArrayCoordLiteral::Int64(5),
            hi: ArrayCoordLiteral::Int64(50),
        }],
    };
    let region = resolve_region(
        "grid",
        &slice,
        Some(&zone("lon", "row")),
        &schema(),
        &nodedb_crs::CrsContext::builtin_only(),
    )
    .unwrap()
    .expect("region");
    assert_eq!(
        range(&region, 0),
        Some((DomainBound::Float64(5.0), DomainBound::Float64(7.25)))
    );
}

#[test]
fn a_zone_on_a_timestamp_dim_is_refused() {
    let err = resolve_region(
        "grid",
        &ArraySliceAst::default(),
        Some(&zone("lon", "ts")),
        &schema(),
        &nodedb_crs::CrsContext::builtin_only(),
    )
    .expect_err("refused");
    assert!(
        matches!(&err, crate::Error::PlanError { detail } if detail.contains("zone dim 'ts'")),
        "{err:?}"
    );
}

#[test]
fn a_zone_on_an_unknown_dim_is_refused() {
    let err = resolve_region(
        "grid",
        &ArraySliceAst::default(),
        Some(&zone("lon", "lat")),
        &schema(),
        &nodedb_crs::CrsContext::builtin_only(),
    )
    .expect_err("refused");
    assert!(
        matches!(&err, crate::Error::PlanError { detail } if detail.contains("no dim 'lat'")),
        "{err:?}"
    );
}

#[test]
fn an_srid_zone_narrows_the_box_to_its_frame() {
    let region = resolve_region(
        "img",
        &ArraySliceAst::default(),
        Some(&lon_lat_zone(101.0, 5.0, 103.0, 7.0)),
        &pixel_schema(),
        &nodedb_crs::CrsContext::builtin_only(),
    )
    .unwrap()
    .expect("region");
    let zone = region.zone.as_ref().expect("zone");
    let frame = zone.frame.as_ref().expect("frame");
    assert_eq!(
        (frame.array_crs.srid, frame.zone_srid()),
        (Srid::WGS84, Srid::WGS84)
    );
    // Cells 1..=2 on both axes hold the zone. The box pads by half a
    // pixel and rounds outward: 0..=3.
    assert_eq!(
        range(&region, 1),
        Some((DomainBound::Int64(0), DomainBound::Int64(3)))
    );
    assert_eq!(
        range(&region, 0),
        Some((DomainBound::Int64(0), DomainBound::Int64(3)))
    );
}

#[test]
fn an_srid_zone_beside_the_raster_narrows_to_an_empty_range() {
    let mut slice = Slice::new(vec![None, None]);
    slice.dim_ranges[1] = Some(DimRange::new(DomainBound::Int64(0), DomainBound::Int64(15)));
    let mut engine = slice.clone();
    lower_zone(
        "ARRAY_SLICE",
        "img",
        &lon_lat_zone(130.0, 5.0, 131.0, 6.0),
        &pixel_schema(),
        &mut engine,
        &nodedb_crs::CrsContext::builtin_only(),
    )
    .expect("lowered");
    let col = engine.dim_ranges[1].as_ref().expect("col range");
    assert!(col.lo > col.hi, "an empty range, not an error: {col:?}");
}

#[test]
fn an_srid_zone_on_an_array_without_georef_is_object_not_in_prerequisite_state() {
    let mut no_georef = pixel_schema();
    no_georef.georef = None;
    let err = resolve_region(
        "img",
        &ArraySliceAst::default(),
        Some(&lon_lat_zone(101.0, 5.0, 103.0, 7.0)),
        &no_georef,
        &nodedb_crs::CrsContext::builtin_only(),
    )
    .expect_err("refused");
    assert!(
        matches!(err, crate::Error::ObjectNotInPrerequisiteState { .. }),
        "{err:?}"
    );
}

#[test]
fn an_srid_zone_over_other_dims_is_object_not_in_prerequisite_state() {
    let mut swapped = lon_lat_zone(101.0, 5.0, 103.0, 7.0);
    std::mem::swap(&mut swapped.x_dim, &mut swapped.y_dim);
    let err = resolve_region(
        "img",
        &ArraySliceAst::default(),
        Some(&swapped),
        &pixel_schema(),
        &nodedb_crs::CrsContext::builtin_only(),
    )
    .expect_err("refused");
    assert!(
        matches!(err, crate::Error::ObjectNotInPrerequisiteState { .. }),
        "{err:?}"
    );
}

#[test]
fn frame_refusals_carry_their_sqlstate_class() {
    use nodedb_types::error::sqlstate;
    let budget = frame_error(ZoneFrameError::VertexBudget {
        array: "img".into(),
        limit: 8,
    });
    let (_, code, _) = crate::control::server::pgwire::types::error_map::error_to_sqlstate(&budget);
    assert_eq!(code, sqlstate::PROGRAM_LIMIT_EXCEEDED);
    let domain = frame_error(ZoneFrameError::OutOfDomain {
        array: "img".into(),
        x: 150.0,
        y: 6.0,
        zone_srid: Srid::WGS84,
        detail: "too far from the central meridian".into(),
    });
    assert!(
        matches!(domain, crate::Error::DataException { .. }),
        "{domain:?}"
    );
}
