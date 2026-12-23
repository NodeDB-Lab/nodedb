use super::*;
use nodedb_types::geometry::{Geometry, Ordinates, Srid};

fn metric(code: u32) -> Metric {
    let crs = nodedb_crs::CrsContext::builtin_only();
    Metric::resolve(&crs, Srid::new(code).unwrap()).unwrap()
}

/// EPSG:2263 is in US survey feet: a 100 m search widens the box by
/// about 328 ft, and a metre CRS by 100 m.
#[test]
fn planar_expansion_is_in_the_crs_unit() {
    let bbox = nodedb_types::BoundingBox::from_point(1_000_000.0, 200_000.0);
    let feet = search_bbox(&SpatialPredicate::DWithin, bbox, 100.0, &metric(2263));
    let expected_ft = 100.0 / (1200.0 / 3937.0);
    assert!(
        (feet.max_lng - 1_000_000.0 - expected_ft).abs() < 1e-6,
        "{feet:?}"
    );
    let metres = search_bbox(&SpatialPredicate::DWithin, bbox, 100.0, &metric(32618));
    assert!((metres.max_lng - 1_000_100.0).abs() < 1e-9, "{metres:?}");
}

/// The geographic search box covers the true geodesic reach in
/// latitude: 100 km north of the equator is 0.9043 degrees, more than
/// 100 km over the equatorial degree of longitude.
#[test]
fn geographic_expansion_covers_latitude_reach() {
    let bbox = nodedb_types::BoundingBox::from_point(0.0, 0.0);
    let wide = search_bbox(&SpatialPredicate::DWithin, bbox, 100_000.0, &metric(4326));
    assert!(wide.max_lat >= 0.9043, "{wide:?}");
    let a = SridGeometry::wgs84(Geometry::point(0.0, 0.0));
    let b = SridGeometry::wgs84(Geometry::point(0.0, 0.904));
    assert!(apply_predicate(&SpatialPredicate::DWithin, &a, &b, 100_000.0, &metric(4326)).unwrap());
}

/// `ST_DWithin` in a feet CRS compares metres, not feet.
#[test]
fn planar_dwithin_converts_metres_to_the_crs_unit() {
    let srid = Srid::new(2263).unwrap();
    let a = SridGeometry::new(srid, Geometry::point(0.0, 0.0));
    // 300 ft is about 91.44 m.
    let b = SridGeometry::new(srid, Geometry::point(300.0, 0.0));
    let within =
        |m: f64| apply_predicate(&SpatialPredicate::DWithin, &a, &b, m, &metric(2263)).unwrap();
    assert!(within(92.0));
    assert!(!within(91.0));
}

/// `ST_3DDWithin` counts the Z gap: 30 m apart in plan, 40 m in Z.
#[test]
fn dwithin_3d_counts_z() {
    let srid = Srid::new(32618).unwrap();
    let at = |x: f64, z: f64| {
        SridGeometry::with_ordinates(
            srid,
            Geometry::point(x, 0.0),
            Ordinates::new(Some(vec![z]), None),
        )
        .unwrap()
    };
    let (a, b) = (at(0.0, 0.0), at(30.0, 40.0));
    let within =
        |m: f64| apply_predicate(&SpatialPredicate::DWithin3D, &a, &b, m, &metric(32618)).unwrap();
    assert!(within(50.0));
    assert!(!within(49.9));
    assert!(apply_predicate(&SpatialPredicate::DWithin, &a, &b, 30.0, &metric(32618)).unwrap());
}

/// An EMPTY stored geometry matches no predicate.
#[test]
fn empty_matches_nothing() {
    let q = SridGeometry::wgs84(Geometry::point(0.0, 0.0));
    let empty = SridGeometry::wgs84(Geometry::empty_point());
    for predicate in [
        SpatialPredicate::DWithin,
        SpatialPredicate::DWithin3D,
        SpatialPredicate::Contains,
        SpatialPredicate::Intersects,
        SpatialPredicate::Within,
    ] {
        assert!(!apply_predicate(&predicate, &q, &empty, 1e9, &metric(4326)).unwrap());
    }
}

/// A document row lacking its identity column gains its storage identity. A
/// columnar-family row has none and gains no column.
#[test]
fn projection_injects_only_a_storage_identity() {
    let doc = Value::Object([("v".to_string(), Value::Integer(1))].into_iter().collect());
    let document = project_doc(&doc, Some("0000000a"), &[], "id");
    assert_eq!(document.get("id"), Some(&Value::String("0000000a".into())));
    assert_eq!(project_doc(&doc, None, &[], "id"), doc);
    assert_eq!(project_doc(&doc, None, &["v".to_string()], "id"), doc);
}
