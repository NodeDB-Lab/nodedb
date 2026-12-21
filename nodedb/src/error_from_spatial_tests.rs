use super::*;

#[test]
fn parse_faults_are_data_exceptions() {
    let e = nodedb_spatial::geometry_from_text("POINT(", nodedb_spatial::SridCheck::Syntax)
        .expect_err("malformed");
    assert!(matches!(Error::from(e), Error::DataException { .. }));
    let undefined =
        nodedb_spatial::SpatialError::Srid(nodedb_crs::UnknownSrid::Undefined { code: 999 });
    assert!(matches!(Error::from(undefined), Error::UnknownSrid { .. }));
}
