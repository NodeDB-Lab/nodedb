use super::*;
use crate::control::server::shared::ddl::neutral::dsl::options::IndexStatement;

fn parse(sql: &str) -> Result<IndexStatement, DdlError> {
    parse_index_statement(sql, LEADING, &HEADER, OPTIONS, CONTEXT)
}

#[test]
fn documented_fields_form_is_accepted() {
    let stmt = parse("CREATE SPATIAL INDEX ON restaurants FIELDS location").unwrap();
    assert_eq!(stmt.header.collection, "restaurants");
    assert_eq!(stmt.header.column(), "location");
    assert_eq!(stmt.header.name, PLACEHOLDER_NAME);
}

#[test]
fn documented_unnamed_paren_form_is_accepted() {
    let stmt = parse("CREATE SPATIAL INDEX ON locations(geom) USING RTREE").unwrap();
    assert_eq!(stmt.header.collection, "locations");
    assert_eq!(stmt.header.column(), "geom");
    assert_eq!(stmt.options.text("USING"), Some("RTREE"));
}

#[test]
fn named_form_still_parses() {
    let stmt = parse("CREATE SPATIAL INDEX idx_geo ON locations (geom)").unwrap();
    assert_eq!(stmt.header.name, "idx_geo");
}

#[test]
fn unknown_index_type_is_rejected() {
    let opts = parse("CREATE SPATIAL INDEX ON l(geom) USING QUADTREE").unwrap();
    let err = closed_set(
        opts.options.text("USING").unwrap(),
        KNOWN_INDEX_TYPES,
        "index type",
        CONTEXT,
    )
    .unwrap_err();
    assert!(err.message.to_lowercase().contains("quadtree"));
}

#[test]
fn non_numeric_precision_is_rejected() {
    assert!(parse("CREATE SPATIAL INDEX ON l(geom) USING GEOHASH PRECISION high").is_err());
}

#[test]
fn unrecognized_trailing_tokens_are_rejected() {
    assert!(parse("CREATE SPATIAL INDEX ON l(geom) WITH (index = 'rtree')").is_err());
}

#[test]
fn geohash_defaults_to_a_stated_precision() {
    assert_eq!(
        resolve_precision("geohash", None).unwrap(),
        Some(DEFAULT_GEOHASH_PRECISION)
    );
}

#[test]
fn out_of_range_precision_is_rejected_not_clamped() {
    assert!(resolve_precision("geohash", Some(99)).is_err());
    assert!(resolve_precision("geohash", Some(0)).is_err());
    assert_eq!(resolve_precision("geohash", Some(12)).unwrap(), Some(12));
}

#[test]
fn precision_on_an_rtree_is_rejected() {
    assert!(resolve_precision("rtree", Some(6)).is_err());
    assert_eq!(resolve_precision("rtree", None).unwrap(), None);
}
