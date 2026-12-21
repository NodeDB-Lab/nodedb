use super::parse_direction;
use crate::engine::graph::edge_store::Direction;

/// A native read without a limit plans no row cap: the columnar,
/// timeseries, document, spatial, and recursive builders once planned a
/// default of 100 to 10,000 rows and silently returned that prefix.
#[test]
fn an_absent_limit_reads_every_row() {
    let fields = nodedb_types::protocol::TextFields::default();
    assert_eq!(super::requested_limit(&fields).unwrap(), usize::MAX);
    let fields = nodedb_types::protocol::TextFields {
        limit: Some(10_500),
        ..Default::default()
    };
    assert_eq!(super::requested_limit(&fields).unwrap(), 10_500);
}

#[test]
fn an_absent_direction_is_out() {
    assert_eq!(parse_direction(None).unwrap(), Direction::Out);
}

#[test]
fn a_known_direction_parses_in_any_case() {
    assert_eq!(parse_direction(Some("IN")).unwrap(), Direction::In);
    assert_eq!(parse_direction(Some("both")).unwrap(), Direction::Both);
}

#[test]
fn an_unknown_direction_is_a_bad_request_naming_it() {
    match parse_direction(Some("sideways")) {
        Err(crate::Error::BadRequest { detail }) => {
            assert!(detail.contains("'sideways'"), "{detail}");
        }
        other => panic!("expected a bad request, got {other:?}"),
    }
}
