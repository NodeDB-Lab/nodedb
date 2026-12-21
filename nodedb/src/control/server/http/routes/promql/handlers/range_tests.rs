use super::*;

fn params(query: &str) -> PromParams {
    PromParams::from_request(Some(query), &HeaderMap::new(), &[]).unwrap()
}

#[test]
fn valid_range_parses() {
    let q = parse_range_query(&params("query=up&start=0&end=30&step=15"), 100).unwrap();
    assert_eq!((q.start_ms, q.end_ms, q.step_ms), (0, 30_000, 15_000));
}

#[test]
fn too_many_points_is_refused() {
    let err = parse_range_query(&params("query=up&start=0&end=100&step=1"), 10).unwrap_err();
    assert!(matches!(err, PromqlError::TooManyPoints { limit: 10 }));
    let huge = parse_range_query(
        &params("query=up&start=-9000000000000000&end=9000000000000000&step=1"),
        100,
    )
    .unwrap_err();
    assert!(matches!(huge, PromqlError::TooManyPoints { limit: 100 }));
}

#[test]
fn bad_step_and_reversed_range_are_refused() {
    assert!(parse_range_query(&params("query=up&start=0&end=30&step=x"), 100).is_err());
    assert!(parse_range_query(&params("query=up&start=30&end=0&step=1"), 100).is_err());
    assert!(parse_range_query(&params("query=up&end=0&step=1"), 100).is_err());
}
