use super::Error;

/// An input vector of the wrong width is the caller's data error; stored
/// data of the wrong width is corruption.
#[test]
fn vector_dimension_errors_classify_by_source() {
    use nodedb_vector::error::VectorError;
    let input: Error = VectorError::DimensionMismatch {
        expected: 3,
        got: 2,
    }
    .into();
    match input {
        Error::DataException { detail } => {
            assert_eq!(detail, "vector dimension mismatch: expected 3, got 2");
        }
        other => panic!("expected Error::DataException, got {other:?}"),
    }
    let stored: Error = VectorError::StoredDimensionMismatch {
        expected: 3,
        got: 2,
    }
    .into();
    assert!(
        matches!(stored, Error::SegmentCorrupted { .. }),
        "{stored:?}"
    );
}
