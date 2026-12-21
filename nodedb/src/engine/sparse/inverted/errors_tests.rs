use super::*;

/// An over-long term is the caller's input, not a storage fault.
#[test]
fn an_over_long_term_is_a_limit_refusal() {
    let term: nodedb_fts::FtsIndexError<crate::Error> = nodedb_fts::FtsIndexError::TermTooLong {
        len: 70_000,
        max: 65_535,
    };
    assert!(matches!(
        fts_index_err(term),
        crate::Error::LimitExceeded {
            limit_name: "fts_term_length",
            value: 70_000,
            max: 65_535,
        }
    ));
}

/// A corrupt or missing segment is on-disk corruption, not a generic
/// storage fault.
#[test]
fn a_corrupt_segment_is_segment_corruption() {
    let corrupt: nodedb_fts::FtsIndexError<crate::Error> =
        nodedb_fts::FtsIndexError::CorruptSegment {
            segment_id: "L0:0000000000000001".into(),
            source: nodedb_fts::lsm::segment::error::SegmentError::Truncated,
        };
    assert!(matches!(
        fts_index_err(corrupt),
        crate::Error::SegmentCorrupted { ref detail } if detail.contains("L0:0000000000000001")
    ));
    let missing: nodedb_fts::FtsIndexError<crate::Error> =
        nodedb_fts::FtsIndexError::MissingSegment {
            segment_id: "L0:0000000000000002".into(),
        };
    assert!(matches!(
        fts_index_err(missing),
        crate::Error::SegmentCorrupted { .. }
    ));
}
