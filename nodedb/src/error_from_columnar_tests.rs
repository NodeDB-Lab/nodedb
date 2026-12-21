use super::*;

#[test]
fn a_value_the_column_cannot_hold_is_a_bad_request() {
    let e = Error::from(ColumnarError::TypeMismatch {
        column: "v".into(),
        expected: "Decimal".into(),
    });
    assert!(matches!(e, Error::BadRequest { ref detail } if detail.contains("'v'")));
    assert!(matches!(
        Error::from(ColumnarError::MissingPrimaryKey),
        Error::BadRequest { .. }
    ));
}

#[test]
fn constraint_breaks_keep_their_constraint() {
    let e = Error::from(ColumnarError::NullViolation("v".into()));
    assert!(
        matches!(e, Error::RejectedConstraint { ref constraint, .. } if constraint == "not_null")
    );
    let e = Error::from(ColumnarError::DuplicatePrimaryKey);
    assert!(
        matches!(e, Error::RejectedConstraint { ref constraint, .. } if constraint == "unique")
    );
}

#[test]
fn a_corrupt_cell_is_segment_corruption() {
    let e = Error::from(ColumnarError::MemtableCellCorrupt {
        column: "v".into(),
        row: 0,
        reason: "JSON cell is not MessagePack".into(),
    });
    assert!(matches!(e, Error::SegmentCorrupted { ref detail } if detail.contains("'v'")));
    let e = Error::from(ColumnarError::Corruption {
        segment_id: None,
        reason: "bad cell".into(),
        offset: None,
    });
    assert!(matches!(e, Error::SegmentCorrupted { .. }));
}

#[test]
fn an_engine_fault_is_a_storage_error() {
    let e = Error::from(ColumnarError::EmptyMemtable);
    assert!(matches!(e, Error::Storage { ref engine, .. } if engine == "columnar"));
}
