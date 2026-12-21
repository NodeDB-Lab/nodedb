use super::*;

#[test]
fn round_trips_vector_and_sidecar() {
    let row = StagedVectorRow {
        vector: vec![0.5, -1.0, 2.0],
        sidecar: vec![0x80],
    };
    let bytes = row.to_bytes().expect("encode");
    assert_eq!(StagedVectorRow::from_bytes(&bytes).expect("decode"), row);
}

#[test]
fn garbage_is_an_error_not_an_empty_row() {
    assert!(StagedVectorRow::from_bytes(&[0xc1, 0xff]).is_err());
}
