use super::*;

#[test]
fn consume_stream_rejects_database_mismatch() {
    assert!(matches!(
        reject_consume_database_mismatch(DatabaseId::new(7), DatabaseId::new(8)),
        Err(TypedClusterError::Internal { .. })
    ));
}

#[test]
fn consume_stream_rejects_duplicate_caller_offsets() {
    assert!(matches!(
        crate::event::cdc::consume::decode_remote_committed_offsets(&[(3, 0, 7, 1), (3, 0, 8, 1)]),
        Err(crate::event::cdc::consume::ConsumeError::InvalidRemoteOffsets(_))
    ));
}
