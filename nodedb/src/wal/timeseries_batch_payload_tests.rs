use super::*;

#[test]
fn a_timeseries_record_requires_its_exact_write_policy() {
    let without_policy = zerompk::to_msgpack_vec(&(
        "timeseries",
        "cpu",
        b"cpu value=1i".to_vec(),
        None::<nodedb_types::sync::wire::SyncProvenance>,
        "ilp",
        1000_i64,
    ))
    .expect("encode incomplete record");
    assert!(decode_batch_record(&without_policy).is_err());
    let policy = nodedb_types::RlsWriteCheck::Predicate(vec![1, 2, 3]);
    let encoded = crate::control::server::wal_dispatch::encode_timeseries_ingest_payload(
        crate::control::server::wal_dispatch::TimeseriesIngestRecord {
            collection: "cpu",
            payload: b"cpu value=1i",
            provenance: None,
            format: "ilp",
            default_timestamp_ms: 1000,
            rls_write_check: &policy,
        },
    )
    .expect("encode record");
    assert_eq!(
        decode_batch_record(&encoded)
            .expect("decode current record")
            .rls_write_check,
        policy
    );
}
