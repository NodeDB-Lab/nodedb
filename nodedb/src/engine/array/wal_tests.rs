use super::*;

fn sample_put_payload() -> ArrayPutPayload {
    ArrayPutPayload {
        array_id: ArrayId::new(nodedb_types::TenantId::new(1), "g"),
        vshard_id: 517,
        cells: vec![ArrayPutCell {
            coord: vec![CoordValue::Int64(1), CoordValue::Int64(2)],
            attrs: vec![CellValue::Int64(99)],
            surrogate: Surrogate::new(1),
            system_from_ms: 1_000,
            valid_from_ms: 1_000,
            valid_until_ms: i64::MAX,
        }],
        provenance: None,
    }
}

#[test]
fn put_payload_roundtrip() {
    let p = sample_put_payload();
    let bytes = zerompk::to_msgpack_vec(&p).unwrap();
    let back: ArrayPutPayload = zerompk::from_msgpack(&bytes).unwrap();
    assert_eq!(p, back);
}

#[test]
fn flush_payload_roundtrip() {
    let p = ArrayFlushPayload {
        array_id: ArrayId::new(nodedb_types::TenantId::new(1), "g"),
        segment_id: "00000001.ndas".into(),
        tile_ids: vec![TileId::snapshot(7)],
        provenance: None,
    };
    let bytes = zerompk::to_msgpack_vec(&p).unwrap();
    let back: ArrayFlushPayload = zerompk::from_msgpack(&bytes).unwrap();
    assert_eq!(p, back);
}

#[test]
fn wal_record_rejects_another_version() {
    let p = sample_put_payload();
    let mut bad = zerompk::to_msgpack_vec(&p).unwrap();
    let bad_version = ARRAY_WAL_FORMAT_VERSION + 1;
    bad.insert(0, bad_version);
    let err = decode_put_with_version(&bad).unwrap_err();
    assert!(
        matches!(err, ArrayError::UnsupportedFormat { version } if version == bad_version),
        "version {bad_version}: expected UnsupportedFormat, got {err:?}"
    );
}

#[test]
fn wal_record_roundtrip() {
    let p = sample_put_payload();
    let encoded = encode_put_with_version(&p).unwrap();
    assert_eq!(encoded[0], ARRAY_WAL_FORMAT_VERSION);
    let decoded = decode_put_with_version(&encoded).unwrap();
    assert_eq!(p, decoded);
}

#[test]
fn spliced_put_matches_the_encoded_payload() {
    let provenances = [
        None,
        Some(SyncProvenance {
            producer_id: 7,
            epoch: 2,
            stream_id: 3,
            seq: 9,
        }),
    ];
    for provenance in provenances {
        let mut p = sample_put_payload();
        p.provenance = provenance;
        let cells = zerompk::to_msgpack_vec(&p.cells).unwrap();
        let spliced = encode_put_spliced(&p.array_id, p.vshard_id, &cells, &p.provenance).unwrap();
        assert_eq!(spliced, encode_put_with_version(&p).unwrap());
        assert_eq!(decode_put_with_version(&spliced).unwrap(), p);
    }
}

#[test]
fn spliced_delete_matches_the_encoded_payload() {
    let payload = ArrayDeletePayload {
        array_id: ArrayId::new(nodedb_types::TenantId::new(1), "g"),
        vshard_id: 33,
        cells: vec![ArrayDeleteCell {
            coord: vec![CoordValue::Int64(5), CoordValue::Int64(7)],
            system_from_ms: 9_000,
            erasure: false,
        }],
        provenance: None,
    };
    let cells = zerompk::to_msgpack_vec(&payload.cells).unwrap();
    let spliced = encode_delete_spliced(
        &payload.array_id,
        payload.vshard_id,
        &cells,
        &payload.provenance,
    )
    .unwrap();
    assert_eq!(spliced, encode_delete_with_version(&payload).unwrap());
    assert_eq!(decode_delete_with_version(&spliced).unwrap(), payload);
}

#[test]
fn delete_cell_erasure_flag_roundtrip() {
    let payload = ArrayDeletePayload {
        array_id: ArrayId::new(nodedb_types::TenantId::new(1), "g"),
        vshard_id: 33,
        cells: vec![ArrayDeleteCell {
            coord: vec![CoordValue::Int64(5), CoordValue::Int64(7)],
            system_from_ms: 9_000,
            erasure: true,
        }],
        provenance: None,
    };
    let encoded = encode_delete_with_version(&payload).unwrap();
    assert_eq!(encoded[0], ARRAY_WAL_FORMAT_VERSION);
    let decoded = decode_delete_with_version(&encoded).unwrap();
    assert!(decoded.cells[0].erasure);
    assert_eq!(decoded.cells[0].system_from_ms, 9_000);
}
