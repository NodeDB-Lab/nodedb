use super::*;

fn document(document_id: &str, surrogate: u32) -> CrdtDeltaTarget {
    CrdtDeltaTarget::document(document_id.into(), Surrogate::new(surrogate))
        .expect("bound document target")
}

#[test]
fn signed_shape_round_trips_authenticated_signing_admission() {
    let payload = CrdtDeltaWalPayload::new(
        vec![8, 9],
        "docs".into(),
        None,
        Some([0x11; 32]),
        document("doc-2", 43),
    )
    .with_signing(CrdtDeltaSigning {
        auth_user_id: 7,
        auth_device_id: 9,
        auth_seq_no: 11,
        delta_signature: [0x22; 32],
        required: true,
    });
    let decoded =
        CrdtDeltaWalPayload::decode(&payload.encode().expect("encode")).expect("decode signed");
    assert_eq!(decoded, payload);
}

#[test]
fn signed_shape_round_trips_an_interval_only_record() {
    let payload = CrdtDeltaWalPayload::new(
        Vec::new(),
        "docs".into(),
        None,
        Some([0x33; 32]),
        document("doc-3", 44),
    )
    .with_signing(CrdtDeltaSigning {
        auth_user_id: 7,
        auth_device_id: 9,
        auth_seq_no: 12,
        delta_signature: [0; 32],
        required: false,
    })
    .with_valid_time(ValidTimeChange {
        from_ms: Some(100),
        until_ms: Some(300),
    })
    .with_interval_only(true);
    let decoded = CrdtDeltaWalPayload::decode(&payload.encode().expect("encode")).expect("decode");
    assert!(decoded.interval_only);
    assert_eq!(decoded, payload);
}

#[test]
fn unsigned_shape_round_trips_fenced_projection_identity() {
    let payload = CrdtDeltaWalPayload::new(
        vec![3, 4],
        "docs".into(),
        None,
        Some([0xa5; 32]),
        document("doc-1", 42),
    );
    let decoded =
        CrdtDeltaWalPayload::decode(&payload.encode().expect("encode")).expect("decode unsigned");
    assert_eq!(decoded, payload);
}

#[test]
fn a_snapshot_import_round_trips_without_row_identity() {
    let payload = CrdtDeltaWalPayload::new(
        vec![5],
        "docs".into(),
        None,
        None,
        CrdtDeltaTarget::Collection,
    );
    let decoded =
        CrdtDeltaWalPayload::decode(&payload.encode().expect("encode")).expect("decode unsigned");
    assert_eq!(decoded.target, CrdtDeltaTarget::Collection);
}

#[test]
fn the_producing_peer_round_trips_in_both_shapes() {
    let unsigned = CrdtDeltaWalPayload::new(vec![1], "docs".into(), None, None, document("d", 1))
        .with_peer_id(0xFEED);
    let decoded =
        CrdtDeltaWalPayload::decode(&unsigned.encode().expect("encode")).expect("decode unsigned");
    assert_eq!(decoded.peer_id, 0xFEED);

    let signed = unsigned.clone().with_signing(CrdtDeltaSigning {
        auth_user_id: 1,
        auth_device_id: 2,
        auth_seq_no: 3,
        delta_signature: [4; 32],
        required: true,
    });
    let decoded =
        CrdtDeltaWalPayload::decode(&signed.encode().expect("encode")).expect("decode signed");
    assert_eq!(decoded.peer_id, 0xFEED);
}

/// Replay stamps the projected version with the interval the live apply
/// used, so both shapes keep it.
#[test]
fn the_valid_time_round_trips_in_both_shapes() {
    let interval = ValidTimeChange {
        from_ms: Some(100),
        until_ms: Some(200),
    };
    let unsigned = CrdtDeltaWalPayload::new(vec![1], "docs".into(), None, None, document("d", 1))
        .with_valid_time(interval);
    let decoded =
        CrdtDeltaWalPayload::decode(&unsigned.encode().expect("encode")).expect("decode unsigned");
    assert_eq!(decoded.valid_time, interval);

    let signed = unsigned.with_signing(CrdtDeltaSigning {
        auth_user_id: 1,
        auth_device_id: 2,
        auth_seq_no: 3,
        delta_signature: [4; 32],
        required: true,
    });
    let decoded =
        CrdtDeltaWalPayload::decode(&signed.encode().expect("encode")).expect("decode signed");
    assert_eq!(decoded.valid_time, interval);
}

#[test]
fn a_document_target_refuses_the_unbound_surrogate() {
    assert!(matches!(
        CrdtDeltaTarget::document("doc".into(), Surrogate::ZERO),
        Err(CrdtDeltaWalError::UnboundDocument { .. })
    ));
}

/// An unsigned record carrying a zero surrogate, or only half of a document
/// target, is refused on decode instead of replaying without identity.
#[test]
fn identity_less_document_records_are_refused_on_decode() {
    let wire = |document_id: Option<&str>, surrogate: Option<u32>| {
        zerompk::to_msgpack_vec(&CrdtDeltaWalPayloadUnsigned {
            version: CRDT_DELTA_WAL_FORMAT_VERSION,
            shape: CRDT_DELTA_SHAPE_UNSIGNED,
            bytes: vec![1],
            collection: "docs".into(),
            provenance: None,
            expected_frontier_digest: None,
            document_id: document_id.map(str::to_owned),
            surrogate,
            peer_id: 0,
            valid_time: ValidTimeChange::default(),
            interval_only: false,
        })
        .expect("encode")
    };
    assert!(matches!(
        CrdtDeltaWalPayload::decode(&wire(Some("doc"), Some(0))),
        Err(CrdtDeltaWalError::UnboundDocument { .. })
    ));
    assert!(matches!(
        CrdtDeltaWalPayload::decode(&wire(Some("doc"), None)),
        Err(CrdtDeltaWalError::PartialTarget { .. })
    ));
    assert!(matches!(
        CrdtDeltaWalPayload::decode(&wire(None, Some(7))),
        Err(CrdtDeltaWalError::PartialTarget { .. })
    ));
}

/// A payload at another format version is refused.
#[test]
fn another_format_version_is_refused() {
    let wire = zerompk::to_msgpack_vec(&CrdtDeltaWalPayloadUnsigned {
        version: CRDT_DELTA_WAL_FORMAT_VERSION + 1,
        shape: CRDT_DELTA_SHAPE_UNSIGNED,
        bytes: vec![1],
        collection: "docs".into(),
        provenance: None,
        expected_frontier_digest: None,
        document_id: Some("doc".into()),
        surrogate: Some(7),
        peer_id: 0,
        valid_time: ValidTimeChange::default(),
        interval_only: false,
    })
    .expect("encode");
    assert!(matches!(
        CrdtDeltaWalPayload::decode(&wire),
        Err(CrdtDeltaWalError::UnknownShape)
    ));
}

/// An unsigned payload stamped with the signed shape tag is refused.
#[test]
fn a_mismatched_shape_tag_is_refused() {
    let wire = zerompk::to_msgpack_vec(&CrdtDeltaWalPayloadUnsigned {
        version: CRDT_DELTA_WAL_FORMAT_VERSION,
        shape: CRDT_DELTA_SHAPE_SIGNED,
        bytes: vec![1],
        collection: "docs".into(),
        provenance: None,
        expected_frontier_digest: None,
        document_id: Some("doc".into()),
        surrogate: Some(7),
        peer_id: 0,
        valid_time: ValidTimeChange::default(),
        interval_only: false,
    })
    .expect("encode");
    assert!(matches!(
        CrdtDeltaWalPayload::decode(&wire),
        Err(CrdtDeltaWalError::UnknownShape)
    ));
}

/// A three-field shape with no surrogate decodes to no current shape.
#[test]
fn foreign_shapes_are_refused() {
    #[derive(zerompk::ToMessagePack)]
    struct RetiredPayload {
        bytes: Vec<u8>,
        collection: Option<String>,
        provenance: Option<SyncProvenance>,
    }
    let bytes = zerompk::to_msgpack_vec(&RetiredPayload {
        bytes: vec![1, 2],
        collection: Some("docs".into()),
        provenance: None,
    })
    .expect("encode");
    assert!(matches!(
        CrdtDeltaWalPayload::decode(&bytes),
        Err(CrdtDeltaWalError::UnknownShape)
    ));
}
