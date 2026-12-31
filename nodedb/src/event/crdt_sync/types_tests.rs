use super::*;

#[test]
fn outbound_delta_roundtrip() {
    let delta = OutboundDelta {
        database_id: DatabaseId::new(7),
        collection: "orders".into(),
        document_id: "o-123".into(),
        payload: vec![1, 2, 3, 4],
        prior_payload: Some(vec![5, 6]),
        audience: DeltaAudience::Subscribers,
        op: DeltaOp::Upsert,
        valid_interval: (100, 200),
        lsn: 1500,
        record_lsn: Some(1500),
        tenant_id: 1,
        peer_id: 42,
        sequence: 7,
        crdt_bytes: Vec::new(),
    };
    let bytes = zerompk::to_msgpack_vec(&delta).unwrap();
    let decoded: OutboundDelta = zerompk::from_msgpack(&bytes).unwrap();
    assert_eq!(decoded.database_id, DatabaseId::new(7));
    assert_eq!(decoded.collection, "orders");
    assert_eq!(decoded.lsn, 1500);
    assert_eq!(decoded.record_lsn, Some(1500));
    assert_eq!(decoded.op, DeltaOp::Upsert);
    assert_eq!(decoded.prior_payload, Some(vec![5, 6]));
    assert_eq!(decoded.audience, DeltaAudience::Subscribers);
    assert_eq!(decoded.valid_interval, (100, 200));
}

#[test]
fn delta_op_variants() {
    let upsert = DeltaOp::Upsert;
    let delete = DeltaOp::Delete;
    assert_ne!(upsert, delete);
}

#[test]
fn default_config() {
    let config = DeliveryConfig::default();
    assert_eq!(config.max_queue_per_session, 10_000);
    assert_eq!(config.drain_interval_ms, 50);
}

#[test]
fn definition_families_match_wire_constant() {
    let names: Vec<&str> = DefinitionFamily::ALL
        .into_iter()
        .map(DefinitionFamily::collection)
        .collect();
    assert_eq!(
        names.as_slice(),
        &nodedb_types::sync::wire::DEFINITION_FAMILIES
    );
    for (name, family) in nodedb_types::sync::wire::DEFINITION_FAMILIES
        .into_iter()
        .zip(DefinitionFamily::ALL)
    {
        assert_eq!(DefinitionFamily::from_collection(name), Some(family));
    }
    assert_eq!(DefinitionFamily::from_collection("unknown"), None);
}
