use super::*;

fn sample_ops() -> Vec<RedoSubRecord> {
    vec![
        RedoSubRecord {
            record_type: nodedb_wal::record::RecordType::Put as u32,
            payload: vec![1, 2, 3, 4],
        },
        RedoSubRecord {
            record_type: nodedb_wal::record::RecordType::VectorPut as u32,
            payload: vec![9, 8, 7],
        },
    ]
}

#[test]
fn roundtrip_without_calvin_stamp() {
    let record = RedoRecord {
        version: 1,
        ops: sample_ops(),
        calvin_stamp: None,
        cross_shard_applied: None,
        row_sources: Vec::new(),
        publishes: Vec::new(),
        row_changes: Vec::new(),
        user_roles: Vec::new(),
        sum_targets: Vec::new(),
        pins: Default::default(),
    };
    let bytes = record.to_bytes().expect("encode");
    let decoded = RedoRecord::from_bytes(&bytes).expect("decode");
    assert_eq!(decoded, record);
    assert!(decoded.calvin_stamp.is_none());
}

#[test]
fn roundtrip_with_publishes() {
    let record = RedoRecord {
        version: 1,
        ops: Vec::new(),
        calvin_stamp: None,
        cross_shard_applied: None,
        row_sources: Vec::new(),
        publishes: vec![RedoPublish {
            owner: "trigger/1/audit".into(),
            database_id: 1,
            tenant_id: 1,
            topic: "orders_feed".into(),
            payload: "created".into(),
            metadata_floor: 12,
            position: Some(PublishPosition {
                partition: 3,
                epoch: 0,
                index: 41,
            }),
        }],
        row_changes: Vec::new(),
        user_roles: Vec::new(),
        sum_targets: Vec::new(),
        pins: Default::default(),
    };
    let bytes = record.to_bytes().expect("encode");
    assert_eq!(RedoRecord::from_bytes(&bytes).expect("decode"), record);
    let carried = RedoPublish::encode_all(&record.publishes).expect("encode publishes");
    assert_eq!(
        RedoPublish::decode_all(&carried).expect("decode publishes"),
        record.publishes
    );
    assert!(
        RedoPublish::encode_all(&[])
            .expect("encode none")
            .is_empty()
    );
    assert!(
        RedoPublish::decode_all(&[])
            .expect("decode none")
            .is_empty()
    );
}

#[test]
fn roundtrip_with_calvin_stamp() {
    let record = RedoRecord {
        version: 1,
        ops: sample_ops(),
        calvin_stamp: Some(CalvinStamp {
            epoch: 42,
            position: 7,
            vshard_id: 3,
            mirror_database: Some(1024),
        }),
        cross_shard_applied: None,
        row_sources: Vec::new(),
        publishes: Vec::new(),
        row_changes: Vec::new(),
        user_roles: Vec::new(),
        sum_targets: Vec::new(),
        pins: Default::default(),
    };
    let bytes = record.to_bytes().expect("encode");
    let decoded = RedoRecord::from_bytes(&bytes).expect("decode");
    assert_eq!(decoded, record);
    let stamp = decoded.calvin_stamp.expect("stamp present");
    assert_eq!(stamp.epoch, 42);
    assert_eq!(stamp.position, 7);
    assert_eq!(stamp.vshard_id, 3);
}

/// A record map carrying only `version` and `ops` fails to decode.
#[test]
fn a_record_missing_fields_is_refused() {
    #[derive(Serialize, zerompk::ToMessagePack)]
    #[msgpack(map)]
    struct PartialRedoRecord {
        version: u16,
        ops: Vec<RedoSubRecord>,
    }

    let partial = PartialRedoRecord {
        version: 1,
        ops: sample_ops(),
    };
    let bytes = zerompk::to_msgpack_vec(&partial).expect("encode partial");
    assert!(RedoRecord::from_bytes(&bytes).is_err());
}

/// The committing identity's roles survive the encoding every replica
/// decodes.
#[test]
fn roundtrip_with_user_roles() {
    let record = RedoRecord {
        version: 1,
        ops: sample_ops(),
        calvin_stamp: None,
        cross_shard_applied: None,
        row_sources: Vec::new(),
        publishes: Vec::new(),
        row_changes: Vec::new(),
        user_roles: vec!["approver".into(), "readwrite".into()],
        sum_targets: Vec::new(),
        pins: Default::default(),
    };
    let bytes = record.to_bytes().expect("encode");
    assert_eq!(RedoRecord::from_bytes(&bytes).expect("decode"), record);
}

#[test]
fn roundtrip_with_row_sources() {
    let record = RedoRecord {
        version: 1,
        ops: sample_ops(),
        calvin_stamp: None,
        cross_shard_applied: None,
        row_sources: vec![super::super::row_sources::RedoRowSource {
            collection: "orders".into(),
            event_source: crate::event::EventSource::Trigger.wal_code(),
            rows: vec!["o-body".into()],
        }],
        publishes: Vec::new(),
        row_changes: Vec::new(),
        user_roles: Vec::new(),
        sum_targets: Vec::new(),
        pins: Default::default(),
    };
    let bytes = record.to_bytes().expect("encode");
    assert_eq!(RedoRecord::from_bytes(&bytes).expect("decode"), record);
}

#[test]
fn roundtrip_with_cross_shard_applied_key() {
    let record = RedoRecord {
        version: 1,
        ops: sample_ops(),
        calvin_stamp: None,
        cross_shard_applied: Some(CrossShardAppliedKey {
            source_vshard: 3,
            source_lsn: 100,
            source_sequence: 7,
            origin: "trigger/1/audit".into(),
        }),
        row_sources: Vec::new(),
        publishes: Vec::new(),
        row_changes: Vec::new(),
        user_roles: Vec::new(),
        sum_targets: Vec::new(),
        pins: Default::default(),
    };
    let bytes = record.to_bytes().expect("encode");
    assert_eq!(RedoRecord::from_bytes(&bytes).expect("decode"), record);
}

/// The sum targets a whole record's WAL copy carries decode to the same
/// targets on every replica and at every restart.
#[test]
fn roundtrip_with_sum_targets() {
    use nodedb_physical::physical_plan::{RedoSumTargets, ResolvedSumTarget};
    let record = RedoRecord {
        version: 1,
        ops: sample_ops(),
        calvin_stamp: None,
        cross_shard_applied: None,
        row_sources: Vec::new(),
        publishes: Vec::new(),
        row_changes: Vec::new(),
        user_roles: Vec::new(),
        sum_targets: vec![RedoSumTargets {
            collection: "charges".into(),
            resolved: vec![ResolvedSumTarget::new(
                "balances",
                "a1",
                nodedb_types::Surrogate::new(42),
            )],
        }],
        pins: Default::default(),
    };
    let bytes = record.to_bytes().expect("encode");
    assert_eq!(RedoRecord::from_bytes(&bytes).expect("decode"), record);
}

/// The pins a whole record's WAL copy carries decode to the same pins
/// on every replica and at every restart.
#[test]
fn roundtrip_with_pins() {
    use nodedb_physical::physical_plan::{ConfigPin, ConfigPinKey, CrsPin, RedoPins};
    let record = RedoRecord {
        version: 1,
        ops: sample_ops(),
        calvin_stamp: None,
        cross_shard_applied: None,
        row_sources: Vec::new(),
        publishes: Vec::new(),
        row_changes: Vec::new(),
        user_roles: Vec::new(),
        sum_targets: Vec::new(),
        pins: RedoPins {
            configs: vec![std::sync::Arc::new(ConfigPin {
                key: ConfigPinKey {
                    database_id: nodedb_types::DatabaseId::new(7),
                    tenant_id: nodedb_types::TenantId::new(1),
                    collection: "7/orders".into(),
                },
                digest: 99,
                wire: vec![0x93, 0x01, 0x02, 0x03].into(),
            })],
            crs: Some(std::sync::Arc::new(CrsPin {
                digest: 5,
                bytes: vec![0x90].into(),
            })),
        },
    };
    let bytes = record.to_bytes().expect("encode");
    assert_eq!(RedoRecord::from_bytes(&bytes).expect("decode"), record);
}
