use super::*;
use crate::bridge::envelope::PhysicalPlan;
use crate::control::wal_replication::decode;
use crate::control::wal_replication::types::MirrorCalvinFloor;
use crate::types::{DatabaseId, TenantId, VShardId};
use nodedb_physical::physical_plan::DocumentOp;
use nodedb_types::{QualifiedCollection, Surrogate};

/// Decide + encode in one call, so each test names only the plan it encodes.
fn to_replicated_entry(
    tenant_id: TenantId,
    database_id: DatabaseId,
    vshard_id: VShardId,
    plan: &PhysicalPlan,
) -> crate::Result<Option<ReplicatedEntry>> {
    let write = crate::control::wal_replication::ReplicableWrite::decide_for_replication(plan)?;
    crate::control::wal_replication::encode::to_replicated_entry(
        tenant_id,
        database_id,
        vshard_id,
        &write,
    )
}

#[test]
fn replicated_entry_roundtrip() {
    let entry = ReplicatedEntry::new(
        1,
        0,
        42,
        ReplicatedWrite::PointPut {
            collection: "users".into(),
            document_id: "u1".into(),
            value: b"alice".to_vec(),
            surrogate: 1,
            resolved_sum_targets: Vec::new(),
            returning: None,
            rls_filters: Vec::new(),
            rls_write_check: nodedb_types::RlsWriteCheck::NoPolicyApplies,
            valid_time: nodedb_physical::physical_plan::ValidTimeChange {
                from_ms: Some(100),
                until_ms: None,
            },
        },
    );
    let original_key = entry.idempotency_key;
    assert_ne!(original_key, 0, "idempotency_key must be non-zero");

    let bytes = entry.to_bytes();
    let decoded = ReplicatedEntry::from_bytes(&bytes).unwrap();
    assert_eq!(decoded.tenant_id, 1);
    assert_eq!(decoded.vshard_id, 42);
    assert_eq!(
        decoded.idempotency_key, original_key,
        "idempotency_key roundtrip"
    );
    match decoded.write {
        ReplicatedWrite::PointPut {
            collection,
            document_id,
            value,
            surrogate,
            resolved_sum_targets,
            returning,
            rls_filters,
            rls_write_check,
            valid_time,
        } => {
            assert_eq!(collection, "users");
            assert_eq!(document_id, "u1");
            assert_eq!(value, b"alice");
            assert_eq!(surrogate, 1);
            assert!(resolved_sum_targets.is_empty());
            assert_eq!(returning, None);
            assert!(rls_filters.is_empty());
            assert_eq!(
                rls_write_check,
                nodedb_types::RlsWriteCheck::NoPolicyApplies
            );
            assert_eq!(valid_time.from_ms, Some(100));
            assert_eq!(valid_time.until_ms, None);
        }
        other => panic!("expected PointPut, got {other:?}"),
    }
}

#[test]
fn the_mirror_stamp_roundtrips_and_names_the_database() {
    let write = ReplicatedWrite::MirrorSeal {
        last: true,
        calvin_floors: vec![MirrorCalvinFloor {
            vshard: 3,
            epoch: 9,
        }],
    };
    let mut entry = ReplicatedEntry::new(1, 1024, 3, write);
    assert_eq!(entry.mirror_database(), None);
    let stamp = nodedb_types::MirrorEntryStamp {
        source_group: 2,
        source_index: 40,
        cut: 5,
        epoch: 7,
    };
    entry.mirror = Some(stamp);
    let decoded = ReplicatedEntry::from_bytes(&entry.to_bytes()).expect("decode");
    assert_eq!(decoded.mirror, Some(stamp));
    assert_eq!(decoded.mirror_database(), Some(1024));
    match decoded.write {
        ReplicatedWrite::MirrorSeal {
            last,
            calvin_floors,
        } => {
            assert!(last);
            assert_eq!(
                calvin_floors,
                vec![MirrorCalvinFloor {
                    vshard: 3,
                    epoch: 9,
                }]
            );
        }
        other => panic!("expected MirrorSeal, got {other:?}"),
    }
}

#[test]
fn the_event_source_roundtrips_and_defaults_to_user() {
    let write = ReplicatedWrite::CutBarrier {
        hlc: 7,
        restore_point: 0,
        capture: None,
        mirror: None,
    };
    let plain = ReplicatedEntry::new(1, 0, 3, write.clone());
    assert_eq!(plain.event_source, ReplicatedEventSource::User);

    let restored =
        ReplicatedEntry::new(1, 0, 3, write).with_event_source(crate::event::EventSource::Restore);
    let decoded = ReplicatedEntry::from_bytes(&restored.to_bytes()).expect("decode");
    assert_eq!(decoded.event_source, ReplicatedEventSource::Restore);
    assert_eq!(
        crate::event::EventSource::from(decoded.event_source),
        crate::event::EventSource::Restore
    );
}

#[test]
fn non_default_database_id_roundtrips_through_encode_decode() {
    let tenant = TenantId::new(1);
    let database = DatabaseId::new(1024);
    let vshard = VShardId::new(0);

    let plan = PhysicalPlan::Document(DocumentOp::PointPut {
        collection: QualifiedCollection::new(database, "c"),
        document_id: "d".into(),
        value: vec![1, 2, 3],
        surrogate: Surrogate::new(1),
        pk_bytes: Vec::new(),
        returning: None,
        rls_filters: Vec::new(),
        resolved_sum_targets: Vec::new(),
        rls_write_check: nodedb_types::RlsWriteCheck::NoPolicyApplies,
        valid_time: Default::default(),
        expected_version: None,
    });

    let entry = to_replicated_entry(tenant, database, vshard, &plan)
        .expect("encode must not error")
        .expect("PointPut should produce a ReplicatedEntry");
    assert_eq!(entry.database_id, database.as_u64());

    let bytes = entry.to_bytes();
    let decoded_entry = ReplicatedEntry::from_bytes(&bytes).expect("decode failed");
    assert_eq!(
        decoded_entry.database_id,
        database.as_u64(),
        "database_id must survive the byte round-trip"
    );

    let (_, _, decoded_plan, _) = decode::decode_replicated_entry(&bytes)
        .expect("decode_replicated_entry error")
        .expect("decode_replicated_entry returned None");
    match decoded_plan {
        PhysicalPlan::Document(DocumentOp::PointPut { collection, .. }) => {
            assert_eq!(collection.as_str(), "1024/c");
        }
        other => panic!("expected Document(PointPut), got {other:?}"),
    }
}
