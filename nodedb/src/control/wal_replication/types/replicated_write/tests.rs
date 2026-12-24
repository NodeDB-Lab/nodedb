// SPDX-License-Identifier: BUSL-1.1

use nodedb_physical::physical_plan::ValidTimeChange;

use super::super::replicated_entry::ReplicatedEntry;
use super::super::wire_shapes::{ConstraintChangeOp, ReplicatedSumTarget};
use super::enum_def::ReplicatedWrite;
use crate::wal::RedoStreamId;

#[test]
fn constraint_change_roundtrip() {
    let entry = ReplicatedEntry::new(
        7,
        0,
        3,
        ReplicatedWrite::ConstraintChange {
            collection: "orders".into(),
            op: ConstraintChangeOp::Set,
            constraint_version: 9,
            constraints: vec![vec![1, 2, 3], vec![4, 5, 6]],
        },
    );
    let original_key = entry.idempotency_key;

    let bytes = entry.to_bytes();
    let decoded = ReplicatedEntry::from_bytes(&bytes).expect("decode failed");
    assert_eq!(decoded.tenant_id, 7);
    assert_eq!(decoded.vshard_id, 3);
    assert_eq!(decoded.idempotency_key, original_key);
    match decoded.write {
        ReplicatedWrite::ConstraintChange {
            collection,
            op,
            constraint_version,
            constraints,
        } => {
            assert_eq!(collection, "orders");
            assert_eq!(op, ConstraintChangeOp::Set);
            assert_eq!(constraint_version, 9);
            assert_eq!(constraints, vec![vec![1u8, 2, 3], vec![4u8, 5, 6]]);
        }
        other => panic!("expected ConstraintChange, got {other:?}"),
    }
}

#[test]
fn constraint_change_encoding_is_deterministic() {
    let write = ReplicatedWrite::ConstraintChange {
        collection: "orders".into(),
        op: ConstraintChangeOp::Drop,
        constraint_version: 4,
        constraints: vec![vec![1, 2, 3], vec![4, 5, 6]],
    };
    let a = zerompk::to_msgpack_vec(&write).expect("encode a failed");
    let b = zerompk::to_msgpack_vec(&write).expect("encode b failed");
    assert_eq!(
        a, b,
        "encoding the same ConstraintChange must be byte-identical"
    );
}

#[test]
fn all_write_variants_serialize() {
    let writes = vec![
        ReplicatedWrite::PointPut {
            collection: "c".into(),
            document_id: "d".into(),
            value: vec![1, 2, 3],
            surrogate: 1,
            resolved_sum_targets: vec![ReplicatedSumTarget {
                target_collection: "accounts".into(),
                join_value: "acc-1".into(),
                surrogate: 4242,
            }],
            returning: None,
            rls_filters: Vec::new(),
            rls_write_check: nodedb_types::RlsWriteCheck::NoPolicyApplies,
            valid_time: ValidTimeChange {
                from_ms: Some(100),
                until_ms: Some(200),
            },
        },
        ReplicatedWrite::PointDelete {
            collection: "c".into(),
            document_id: "d".into(),
            surrogate: Some(1),
            resolved_sum_targets: Vec::new(),
            returning: None,
            rls_filters: Vec::new(),
        },
        ReplicatedWrite::VectorInsert {
            collection: "v".into(),
            vector: vec![1.0, 2.0, 3.0],
            dim: 3,
            field_name: "embedding".into(),
            surrogate: 7,
            pk_bytes: Some(b"doc-1".to_vec()),
            provenance: None,
        },
        ReplicatedWrite::CrdtApply {
            collection: "c".into(),
            document_id: "d".into(),
            delta: vec![0xAB],
            peer_id: 7,
            provenance: None,
            constraint_version_required: 0,
            surrogate: 5,
            valid_time: ValidTimeChange::default(),
        },
        ReplicatedWrite::CrdtApplyFenced {
            collection: "c".into(),
            document_id: "d".into(),
            delta: vec![0xAC],
            peer_id: 8,
            provenance: None,
            constraint_version_required: 1,
            expected_frontier_digest: [1; 32],
            surrogate: 6,
            valid_time: ValidTimeChange {
                from_ms: Some(100),
                until_ms: Some(200),
            },
        },
        ReplicatedWrite::EdgePut {
            collection: "col".into(),
            src_id: "a".into(),
            label: "knows".into(),
            dst_id: "b".into(),
            edge_id: String::new(),
            properties: vec![],
            src_surrogate: 10,
            dst_surrogate: 20,
            valid_from_ms: Some(5),
            valid_until_ms: Some(9),
        },
        ReplicatedWrite::EdgeDelete {
            collection: "col".into(),
            src_id: "a".into(),
            label: "knows".into(),
            dst_id: "b".into(),
            edge_id: String::new(),
            src_surrogate: 10,
            dst_surrogate: 20,
            precondition: nodedb_physical::physical_plan::EdgePrecondition::Holds(vec![0x80]),
        },
        ReplicatedWrite::ArrayOp {
            array: "genome".into(),
            op_bytes: vec![0xde, 0xad],
            cell_surrogate: Some(12),
            schema_hlc_bytes: [0u8; 18],
            provenance: None,
            incarnation: nodedb_types::Hlc::new(5, 0),
        },
        ReplicatedWrite::ArraySchema {
            array: "genome".into(),
            snapshot_payload: vec![0xbe, 0xef],
            schema_hlc_bytes: [1u8; 18],
        },
        ReplicatedWrite::ConstraintChange {
            collection: "orders".into(),
            op: ConstraintChangeOp::Set,
            constraint_version: 1,
            constraints: vec![vec![1, 2, 3]],
        },
        ReplicatedWrite::RedoChunk {
            stream: RedoStreamId::Session {
                vshard: 0,
                idempotency_key: 9,
            },
            index: 0,
            len: 3,
            bytes: vec![1, 2, 3],
        },
        ReplicatedWrite::RedoAbandon {
            stream: RedoStreamId::Calvin {
                vshard: 0,
                epoch: 4,
                position: 1,
                attempt: 0,
            },
        },
        ReplicatedWrite::TenantPurge {
            collections: vec!["orders".into()],
            vshards: vec![0, 1],
        },
        ReplicatedWrite::CollectionConvert {
            collection: "orders".into(),
            target_type: "document_schemaless".into(),
            schema_json: String::new(),
            source_storage_mode: nodedb_physical::physical_plan::StorageMode::Schemaless,
            target_storage_mode: nodedb_physical::physical_plan::StorageMode::Schemaless,
            generation: 1,
            incarnation: nodedb_types::Hlc::new(7, 0),
        },
        ReplicatedWrite::RetentionDrop {
            op: super::super::retention_op::RetentionOp::TimeseriesPartitions {
                collection: "metrics".into(),
                max_age_ms: 60_000,
                decided_ms: 1_700_000_000_000,
            },
            vshards: vec![0, 1],
        },
        ReplicatedWrite::TimeseriesAggregateImage {
            collection: "metrics".into(),
            image: vec![1, 2, 3],
        },
        ReplicatedWrite::CalvinFrozenReply {
            reply: super::super::calvin_frozen_reply::CalvinFrozenReply {
                epoch: 2,
                position: 1,
                vshard: 0,
                plans: Vec::new(),
            },
        },
        ReplicatedWrite::CalvinSequenceEffects {
            epoch: 2,
            position: 1,
            source_vshard: 3,
            tenant_id: 1,
            plans: vec![super::super::calvin_frozen_reply::PlanSequenceEffects {
                plan_index: 0,
                effects: vec![
                    super::super::calvin_frozen_reply::FrozenSequenceEffect::Nextval {
                        name: "s".into(),
                        value: 4,
                    },
                ],
                refused: false,
            }],
        },
        ReplicatedWrite::DocIndexBuild {
            collection: "users".into(),
            path: "$.email".into(),
            is_array: false,
            unique: true,
            case_insensitive: true,
            predicate: Some("active = true".into()),
            owner: nodedb_physical::physical_plan::DocIndexOwner::Named("by_email".into()),
            fence: nodedb_physical::physical_plan::DocIndexFence::default(),
        },
        ReplicatedWrite::DocIndexRetire {
            collection: "users".into(),
            field: "$.email".into(),
            owner: nodedb_physical::physical_plan::DocIndexOwner::Declared,
            fence: nodedb_physical::physical_plan::DocIndexFence::default(),
        },
        ReplicatedWrite::SyncRefuse {
            collection: "orders".into(),
            provenance: nodedb_types::sync::wire::SyncProvenance {
                producer_id: 9,
                epoch: 2,
                stream_id: 4,
                seq: 11,
            },
            violation: nodedb_types::sync::violation::ViolationType::PermissionDenied,
        },
        ReplicatedWrite::CrdtDocDeleteMany {
            collection: "docs".into(),
            targets: vec![("d1".into(), Some(1)), ("ghost".into(), None)],
            returning: None,
            rls_filters: Vec::new(),
        },
        ReplicatedWrite::ColumnarBulkDmlResolvedChecked {
            collection: "cols".into(),
            is_update: true,
            rows: Vec::new(),
            expected_versions: vec![11],
            provenance: None,
            returning: None,
            rls_filters: Vec::new(),
        },
        ReplicatedWrite::KvBatchPutEntryTtls {
            collection: "kv".into(),
            declared_columns: std::sync::Arc::default(),
            entries: vec![(b"k1".to_vec(), b"v1".to_vec())],
            entry_ttls_ms: vec![5_000],
            intent: nodedb_physical::physical_plan::KvBatchIntent::Put,
            surrogates: vec![1],
            resolved_now_ms: Some(1_000),
            returning: None,
            rls_filters: Vec::new(),
            rls_write_check: nodedb_types::RlsWriteCheck::NoPolicyApplies,
        },
        ReplicatedWrite::PointPutIfVersion {
            collection: "docs".into(),
            document_id: "d1".into(),
            value: vec![1, 2, 3],
            surrogate: 7,
            resolved_sum_targets: Vec::new(),
            returning: None,
            rls_filters: Vec::new(),
            rls_write_check: nodedb_types::RlsWriteCheck::NoPolicyApplies,
            valid_time: Default::default(),
            expected_version: 42,
        },
    ];

    for write in writes {
        let entry = ReplicatedEntry::new(1, 0, 0, write);
        let bytes = entry.to_bytes();
        let decoded = ReplicatedEntry::from_bytes(&bytes);
        assert!(decoded.is_some(), "failed to roundtrip: {entry:?}");
    }
}
