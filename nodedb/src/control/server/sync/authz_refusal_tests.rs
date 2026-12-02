// SPDX-License-Identifier: BUSL-1.1

use std::sync::Mutex;

use nodedb_types::sync::wire::{AckStatus, SyncAckResult};

use super::*;
use crate::DispatchCapacityScope;
use crate::types::{RequestId, VShardId};

/// Answers every refusal as a core answers a fresh in-order frame.
#[derive(Default)]
struct RecordingRefusal {
    refused: Mutex<Vec<(TenantId, String, SyncProvenance, ViolationType)>>,
}

#[async_trait]
impl SyncRefusalDispatcher for RecordingRefusal {
    async fn refuse(
        &self,
        tenant_id: TenantId,
        collection: &str,
        provenance: SyncProvenance,
        violation: ViolationType,
    ) -> crate::Result<Vec<u8>> {
        self.refused.lock().expect("refused").push((
            tenant_id,
            collection.to_owned(),
            provenance.clone(),
            violation.clone(),
        ));
        super::super::test_support::mock_refused(provenance, violation)
    }
}

fn provenance() -> SyncProvenance {
    SyncProvenance {
        producer_id: 4,
        epoch: 1,
        stream_id: 9,
        seq: 6,
    }
}

#[test]
fn every_authorization_refusal_maps_to_permission_denied() {
    let control_plane = crate::Error::RejectedAuthz {
        tenant_id: TenantId::new(1),
        resource: "collection 'orders'".into(),
    };
    let data_plane = crate::Error::DataPlane(ErrorCode::RejectedAuthz {
        resource: "collection 'orders'".into(),
    });
    let policy = crate::Error::PolicyUnenforceable {
        detail: "RLS write policy on 'orders' cannot be enforced for this operation".into(),
    };
    for error in [control_plane, data_plane, policy] {
        assert_eq!(
            deterministic_refusal(&error, "orders"),
            Some(ViolationType::PermissionDenied)
        );
    }
}

#[test]
fn a_missing_collection_maps_to_collection_not_found() {
    let missing = crate::Error::CollectionNotFound {
        tenant_id: TenantId::new(1),
        collection: "orders".into(),
    };
    let superseded = crate::Error::DataPlane(ErrorCode::NotFound);
    for error in [missing, superseded] {
        assert_eq!(
            deterministic_refusal(&error, "orders"),
            Some(ViolationType::CollectionNotFound {
                collection: "orders".into()
            })
        );
    }
}

#[test]
fn deterministic_cp_and_dp_errors_map_to_violations() {
    let schema_errors = [
        crate::Error::BadRequest {
            detail: "bad payload".into(),
        },
        crate::Error::DatatypeMismatch {
            detail: "expected int".into(),
        },
        crate::Error::InvalidTextRepresentation {
            detail: "bad number".into(),
        },
        crate::Error::InvalidDatetimeFormat {
            detail: "bad ts".into(),
        },
        crate::Error::DatetimeFieldOverflow {
            detail: "year out of range".into(),
        },
        crate::Error::DataException {
            detail: "dim mismatch".into(),
        },
        crate::Error::NumericValueOutOfRange {
            detail: "past smallint".into(),
        },
        crate::Error::FeatureNotSupported {
            detail: "unsupported".into(),
        },
        crate::Error::PlanError {
            detail: "invalid plan".into(),
        },
        crate::Error::RejectedPrevalidation {
            constraint: "ilp".into(),
            reason: "invalid float".into(),
        },
        crate::Error::DataPlane(ErrorCode::NumericValueOutOfRange {
            detail: "overflow".into(),
        }),
        crate::Error::DataPlane(ErrorCode::BadRequest {
            detail: "bad row".into(),
        }),
        crate::Error::DataPlane(ErrorCode::RejectedPrevalidation {
            reason: "bad ilp".into(),
        }),
        crate::Error::OllpExhausted {
            retries: 2,
            cause: crate::OllpExhaustedCause::PreAdmission(Box::new(crate::Error::BadRequest {
                detail: "bad input".into(),
            })),
        },
    ];
    for error in schema_errors {
        assert!(
            matches!(
                deterministic_refusal(&error, "orders"),
                Some(ViolationType::SchemaViolation { ref field, .. }) if field == "orders"
            ),
            "expected SchemaViolation for {error:?}"
        );
    }

    assert_eq!(
        deterministic_refusal(
            &crate::Error::RejectedConstraint {
                collection: "orders".into(),
                constraint: "unique".into(),
                detail: "dup key".into(),
            },
            "orders"
        ),
        Some(ViolationType::UniqueViolation {
            field: "orders".into(),
            value: "dup key".into(),
        })
    );
    assert_eq!(
        deterministic_refusal(
            &crate::Error::RejectedConstraint {
                collection: "orders".into(),
                constraint: "not_null".into(),
                detail: "total".into(),
            },
            "orders"
        ),
        Some(ViolationType::NotNullViolation {
            field: "total".into(),
        })
    );
    assert_eq!(
        deterministic_refusal(
            &crate::Error::DataPlane(ErrorCode::RejectedConstraint {
                constraint: "foreign_key".into(),
                detail: "cust_1".into(),
            }),
            "orders"
        ),
        Some(ViolationType::ForeignKeyMissing {
            referenced_id: "cust_1".into(),
        })
    );
}

#[test]
fn transient_storage_and_serialization_errors_return_none() {
    let non_terminal = [
        crate::Error::Storage {
            engine: "sparse".into(),
            detail: "disk full".into(),
        },
        crate::Error::Io(std::io::Error::other("broken pipe")),
        crate::Error::Serialization {
            format: "msgpack".into(),
            detail: "encode fault".into(),
        },
        crate::Error::MemoryExhausted {
            engine: "vector".into(),
        },
        crate::Error::Backpressure {
            engine: nodedb_mem::EngineId::Kv,
        },
        crate::Error::RetryableRefusal {
            reason: "retry later".into(),
        },
        crate::Error::Internal {
            detail: "bridge closed".into(),
        },
        crate::Error::NoLeader {
            vshard_id: VShardId::new(0),
        },
        crate::Error::NotLeader {
            vshard_id: VShardId::new(0),
            leader_node: 2,
            leader_addr: "127.0.0.1:7000".into(),
            leader_term: 1,
        },
        crate::Error::GroupQuorumUnavailable {
            group_id: 1,
            voters: vec![1, 2, 3],
            unreachable: vec![2, 3],
        },
        crate::Error::DeadlineExceeded {
            request_id: RequestId::new(9),
        },
        crate::Error::DispatchCapacity {
            scope: DispatchCapacityScope::QueueFull {
                core_id: 0,
                capacity: 64,
            },
        },
        crate::Error::DataPlane(ErrorCode::ResourcesExhausted),
        crate::Error::DataPlane(ErrorCode::RetryableRefusal {
            reason: "retrying".into(),
        }),
        crate::Error::DataPlane(ErrorCode::Internal {
            detail: "io_uring fault".into(),
        }),
        crate::Error::OllpExhausted {
            retries: 3,
            cause: crate::OllpExhaustedCause::PredicateDrift,
        },
        crate::Error::WalReadOnly {
            detail: "no space left on device".into(),
        },
    ];
    for error in non_terminal {
        assert_eq!(
            deterministic_refusal(&error, "orders"),
            None,
            "must remain non-terminal: {error:?}"
        );
    }
}

#[test]
fn wal_read_only_returns_none_from_deterministic_refusal() {
    let error = crate::Error::WalReadOnly {
        detail: "WAL write failed: no space left on device".into(),
    };
    assert_eq!(deterministic_refusal(&error, "orders"), None);
}

#[tokio::test]
async fn an_authorization_refusal_consumes_the_sequence_and_rejects() {
    let dispatcher = RecordingRefusal::default();
    let error = crate::Error::RejectedAuthz {
        tenant_id: TenantId::new(3),
        resource: "collection 'orders'".into(),
    };

    let wire = settle_dispatch_error(
        &dispatcher,
        TenantId::new(3),
        "orders",
        provenance(),
        &error,
    )
    .await
    .expect("a refusal is a verdict");

    assert!(!wire.accepted);
    assert_eq!(wire.applied_seq, 6);
    assert!(matches!(wire.status, AckStatus::Rejected { .. }));
    assert_eq!(
        wire.reject_reason.as_deref(),
        Some(ViolationType::PermissionDenied.to_string().as_str())
    );
    let refused = dispatcher.refused.lock().expect("refused");
    assert_eq!(refused.len(), 1);
    assert_eq!(refused[0].0, TenantId::new(3));
    assert_eq!(refused[0].1, "orders");
    assert_eq!(refused[0].2, provenance());
    assert_eq!(refused[0].3, ViolationType::PermissionDenied);
}

#[tokio::test]
async fn a_bad_request_settles_as_meta_sync_refuse() {
    let dispatcher = RecordingRefusal::default();
    let error = crate::Error::BadRequest {
        detail: "corrupt schema_bytes".into(),
    };

    let wire = settle_dispatch_error(
        &dispatcher,
        TenantId::new(5),
        "orders",
        provenance(),
        &error,
    )
    .await
    .expect("deterministic error is a verdict");

    assert!(!wire.accepted);
    assert_eq!(wire.applied_seq, 6);
    assert!(matches!(wire.status, AckStatus::Rejected { .. }));
    let refused = dispatcher.refused.lock().expect("refused");
    assert_eq!(refused.len(), 1);
    assert_eq!(
        refused[0].3,
        ViolationType::SchemaViolation {
            field: "orders".into(),
            reason: "corrupt schema_bytes".into(),
        }
    );
}

#[tokio::test]
async fn a_core_verdict_keeps_its_frontier_without_a_refusal() {
    let dispatcher = RecordingRefusal::default();
    let error = crate::Error::DataPlane(ErrorCode::SyncRejected {
        violation: ViolationType::PermissionDenied,
        applied_seq: 11,
        provenance: provenance(),
    });

    let wire = settle_dispatch_error(
        &dispatcher,
        TenantId::new(3),
        "orders",
        provenance(),
        &error,
    )
    .await
    .expect("a typed verdict");

    assert_eq!(wire.applied_seq, 11);
    assert!(dispatcher.refused.lock().expect("refused").is_empty());
}

#[tokio::test]
async fn an_unknown_error_has_no_verdict() {
    let dispatcher = RecordingRefusal::default();
    let error = crate::Error::Internal {
        detail: "bridge closed".into(),
    };

    let wire = settle_dispatch_error(
        &dispatcher,
        TenantId::new(3),
        "orders",
        provenance(),
        &error,
    )
    .await;

    assert!(wire.is_none());
    assert!(dispatcher.refused.lock().expect("refused").is_empty());
}

#[tokio::test]
async fn a_refusal_of_a_consumed_frame_reports_duplicate() {
    struct ConsumedAlready;
    #[async_trait]
    impl SyncRefusalDispatcher for ConsumedAlready {
        async fn refuse(
            &self,
            _tenant_id: TenantId,
            _collection: &str,
            provenance: SyncProvenance,
            _violation: ViolationType,
        ) -> crate::Result<Vec<u8>> {
            zerompk::to_msgpack_vec(&SyncAckResult::acked(AckStatus::Duplicate, provenance.seq))
                .map_err(|e| crate::Error::Internal {
                    detail: e.to_string(),
                })
        }
    }
    let error = crate::Error::RejectedAuthz {
        tenant_id: TenantId::new(3),
        resource: "collection 'orders'".into(),
    };

    let wire = settle_dispatch_error(
        &ConsumedAlready,
        TenantId::new(3),
        "orders",
        provenance(),
        &error,
    )
    .await
    .expect("a duplicate is a verdict");

    assert_eq!(wire.status, AckStatus::Duplicate);
    assert_eq!(wire.applied_seq, 6);
}
