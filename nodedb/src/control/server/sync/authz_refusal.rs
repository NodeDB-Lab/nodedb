// SPDX-License-Identifier: BUSL-1.1

//! The verdict of a sequenced sync frame refused before any core judged it.
//!
//! Such a refusal happens before any of the frame reaches a core gate. So no
//! core consumed the frame's sequence, and the refusal names no stream
//! frontier. A session that reports no verdict closes, and the producer
//! re-sends the same sequence on every reconnect. When the refusal is
//! deterministic, the resend meets it again, and the stream stalls for good.
//!
//! Every engine handler hands a failed dispatch to [`settle_dispatch_error`].
//! For a deterministic refusal it proposes a `MetaOp::SyncRefuse`. The core
//! consumes the sequence as it consumes a refusal of its own. The handler
//! then answers the engine's normal reject ack, and the session stays open.

use async_trait::async_trait;
use nodedb_types::sync::violation::ViolationType;
use nodedb_types::sync::wire::SyncProvenance;

use super::ack_decode::{EngineAckWire, decode_core_ack, decode_core_error};
use crate::bridge::envelope::ErrorCode;
use crate::types::TenantId;

/// The violation a deterministic refusal of a sync frame on `collection`
/// reports, or `None` for any other error.
///
/// These refuse the same frame the same way on every resend:
/// - `PermissionDenied`: a Control-Plane grant, blacklist or status refusal
///   (`RejectedAuthz`), an RLS write policy or permission tree the frame
///   cannot be judged against (`PolicyUnenforceable`), or a core refusal for
///   authorization outside its gate.
/// - `CollectionNotFound`: the collection does not exist (`CollectionNotFound`),
///   or the collection incarnation the frame was planned against is gone on
///   apply. The applier answers that superseded write with a Data-Plane
///   `NotFound`, and it applies nothing.
pub(super) fn deterministic_refusal(
    error: &crate::Error,
    collection: &str,
) -> Option<ViolationType> {
    match error {
        crate::Error::RejectedAuthz { .. }
        | crate::Error::PolicyUnenforceable { .. }
        | crate::Error::DataPlane(ErrorCode::RejectedAuthz { .. }) => {
            Some(ViolationType::PermissionDenied)
        }
        crate::Error::CollectionNotFound { .. } | crate::Error::DataPlane(ErrorCode::NotFound) => {
            Some(ViolationType::CollectionNotFound {
                collection: collection.to_owned(),
            })
        }
        _ => None,
    }
}

/// Consumes the sequence of a frame the session refused.
///
/// Every engine dispatcher implements it. The tenant and the database are the
/// session's, never the frame's.
#[async_trait]
pub trait SyncRefusalDispatcher: Send + Sync {
    /// Propose the `MetaOp::SyncRefuse` of the frame `provenance` names.
    ///
    /// Returns the core's `SyncAckResult` payload, or its typed gate error.
    async fn refuse(
        &self,
        tenant_id: TenantId,
        collection: &str,
        provenance: SyncProvenance,
        violation: ViolationType,
    ) -> crate::Result<Vec<u8>>;
}

/// The ack a sync frame earns when its dispatch failed with `error`.
///
/// - A typed core verdict keeps its own frontier.
/// - A [`deterministic_refusal`] consumes the frame's sequence through
///   `dispatcher`, and the core's answer is the verdict.
/// - Any other error has no verdict. `None` closes the session, so the
///   producer re-sends the same sequence.
pub(super) async fn settle_dispatch_error<D: SyncRefusalDispatcher + ?Sized>(
    dispatcher: &D,
    tenant_id: TenantId,
    collection: &str,
    provenance: SyncProvenance,
    error: &crate::Error,
) -> Option<EngineAckWire> {
    if let Some(wire) = decode_core_error(error) {
        return Some(wire);
    }
    let violation = deterministic_refusal(error, collection)?;
    match dispatcher
        .refuse(tenant_id, collection, provenance, violation)
        .await
    {
        Ok(payload) => decode_core_ack(&payload),
        Err(refusal_error) => {
            tracing::error!(
                %collection,
                error = %refusal_error,
                "sync refusal dispatch returned an error; closing without a verdict"
            );
            decode_core_error(&refusal_error)
        }
    }
}

#[cfg(test)]
mod tests {
    use std::sync::Mutex;

    use nodedb_types::sync::wire::{AckStatus, SyncAckResult};

    use super::*;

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
        assert!(
            deterministic_refusal(
                &crate::Error::Internal {
                    detail: "bridge closed".into()
                },
                "orders"
            )
            .is_none()
        );
    }

    /// A missing collection and a superseded write both name the frame's
    /// collection.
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

    /// The refusal consumes the frame's sequence, so the ack reports it.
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

    /// A typed core verdict keeps its own frontier and proposes nothing.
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

    /// An error with no verdict proposes nothing and closes the session.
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

    /// A refusal the core answers as a duplicate reports the duplicate.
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
}
