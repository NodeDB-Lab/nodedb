// SPDX-License-Identifier: BUSL-1.1

//! Session-level spatial insert/delete handlers.
//!
//! Contains `SyncSession::handle_spatial_insert` and
//! `SyncSession::handle_spatial_delete`.
//!
//! Typed core verdicts carry the durable frontier. Unknown outcomes close the
//! session. An authorization refusal consumes the frame's sequence and
//! rejects it, whether the surrogate step or the dispatch refused it.

use tracing::{debug, error};

use nodedb_types::geometry::SridGeometry;
use nodedb_types::sync::wire::AckStatus;

use super::ack_decode::EngineAckWire;
use super::session::SyncSession;
use super::spatial_handler::{SpatialDispatcher, SpatialInsertTarget};
use super::wire::*;
use crate::types::TenantId;

impl SyncSession {
    /// Process a `SpatialInsertMsg`: deserialise geometry, allocate surrogate,
    /// WAL-append on CP, dispatch to Data Plane through the idempotency gate,
    /// return an ACK frame.
    pub async fn handle_spatial_insert<D: SpatialDispatcher>(
        &mut self,
        msg: &SpatialInsertMsg,
        dispatcher: &D,
    ) -> Option<SyncFrame> {
        self.last_activity = std::time::Instant::now();

        if let Some(reason) = self.entry_refusal(&msg.collection) {
            let ack = SpatialInsertAckMsg {
                collection: msg.collection.clone(),
                field: msg.field.clone(),
                doc_id: msg.doc_id.clone(),
                batch_id: msg.batch_id,
                accepted: false,
                reject_reason: Some(reason),
                applied_seq: 0,
                status: AckStatus::Fenced,
            };
            return SyncFrame::try_encode(SyncMessageType::SpatialInsertAck, &ack);
        }

        // Deserialise the geometry and its SRID from MessagePack bytes.
        let geometry: SridGeometry = match zerompk::from_msgpack(&msg.geometry_bytes) {
            Ok(g) => g,
            Err(e) => {
                error!(
                    session = %self.session_id,
                    collection = %msg.collection,
                    field = %msg.field,
                    doc_id = %msg.doc_id,
                    batch_id = msg.batch_id,
                    error = %e,
                    "spatial sync: geometry deserialisation failed"
                );
                return None;
            }
        };

        let tenant_id = self.tenant_id.unwrap_or(TenantId::new(0));
        let provenance = self.spatial_provenance(&msg.collection, msg.seq);

        let surrogate = match dispatcher
            .assign_surrogate(self.database_id(), tenant_id, &msg.collection, &msg.doc_id)
            .await
        {
            Ok(s) => s,
            Err(e) => {
                error!(
                    session = %self.session_id,
                    collection = %msg.collection,
                    doc_id = %msg.doc_id,
                    batch_id = msg.batch_id,
                    error = %e,
                    "spatial sync: surrogate assignment failed"
                );
                let wire = super::authz_refusal::settle_dispatch_error(
                    dispatcher,
                    tenant_id,
                    &msg.collection,
                    provenance,
                    &e,
                )
                .await?;
                return insert_ack(msg, wire.refused());
            }
        };

        let vshard =
            nodedb_types::CollectionKey::from_bare(self.database_id(), &msg.collection).vshard();

        debug!(
            session = %self.session_id,
            collection = %msg.collection,
            field = %msg.field,
            doc_id = %msg.doc_id,
            batch_id = msg.batch_id,
            lite_id = %msg.lite_id,
            "spatial insert: dispatching to Data Plane"
        );

        match dispatcher
            .dispatch_insert(
                tenant_id,
                vshard,
                SpatialInsertTarget {
                    collection: msg.collection.clone(),
                    field: msg.field.clone(),
                    surrogate,
                    geometry,
                },
                provenance.clone(),
            )
            .await
        {
            Ok(payload_bytes) => {
                let wire = super::ack_decode::decode_core_ack(&payload_bytes)?;
                self.mutations_processed += 1;
                insert_ack(msg, wire)
            }
            Err(e) => {
                error!(
                    session = %self.session_id,
                    collection = %msg.collection,
                    field = %msg.field,
                    doc_id = %msg.doc_id,
                    batch_id = msg.batch_id,
                    error = %e,
                    "spatial insert dispatch failed"
                );
                let wire = super::authz_refusal::settle_dispatch_error(
                    dispatcher,
                    tenant_id,
                    &msg.collection,
                    provenance,
                    &e,
                )
                .await?;
                insert_ack(msg, wire.refused())
            }
        }
    }

    /// Process a `SpatialDeleteMsg`: look up surrogate, WAL-append on CP,
    /// dispatch removal through the idempotency gate, return an ACK frame.
    pub async fn handle_spatial_delete<D: SpatialDispatcher>(
        &mut self,
        msg: &SpatialDeleteMsg,
        dispatcher: &D,
    ) -> Option<SyncFrame> {
        self.last_activity = std::time::Instant::now();

        if let Some(reason) = self.entry_refusal(&msg.collection) {
            let ack = SpatialDeleteAckMsg {
                collection: msg.collection.clone(),
                field: msg.field.clone(),
                doc_id: msg.doc_id.clone(),
                batch_id: msg.batch_id,
                accepted: false,
                reject_reason: Some(reason),
                applied_seq: 0,
                status: AckStatus::Fenced,
            };
            return SyncFrame::try_encode(SyncMessageType::SpatialDeleteAck, &ack);
        }

        let tenant_id = self.tenant_id.unwrap_or(TenantId::new(0));
        let provenance = self.spatial_provenance(&msg.collection, msg.seq);

        // A delete only reads the key's binding at the collection's home. A key
        // the home never bound names no row: the delete dispatches `None`,
        // which removes nothing and still advances the producer's sequence
        // through the idempotency gate.
        let surrogate = match dispatcher
            .lookup_surrogate(self.database_id(), tenant_id, &msg.collection, &msg.doc_id)
            .await
        {
            Ok(found) => found,
            Err(e) => {
                error!(
                    session = %self.session_id,
                    collection = %msg.collection,
                    doc_id = %msg.doc_id,
                    batch_id = msg.batch_id,
                    error = %e,
                    "spatial sync: surrogate lookup failed for delete"
                );
                let wire = super::authz_refusal::settle_dispatch_error(
                    dispatcher,
                    tenant_id,
                    &msg.collection,
                    provenance,
                    &e,
                )
                .await?;
                return delete_ack(msg, wire.refused());
            }
        };

        let vshard =
            nodedb_types::CollectionKey::from_bare(self.database_id(), &msg.collection).vshard();

        debug!(
            session = %self.session_id,
            collection = %msg.collection,
            field = %msg.field,
            doc_id = %msg.doc_id,
            batch_id = msg.batch_id,
            lite_id = %msg.lite_id,
            "spatial delete: dispatching to Data Plane"
        );

        match dispatcher
            .dispatch_delete(
                tenant_id,
                vshard,
                msg.collection.clone(),
                msg.field.clone(),
                surrogate,
                provenance.clone(),
            )
            .await
        {
            Ok(payload_bytes) => {
                let wire = super::ack_decode::decode_core_ack(&payload_bytes)?;
                self.mutations_processed += 1;
                delete_ack(msg, wire)
            }
            Err(e) => {
                error!(
                    session = %self.session_id,
                    collection = %msg.collection,
                    field = %msg.field,
                    doc_id = %msg.doc_id,
                    batch_id = msg.batch_id,
                    error = %e,
                    "spatial delete dispatch failed"
                );
                let wire = super::authz_refusal::settle_dispatch_error(
                    dispatcher,
                    tenant_id,
                    &msg.collection,
                    provenance,
                    &e,
                )
                .await?;
                delete_ack(msg, wire.refused())
            }
        }
    }

    /// The provenance of the frame at `seq` on `collection`'s spatial stream.
    fn spatial_provenance(&self, collection: &str, seq: u64) -> SyncProvenance {
        SyncProvenance {
            producer_id: self.producer_id,
            epoch: self.accepted_epoch,
            stream_id: nodedb_types::sync::wire::stream_id_for(
                nodedb_types::sync::wire::EngineKind::Spatial,
                collection,
            ),
            seq,
        }
    }
}

fn insert_ack(msg: &SpatialInsertMsg, wire: EngineAckWire) -> Option<SyncFrame> {
    let ack = SpatialInsertAckMsg {
        collection: msg.collection.clone(),
        field: msg.field.clone(),
        doc_id: msg.doc_id.clone(),
        batch_id: msg.batch_id,
        accepted: wire.accepted,
        reject_reason: wire.reject_reason,
        applied_seq: wire.applied_seq,
        status: wire.status,
    };
    SyncFrame::try_encode(SyncMessageType::SpatialInsertAck, &ack)
}

fn delete_ack(msg: &SpatialDeleteMsg, wire: EngineAckWire) -> Option<SyncFrame> {
    let ack = SpatialDeleteAckMsg {
        collection: msg.collection.clone(),
        field: msg.field.clone(),
        doc_id: msg.doc_id.clone(),
        batch_id: msg.batch_id,
        accepted: wire.accepted,
        reject_reason: wire.reject_reason,
        applied_seq: wire.applied_seq,
        status: wire.status,
    };
    SyncFrame::try_encode(SyncMessageType::SpatialDeleteAck, &ack)
}
