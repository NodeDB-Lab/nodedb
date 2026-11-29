// SPDX-License-Identifier: BUSL-1.1

//! Session-level vector insert/delete handlers.
//!
//! Contains the `SyncSession::handle_vector_insert` and
//! `SyncSession::handle_vector_delete` methods.
//!
//! Typed core verdicts carry the durable frontier. Unknown outcomes close the
//! session. An authorization refusal consumes the frame's sequence and
//! rejects it, whether the surrogate step or the dispatch refused it.

use tracing::{debug, error};

use nodedb_types::sync::wire::AckStatus;

use super::ack_decode::EngineAckWire;
use super::session::SyncSession;
use super::vector_handler::{VectorDispatcher, VectorInsertParams};
use super::wire::*;
use crate::types::TenantId;

impl SyncSession {
    /// Process a `VectorInsertMsg`: allocate surrogate, dispatch to Data Plane,
    /// return an ACK frame.
    ///
    /// Unauthenticated sessions receive a fenced ACK without dispatch.
    pub async fn handle_vector_insert<D: VectorDispatcher>(
        &mut self,
        msg: &VectorInsertMsg,
        dispatcher: &D,
    ) -> Option<SyncFrame> {
        self.last_activity = std::time::Instant::now();

        if let Some(reason) = self.entry_refusal(&msg.collection) {
            let ack = VectorInsertAckMsg {
                collection: msg.collection.clone(),
                id: msg.id.clone(),
                batch_id: msg.batch_id,
                accepted: false,
                reject_reason: Some(reason),
                applied_seq: 0,
                status: AckStatus::Fenced,
            };
            return SyncFrame::try_encode(SyncMessageType::VectorInsertAck, &ack);
        }

        let tenant_id = self.tenant_id.unwrap_or(TenantId::new(0));
        let provenance = self.vector_provenance(&msg.collection, msg.seq);

        let surrogate = match dispatcher
            .assign_surrogate(self.database_id(), tenant_id, &msg.collection, &msg.id)
            .await
        {
            Ok(s) => s,
            Err(e) => {
                error!(
                    session = %self.session_id,
                    collection = %msg.collection,
                    id = %msg.id,
                    batch_id = msg.batch_id,
                    error = %e,
                    "vector sync: surrogate assignment failed"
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
            id = %msg.id,
            batch_id = msg.batch_id,
            dim = msg.dim,
            lite_id = %msg.lite_id,
            "vector insert: dispatching to Data Plane"
        );

        match dispatcher
            .dispatch_insert(
                tenant_id,
                vshard,
                VectorInsertParams {
                    collection: msg.collection.clone(),
                    vector: msg.vector.clone(),
                    dim: msg.dim,
                    field_name: msg.field_name.clone(),
                    surrogate,
                    pk_bytes: Some(msg.id.as_bytes().to_vec()),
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
                    id = %msg.id,
                    batch_id = msg.batch_id,
                    error = %e,
                    "vector insert dispatch failed"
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

    /// Process a `VectorDeleteMsg`: look up surrogate, dispatch tombstone to
    /// Data Plane, return an ACK frame.
    pub async fn handle_vector_delete<D: VectorDispatcher>(
        &mut self,
        msg: &VectorDeleteMsg,
        dispatcher: &D,
    ) -> Option<SyncFrame> {
        self.last_activity = std::time::Instant::now();

        if let Some(reason) = self.entry_refusal(&msg.collection) {
            let ack = VectorDeleteAckMsg {
                collection: msg.collection.clone(),
                id: msg.id.clone(),
                batch_id: msg.batch_id,
                accepted: false,
                reject_reason: Some(reason),
                applied_seq: 0,
                status: AckStatus::Fenced,
            };
            return SyncFrame::try_encode(SyncMessageType::VectorDeleteAck, &ack);
        }

        let tenant_id = self.tenant_id.unwrap_or(TenantId::new(0));
        let provenance = self.vector_provenance(&msg.collection, msg.seq);

        // A delete only reads the key's binding at the collection's home. A key
        // the home never bound names no row: the delete dispatches `None`,
        // which removes nothing and still advances the producer's sequence
        // through the idempotency gate.
        let surrogate = match dispatcher
            .lookup_surrogate(self.database_id(), tenant_id, &msg.collection, &msg.id)
            .await
        {
            Ok(found) => found,
            Err(e) => {
                error!(
                    session = %self.session_id,
                    collection = %msg.collection,
                    id = %msg.id,
                    batch_id = msg.batch_id,
                    error = %e,
                    "vector sync: surrogate lookup failed for delete"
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
            id = %msg.id,
            batch_id = msg.batch_id,
            lite_id = %msg.lite_id,
            "vector delete: dispatching to Data Plane"
        );

        match dispatcher
            .dispatch_delete(
                tenant_id,
                vshard,
                msg.collection.clone(),
                surrogate,
                msg.field_name.clone(),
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
                    id = %msg.id,
                    batch_id = msg.batch_id,
                    error = %e,
                    "vector delete dispatch failed"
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

    /// The provenance of the frame at `seq` on `collection`'s vector stream.
    fn vector_provenance(&self, collection: &str, seq: u64) -> SyncProvenance {
        SyncProvenance {
            producer_id: self.producer_id,
            epoch: self.accepted_epoch,
            stream_id: nodedb_types::sync::wire::stream_id_for(
                nodedb_types::sync::wire::EngineKind::Vector,
                collection,
            ),
            seq,
        }
    }
}

fn insert_ack(msg: &VectorInsertMsg, wire: EngineAckWire) -> Option<SyncFrame> {
    let ack = VectorInsertAckMsg {
        collection: msg.collection.clone(),
        id: msg.id.clone(),
        batch_id: msg.batch_id,
        accepted: wire.accepted,
        reject_reason: wire.reject_reason,
        applied_seq: wire.applied_seq,
        status: wire.status,
    };
    SyncFrame::try_encode(SyncMessageType::VectorInsertAck, &ack)
}

fn delete_ack(msg: &VectorDeleteMsg, wire: EngineAckWire) -> Option<SyncFrame> {
    let ack = VectorDeleteAckMsg {
        collection: msg.collection.clone(),
        id: msg.id.clone(),
        batch_id: msg.batch_id,
        accepted: wire.accepted,
        reject_reason: wire.reject_reason,
        applied_seq: wire.applied_seq,
        status: wire.status,
    };
    SyncFrame::try_encode(SyncMessageType::VectorDeleteAck, &ack)
}
