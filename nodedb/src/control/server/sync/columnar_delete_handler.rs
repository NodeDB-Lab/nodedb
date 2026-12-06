// SPDX-License-Identifier: BUSL-1.1

//! Columnar delete and truncate handler for sync sessions.
//!
//! A Lite `ColumnarDeleteMsg` becomes a `ColumnarOp::ResolvedDelete` or a
//! `ColumnarOp::Truncate` carrying the frame's sync provenance. The plan
//! passes the checks a SQL `DELETE` or `TRUNCATE` passes:
//! - the collection `Write` grant;
//! - the permission tree's delete level;
//! - for a truncate, refusal under a write policy;
//! - for a truncate that erases history, `Admin` on the collection.
//!
//! It is proposed on the collection's home vShard. The Data Plane's sync
//! gate answers the frame's ack.
//!
//! Inserts and deletes of one collection share one provenance stream, so the
//! gate orders them by one sequence.

use async_trait::async_trait;
use tracing::{debug, error};

use nodedb_physical::physical_plan::ColumnarOp;
use nodedb_types::sync::violation::ViolationType;
use nodedb_types::sync::wire::{EngineKind, stream_id_for};
use nodedb_types::value::Value;
use nodedb_types::{QualifiedCollection, RlsWriteCheck};

use super::authz_refusal::SyncRefusalDispatcher;
use super::session::SyncSession;
use super::wire::*;
use crate::bridge::envelope::PhysicalPlan;
use crate::control::server::dispatch_utils::RecordOwner;
use crate::types::{DatabaseId, TenantId, VShardId};

/// The rows a decoded sync delete removes.
#[derive(Debug, Clone, PartialEq)]
pub enum ColumnarDeleteWrite {
    /// The rows with these keys. See [`ColumnarDeleteOp::Keys`] for the key
    /// shape.
    Keys(Vec<Value>),
    /// Every row of the collection. See [`ColumnarDeleteOp::Truncate`] for
    /// `erase_history`.
    Truncate { erase_history: bool },
}

/// Encapsulates async Data Plane dispatch for a decoded columnar delete.
///
/// Returns the raw `Response.payload` bytes from the Data Plane so that the
/// handler can decode the `SyncAckResult` for gate status propagation.
#[async_trait]
pub trait ColumnarDeleteDispatcher: SyncRefusalDispatcher {
    /// Dispatch `write` to the Data Plane of the collection's home vShard.
    async fn dispatch_delete(
        &self,
        tenant_id: TenantId,
        vshard: VShardId,
        collection: String,
        write: ColumnarDeleteWrite,
        provenance: SyncProvenance,
    ) -> crate::Result<Vec<u8>>;
}

// ── SharedState adapter ──────────────────────────────────────────────────────

/// Production dispatcher: authorizes the delete as SQL authorizes one, then
/// proposes it tagged `EventSource::CrdtSync`.
pub struct SharedStateColumnarDeleteDispatcher<'a> {
    pub shared: &'a crate::control::state::SharedState,
    pub(crate) identity: Option<&'a crate::control::security::identity::AuthenticatedIdentity>,
    pub(crate) database_id: DatabaseId,
    /// The session's remote address, for the blacklist and risk checks.
    pub(crate) peer_addr: &'a str,
}

#[async_trait]
impl ColumnarDeleteDispatcher for SharedStateColumnarDeleteDispatcher<'_> {
    async fn dispatch_delete(
        &self,
        tenant_id: TenantId,
        vshard: VShardId,
        collection: String,
        write: ColumnarDeleteWrite,
        provenance: SyncProvenance,
    ) -> crate::Result<Vec<u8>> {
        let database_id = self.database_id;
        super::raft_dispatch::authorize_sync_collection(
            self.shared,
            self.identity,
            tenant_id,
            database_id,
            &collection,
        )?;
        let identity = self.identity.ok_or_else(|| crate::Error::RejectedAuthz {
            tenant_id,
            resource: "authenticated sync identity required".into(),
        })?;
        let request = crate::control::security::request_scope::ClientRequestScope::for_database(
            identity,
            self.shared.auth_stores(),
            database_id,
            self.peer_addr,
        )?;
        crate::control::server::session_auth::check_blacklist_and_status(self.shared, &request)?;

        let qualified = QualifiedCollection::new(database_id, &collection);
        let op = match write {
            ColumnarDeleteWrite::Keys(pks) => ColumnarOp::ResolvedDelete {
                collection: qualified,
                pks,
                system_from: None,
                // The writing device decided its rows against its own policy
                // when it deleted them. Its session is not present here to
                // resolve `$auth.*` against.
                rls_write_check: RlsWriteCheck::already_decided_elsewhere(),
                provenance: Some(provenance),
                returning: None,
                rls_filters: Vec::new(),
            },
            // An erasing truncate requires `Admin`, which the task-set
            // authorization below checks against `required_permission`.
            ColumnarDeleteWrite::Truncate { erase_history } => ColumnarOp::Truncate {
                collection: qualified,
                restart_identity: false,
                system_from: None,
                erase_history,
                provenance: Some(provenance),
            },
        };
        let mut task = nodedb_physical::physical_task::PhysicalTask {
            tenant_id,
            vshard_id: vshard,
            database_id,
            plan: PhysicalPlan::Columnar(op),
            post_set_op: nodedb_physical::physical_task::PostSetOp::None,
            txn_id: None,
        };

        // The checks a SQL delete or truncate passes at planning: a truncate
        // under a write policy is refused, and both need the permission
        // tree's delete level.
        crate::control::planner::rls_injection::inject_rls_for_single_plan(
            tenant_id.as_u64(),
            database_id,
            &mut task.plan,
            &self.shared.rls,
            self.shared.credentials.catalog(),
            request.scope().auth(),
        )?;
        {
            let permission_cache = self.shared.permission_cache.read().await;
            crate::control::planner::rls_injection::inject_permission_tree(
                std::slice::from_mut(&mut task),
                &permission_cache,
                request.scope().auth(),
            )?;
        }

        let owner = RecordOwner {
            tenant_id,
            database_id,
            vshard_id: vshard,
        };
        super::raft_dispatch::authorize_and_dispatch(self.shared, self.identity, owner, task.plan)
            .await
    }
}

#[async_trait]
impl SyncRefusalDispatcher for SharedStateColumnarDeleteDispatcher<'_> {
    async fn refuse(
        &self,
        tenant_id: TenantId,
        collection: &str,
        provenance: SyncProvenance,
        violation: ViolationType,
    ) -> crate::Result<Vec<u8>> {
        super::raft_dispatch::dispatch_sync_refusal(
            self.shared,
            tenant_id,
            self.database_id,
            collection,
            provenance,
            violation,
        )
        .await
    }
}

// ── NoOp dispatcher (loud failure) ──────────────────────────────────────────

/// Dispatcher used when `SharedState` is unavailable.
///
/// Returns a loud `Internal` error — intentionally NOT a silent no-op.
pub struct NoOpColumnarDeleteDispatcher;

#[async_trait]
impl ColumnarDeleteDispatcher for NoOpColumnarDeleteDispatcher {
    async fn dispatch_delete(
        &self,
        _tenant_id: TenantId,
        _vshard: VShardId,
        _collection: String,
        _write: ColumnarDeleteWrite,
        _provenance: SyncProvenance,
    ) -> crate::Result<Vec<u8>> {
        Err(super::raft_dispatch::noop_dispatch_error("columnar delete"))
    }
}

#[async_trait]
impl SyncRefusalDispatcher for NoOpColumnarDeleteDispatcher {
    async fn refuse(
        &self,
        _tenant_id: TenantId,
        _collection: &str,
        _provenance: SyncProvenance,
        _violation: ViolationType,
    ) -> crate::Result<Vec<u8>> {
        Err(super::raft_dispatch::noop_dispatch_error(
            "columnar delete sync refusal",
        ))
    }
}

// ── Handler ──────────────────────────────────────────────────────────────────

impl SyncSession {
    /// Process a columnar delete or truncate: decode the keys, dispatch to
    /// the Data Plane, and return an ACK frame.
    ///
    /// Typed outcomes preserve the durable frontier. Unknown outcomes close the session.
    /// An authorization refusal consumes the frame's sequence and rejects it.
    /// Unauthenticated sessions receive a fence without dispatch.
    pub async fn handle_columnar_delete<D: ColumnarDeleteDispatcher>(
        &mut self,
        msg: &ColumnarDeleteMsg,
        dispatcher: &D,
    ) -> Option<SyncFrame> {
        self.last_activity = std::time::Instant::now();

        // A truncate counts as one item.
        let total = match &msg.op {
            ColumnarDeleteOp::Keys { pks } => pks.len() as u64,
            ColumnarDeleteOp::Truncate { .. } => 1,
        };

        if let Some(reason) = self.entry_refusal(&msg.collection) {
            let ack = ColumnarDeleteAckMsg {
                collection: msg.collection.clone(),
                batch_id: msg.batch_id,
                accepted: 0,
                rejected: total,
                reject_reason: Some(reason),
                applied_seq: 0,
                status: AckStatus::Fenced,
            };
            return SyncFrame::try_encode(SyncMessageType::ColumnarDeleteAck, &ack);
        }

        // Decode every key before dispatch. Undecodable content has no durable verdict.
        let write = match &msg.op {
            ColumnarDeleteOp::Keys { pks } => {
                let mut decoded = Vec::with_capacity(pks.len());
                for (i, pk_bytes) in pks.iter().enumerate() {
                    match zerompk::from_msgpack::<Value>(pk_bytes) {
                        Ok(pk) => decoded.push(pk),
                        Err(e) => {
                            error!(
                                session = %self.session_id,
                                collection = %msg.collection,
                                batch_id = msg.batch_id,
                                key_index = i,
                                error = %e,
                                "columnar sync delete: key decode error; closing without a verdict"
                            );
                            // No durable verdict exists for undecodable content.
                            return None;
                        }
                    }
                }
                ColumnarDeleteWrite::Keys(decoded)
            }
            ColumnarDeleteOp::Truncate { erase_history } => ColumnarDeleteWrite::Truncate {
                erase_history: *erase_history,
            },
        };

        let tenant_id = self.tenant_id.unwrap_or(TenantId::new(0));
        let vshard =
            nodedb_types::CollectionKey::from_bare(self.database_id(), &msg.collection).vshard();
        let provenance = SyncProvenance {
            producer_id: self.producer_id,
            epoch: self.accepted_epoch,
            // The insert stream: inserts and deletes share one sequence order.
            stream_id: stream_id_for(EngineKind::Columnar, &msg.collection),
            seq: msg.seq,
        };

        debug!(
            session = %self.session_id,
            collection = %msg.collection,
            batch_id = msg.batch_id,
            items = total,
            lite_id = %msg.lite_id,
            "columnar delete: dispatching to Data Plane"
        );

        let wire = match dispatcher
            .dispatch_delete(
                tenant_id,
                vshard,
                msg.collection.clone(),
                write,
                provenance.clone(),
            )
            .await
        {
            Ok(payload_bytes) => super::ack_decode::decode_core_ack(&payload_bytes)?,
            Err(e) => {
                error!(
                    session = %self.session_id,
                    collection = %msg.collection,
                    batch_id = msg.batch_id,
                    error = %e,
                    "columnar delete dispatch returned an error"
                );
                super::authz_refusal::settle_dispatch_error(
                    dispatcher,
                    tenant_id,
                    &msg.collection,
                    provenance,
                    &e,
                )
                .await?
            }
        };

        // A refused frame removed nothing, so none of it counts as accepted.
        let accepted =
            if wire.accepted && matches!(wire.status, AckStatus::Applied | AckStatus::Duplicate) {
                total
            } else {
                0
            };
        self.mutations_processed += accepted;
        let ack = ColumnarDeleteAckMsg {
            collection: msg.collection.clone(),
            batch_id: msg.batch_id,
            accepted,
            rejected: total.saturating_sub(accepted),
            reject_reason: wire.reject_reason,
            applied_seq: wire.applied_seq,
            status: wire.status,
        };
        SyncFrame::try_encode(SyncMessageType::ColumnarDeleteAck, &ack)
    }
}

// ── Tests ─────────────────────────────────────────────────────────────────────

#[cfg(test)]
#[path = "columnar_delete_handler_tests.rs"]
mod tests;
