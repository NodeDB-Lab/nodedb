// SPDX-License-Identifier: BUSL-1.1

//! KV push dispatch for sync sessions.
//!
//! A Lite `KvPushMsg` becomes a `KvOp::Put` or `KvOp::Delete` carrying the
//! frame's sync provenance. It takes the durable route every client KV write
//! takes, tagged `EventSource::CrdtSync`:
//! - the funnel appends its redo record and a `SyncSeqAdvance` record under
//!   one outcome-floor window;
//! - a clustered write is proposed through Raft, and every replica gates it
//!   on the same stream mark;
//! - the Data Plane's sync gate answers the frame's ack.
//!
//! The session handler lives in `kv_session.rs`.

use async_trait::async_trait;

use nodedb_physical::physical_plan::KvOp;
use nodedb_types::sync::violation::ViolationType;
use nodedb_types::sync::wire::SyncProvenance;
use nodedb_types::{QualifiedCollection, RlsWriteCheck};

use super::authz_refusal::SyncRefusalDispatcher;
use crate::bridge::envelope::PhysicalPlan;
use crate::control::server::shared::clone_write::{
    CloneCheckedOutcome, InterceptAndAuthorizeParams, intercept_and_authorize,
};
use crate::event::EventSource;
use crate::types::{DatabaseId, TenantId, TraceId};

/// The write a KV push applies.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum KvPushWriteOp {
    /// Store `body` at the key. `ttl_ms` is `0` for an entry that never
    /// expires.
    Put { body: Vec<u8>, ttl_ms: u64 },
    /// Remove the key.
    Delete,
}

/// One KV push, ready to dispatch.
#[derive(Debug, Clone)]
pub struct KvPushWrite {
    pub collection: String,
    pub key: Vec<u8>,
    pub op: KvPushWriteOp,
    pub provenance: SyncProvenance,
}

/// Encapsulates the dispatch of a KV push.
#[async_trait]
pub trait KvPushDispatcher: SyncRefusalDispatcher {
    /// Apply `write` and return the Data Plane's `SyncAckResult` payload.
    async fn apply(&self, tenant_id: TenantId, write: KvPushWrite) -> crate::Result<Vec<u8>>;

    /// Move the stream mark past a frame whose content Origin refused, or one
    /// the clone copy-up applied outside the gate, so the producer's next
    /// frame is not a gap. A frame refused for a missing grant takes
    /// [`SyncRefusalDispatcher::refuse`] instead.
    async fn skip(
        &self,
        tenant_id: TenantId,
        collection: &str,
        provenance: SyncProvenance,
    ) -> crate::Result<Vec<u8>>;
}

// ── SharedState adapter ──────────────────────────────────────────────────────

/// Production dispatcher: runs admission, authorization and row-level
/// security, then the durable write route.
pub struct SharedStateKvDispatcher<'a> {
    pub shared: &'a crate::control::state::SharedState,
    pub(crate) identity: Option<&'a crate::control::security::identity::AuthenticatedIdentity>,
    pub(crate) verified_jwt:
        Option<&'a crate::control::security::jwks::registry::VerifiedJwtClaims>,
    pub(crate) session_id: Option<&'a str>,
    pub(crate) database_id: DatabaseId,
    /// The session's remote address, for the blacklist and risk checks.
    pub(crate) peer_addr: &'a str,
}

#[async_trait]
impl KvPushDispatcher for SharedStateKvDispatcher<'_> {
    async fn apply(&self, tenant_id: TenantId, write: KvPushWrite) -> crate::Result<Vec<u8>> {
        let identity = self.identity.ok_or_else(|| crate::Error::RejectedAuthz {
            tenant_id,
            resource: "authenticated sync identity required".into(),
        })?;
        let database_id = self.database_id;
        // A put binds its key's surrogate below. A binding is a write of the
        // collection, so the grant is checked before it.
        super::raft_dispatch::authorize_sync_collection(
            self.shared,
            self.identity,
            tenant_id,
            database_id,
            &write.collection,
        )?;
        let mut scope_builder = crate::control::security::request_scope::RequestAuthScope::builder(
            identity,
            self.shared.auth_stores(),
        )
        .with_session_database(Some(database_id))
        .with_optional_verified_jwt(self.verified_jwt);
        if let Some(session_id) = self.session_id {
            scope_builder = scope_builder.with_session_id(session_id);
        }
        let request = scope_builder.build_for_client(self.peer_addr)?;
        crate::control::server::session_auth::check_write_admission(self.shared, &request)?;
        self.shared.check_tenant_quota(tenant_id)?;

        let KvPushWrite {
            collection,
            key,
            op,
            provenance,
        } = write;
        let qualified = QualifiedCollection::new(database_id, &collection);
        let mut plan = match op {
            KvPushWriteOp::Put { body, ttl_ms } => PhysicalPlan::Kv(KvOp::Put {
                collection: qualified,
                // Resolved from the catalog before the write is journaled.
                declared_columns: nodedb_physical::physical_plan::KvDeclaredColumns::pending(),
                key: key.clone(),
                value: body,
                ttl_ms,
                surrogate: nodedb_types::Surrogate::new(0),
                rls_write_check: RlsWriteCheck::pending_injection(),
                returning: None,
                rls_filters: Vec::new(),
                provenance: Some(provenance.clone()),
            }),
            KvPushWriteOp::Delete => PhysicalPlan::Kv(KvOp::Delete {
                collection: qualified,
                keys: vec![key.clone()],
                rls_write_check: RlsWriteCheck::pending_injection(),
                returning: None,
                rls_filters: Vec::new(),
                provenance: Some(provenance.clone()),
            }),
        };
        super::raft_dispatch::apply_write_policy(
            self.shared,
            tenant_id,
            database_id,
            request.scope().auth(),
            &mut plan,
        )
        .await?;
        if let PhysicalPlan::Kv(KvOp::Put { surrogate, .. }) = &mut plan {
            *surrogate = crate::control::server::surrogate_exchange::assign_surrogate_routed(
                self.shared,
                nodedb_types::CollectionKey::from_bare(database_id, &collection),
                tenant_id,
                &key,
                crate::types::TraceId::ZERO,
            )
            .await?;
        }

        let task = nodedb_physical::physical_task::PhysicalTask {
            tenant_id,
            vshard_id: nodedb_types::CollectionKey::from_bare(database_id, &collection).vshard(),
            database_id,
            plan,
            post_set_op: nodedb_physical::physical_task::PostSetOp::None,
            txn_id: None,
        };
        let emitter = crate::control::security::audit::ArcAuditEmitter(std::sync::Arc::clone(
            &self.shared.audit,
        ));
        let checked = match intercept_and_authorize(InterceptAndAuthorizeParams {
            state: self.shared,
            task,
            identity,
            tenant_id,
            permissions: &self.shared.permissions,
            roles: &self.shared.roles,
            emitter: &emitter,
        })
        .await?
        {
            CloneCheckedOutcome::Proceed(checked) => checked,
            // The clone copy-up path applied the write itself, outside the
            // gate. The frame still takes its sequence.
            CloneCheckedOutcome::Handled(response) => {
                crate::control::server::shared::response_payload::payload_or_typed_error(response)?;
                return self.skip(tenant_id, &collection, provenance).await;
            }
        };
        let response =
            crate::control::server::dispatch_utils::dispatch_authorized_durable_write_with_source(
                self.shared,
                checked,
                TraceId::ZERO,
                EventSource::CrdtSync,
            )
            .await?;
        crate::control::server::shared::response_payload::payload_or_typed_error(response)
    }

    async fn skip(
        &self,
        tenant_id: TenantId,
        collection: &str,
        provenance: SyncProvenance,
    ) -> crate::Result<Vec<u8>> {
        let database_id = self.database_id;
        // A delete of no keys applies nothing. Its provenance moves the mark,
        // and the replicated apply's record makes the move durable.
        let plan = PhysicalPlan::Kv(KvOp::Delete {
            collection: QualifiedCollection::new(database_id, collection),
            keys: Vec::new(),
            rls_write_check: RlsWriteCheck::NoPolicyApplies,
            returning: None,
            rls_filters: Vec::new(),
            provenance: Some(provenance),
        });
        let response = super::raft_dispatch::dispatch_trusted_internal_sync_response(
            self.shared,
            tenant_id,
            database_id,
            nodedb_types::CollectionKey::from_bare(database_id, collection).vshard(),
            plan,
            EventSource::CrdtSync,
        )
        .await?;
        crate::control::server::shared::response_payload::payload_or_typed_error(response)
    }
}

#[async_trait]
impl SyncRefusalDispatcher for SharedStateKvDispatcher<'_> {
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
pub struct NoOpKvDispatcher;

#[async_trait]
impl KvPushDispatcher for NoOpKvDispatcher {
    async fn apply(&self, _tenant_id: TenantId, _write: KvPushWrite) -> crate::Result<Vec<u8>> {
        Err(super::raft_dispatch::noop_dispatch_error("kv push"))
    }

    async fn skip(
        &self,
        _tenant_id: TenantId,
        _collection: &str,
        _provenance: SyncProvenance,
    ) -> crate::Result<Vec<u8>> {
        Err(super::raft_dispatch::noop_dispatch_error("kv push skip"))
    }
}

#[async_trait]
impl SyncRefusalDispatcher for NoOpKvDispatcher {
    async fn refuse(
        &self,
        _tenant_id: TenantId,
        _collection: &str,
        _provenance: SyncProvenance,
        _violation: ViolationType,
    ) -> crate::Result<Vec<u8>> {
        Err(super::raft_dispatch::noop_dispatch_error("kv sync refusal"))
    }
}

#[cfg(test)]
mod tests {
    use std::collections::HashMap;
    use std::sync::Arc;
    use std::time::Duration;

    use nodedb_types::sync::wire::{EngineKind, stream_id_for};
    use nodedb_types::value::Value;

    use super::*;
    use crate::bridge::dispatch::Dispatcher;
    use crate::control::security::auth_lease::LeaseTiming;
    use crate::control::security::identity::{
        AuthMethod, AuthenticatedIdentity, DatabaseSet, Role,
    };
    use crate::control::security::permission_tree::TreeScope;
    use crate::control::security::permission_tree::types::{PermissionGrant, PermissionTreeDef};
    use crate::control::state::SharedState;
    use crate::wal::WalManager;

    fn kv_state() -> (
        Arc<SharedState>,
        Vec<crate::bridge::dispatch::CoreChannelDataSide>,
        tempfile::TempDir,
    ) {
        let dir = tempfile::tempdir().expect("tempdir");
        let wal = Arc::new(
            WalManager::open_for_testing(&dir.path().join("kv-handler.wal")).expect("wal"),
        );
        let (dispatcher, sides) = Dispatcher::new(1, 64);
        let state = SharedState::new(dispatcher, wal).expect("state");
        (state, sides, dir)
    }

    fn kv_identity(tenant: TenantId, db: DatabaseId) -> AuthenticatedIdentity {
        AuthenticatedIdentity::new_regular(
            42,
            "kv-sync-user",
            tenant,
            AuthMethod::Trust,
            vec![Role::ReadWrite],
            Some(db),
            DatabaseSet::Some(smallvec::smallvec![db]),
        )
    }

    async fn seed_kv_tree(
        state: &SharedState,
        tenant: TenantId,
        db: DatabaseId,
        level: Option<&str>,
    ) {
        let def = PermissionTreeDef {
            resource_column: "id".into(),
            graph_index: "kv_tree".into(),
            permission_table: "kv_grants".into(),
            levels: ["none", "viewer", "commenter", "editor", "owner"]
                .iter()
                .map(|l| (*l).to_owned())
                .collect(),
            read_level: "viewer".into(),
            write_level: "editor".into(),
            delete_level: "owner".into(),
        };
        let scope = TreeScope::new(db, tenant.as_u64());
        let mut cache = state.permission_cache.write().await;
        cache.register_tree_def(scope.collection("sessions"), def);
        if let Some(level) = level {
            cache.put_grant(
                scope,
                &PermissionGrant {
                    resource_id: "r1".into(),
                    grantee: "42".into(),
                    level: level.into(),
                    inherited: false,
                },
            );
        }
        cache.progress_mut().install_reload(&[]);
    }

    fn provenance(collection: &str, seq: u64) -> SyncProvenance {
        SyncProvenance {
            producer_id: 1,
            epoch: 1,
            stream_id: stream_id_for(EngineKind::Kv, collection),
            seq,
        }
    }

    #[tokio::test]
    async fn kv_sync_apply_enforces_fenced_permission_tree_before_dispatch() {
        let tenant = TenantId::new(1);
        let db = DatabaseId::DEFAULT;
        let (state, mut sides, _dir) = kv_state();
        let identity = kv_identity(tenant, db);
        seed_kv_tree(&state, tenant, db, Some("editor")).await;

        let dispatcher = SharedStateKvDispatcher {
            shared: &state,
            identity: Some(&identity),
            verified_jwt: None,
            session_id: None,
            database_id: db,
            peer_addr: "127.0.0.1:4000",
        };
        let body = nodedb_types::value_to_msgpack(&Value::Object(HashMap::from([(
            "owner".to_string(),
            Value::String("42".to_string()),
        )])))
        .expect("encode body");

        // Delete requires owner level; editor is rejected before Data-Plane dispatch.
        let err = dispatcher
            .apply(
                tenant,
                KvPushWrite {
                    collection: "sessions".into(),
                    key: b"k1".to_vec(),
                    op: KvPushWriteOp::Delete,
                    provenance: provenance("sessions", 1),
                },
            )
            .await
            .expect_err("delete without owner level must fail closed");
        assert!(
            matches!(&err, crate::Error::RejectedAuthz { resource, .. } if resource.contains("permission tree")),
            "expected permission tree denial, got {err:?}"
        );

        // Lapsed cluster authorization lease rejects Put before Data-Plane dispatch.
        let timing = LeaseTiming::from_raft(Duration::from_millis(2), Duration::from_millis(1))
            .expect("timing");
        assert!(state.authorization_fence.install_timing(timing));
        let behind = dispatcher
            .apply(
                tenant,
                KvPushWrite {
                    collection: "sessions".into(),
                    key: b"k2".to_vec(),
                    op: KvPushWriteOp::Put { body, ttl_ms: 0 },
                    provenance: provenance("sessions", 2),
                },
            )
            .await
            .expect_err("lapsed cluster lease must reject Put via auth fence");
        assert!(
            matches!(behind, crate::Error::AuthorizationStateBehind { .. }),
            "expected AuthorizationStateBehind, got {behind:?}"
        );
        assert!(
            sides.remove(0).request_rx.try_pop().is_err(),
            "denied sync KV writes must never dispatch to Data Plane"
        );
    }
}
