// SPDX-License-Identifier: BUSL-1.1

//! pgwire COPY-protocol bridge for the backup/restore wire surface and for
//! `COPY <array> FROM STDIN`, whose load lives in `array_copy`.
//!
//! - `intent_to_response()` runs in `SimpleQueryHandler::do_query`
//!   when `backup::detect()` recognises a wire COPY shape. It either
//!   returns a `Response::CopyOut` whose stream pulls bytes from
//!   `backup_tenant`, or registers per-connection state and returns
//!   `Response::CopyIn` so the client begins streaming bytes.
//! - `CopyHandler::on_copy_data` streams an array COPY's bytes into its
//!   load, or accumulates a restore's bytes (size-capped).
//! - `CopyHandler::on_copy_done` validates the envelope and dispatches
//!   `restore::restore_tenant`.

use std::fmt::Debug;
use std::sync::Arc;

use nodedb_types::error::sqlstate as ss;

use async_trait::async_trait;
use futures::stream;
use futures::{Sink, SinkExt};
use pgwire::api::copy::CopyHandler;
use pgwire::api::results::{CopyResponse, Response, Tag};
use pgwire::api::{ClientInfo, PgWireConnectionState};
use pgwire::error::{ErrorInfo, PgWireError, PgWireResult};
use pgwire::messages::PgWireBackendMessage;
use pgwire::messages::copy::{CopyData, CopyDone, CopyFail};

use crate::control::backup;
use crate::control::backup::state::AppendError;
use crate::control::backup::{CopyIntent, CopyTenantTarget};
use crate::control::security::audit::{ArcAuditEmitter, AuditEvent};
use crate::control::security::identity::{AuthenticatedIdentity, Permission};
use crate::control::security::request_scope::RequestAuthScope;
use crate::control::server::shared::backup_metering::{
    admit_backup_restore_quota, meter_backup_restore,
};
use crate::control::server::shared::session::{ConnectionId, SessionId, SessionStore};
use crate::control::state::SharedState;
use crate::types::TenantId;

use super::array_copy::{ArrayCopyConn, ArrayCopyState, feed_array_copy, finish_array_copy};
use super::core::NodeDbPgHandler;

/// Hard cap on accumulated COPY IN bytes for one restore. 16 GiB matches
/// the envelope's default total cap; any larger payload is rejected
/// before it can drive unbounded server allocation.
const COPY_IN_CAP: u64 = 16 * 1024 * 1024 * 1024;

impl NodeDbPgHandler {
    /// Translate a recognised `CopyIntent` into a pgwire COPY response.
    pub(super) async fn intent_to_response(
        &self,
        identity: &AuthenticatedIdentity,
        session_id: SessionId,
        intent: CopyIntent,
    ) -> PgWireResult<Response> {
        // Blacklist + account status, no rate limit: backup/restore is
        // admin-scoped bulk data movement, not the per-query traffic the
        // rate-limiter's cost table models, so charging it against a query
        // rate limit will throttle a legitimate restore. A blacklisted or
        // suspended/banned account must not be able to run backup or
        // restore, though — `check_blacklist_and_status` runs that half of
        // `check_request_admission`'s gate (plus the internal-service
        // exemption every other transport gets) using this connection's
        // real peer address.
        let peer_addr = match session_id {
            SessionId::Connection(connection_id) => self
                .sessions
                .connection_metadata(connection_id)
                .map(|metadata| metadata.peer_addr)
                .ok_or_else(|| {
                    PgWireError::UserError(Box::new(ErrorInfo::new(
                        "FATAL".to_owned(),
                        nodedb_types::error::sqlstate::INTERNAL_ERROR.to_owned(),
                        "connection session metadata is unavailable".to_owned(),
                    )))
                })?,
            SessionId::LegacySocket(peer_addr) => peer_addr,
        };
        let database_id = identity
            .default_database
            .unwrap_or(crate::types::DatabaseId::DEFAULT);
        let peer_addr = peer_addr.to_string();
        let request = crate::control::security::request_scope::ClientRequestScope::for_database(
            identity,
            self.state.auth_stores(),
            database_id,
            &peer_addr,
        )
        .map_err(typed)?;
        if matches!(&intent, CopyIntent::RestoreTenant { .. }) {
            crate::control::server::session_auth::check_write_admission(&self.state, &request)
        } else {
            crate::control::server::session_auth::check_blacklist_and_status(&self.state, &request)
        }
        .map_err(|e| crate::control::server::pgwire::types::error_to_pg(&e))?;

        // Backup and restore both operate on a whole tenant — authorize
        // against the tenant-scoped `Backup` permission. Superuser bypasses
        // the grant check; everyone else is held to their own tenant and
        // needs `GRANT BACKUP ON TENANT`.
        let tenant_target = match &intent {
            CopyIntent::BackupTenant { tenant } | CopyIntent::RestoreTenant { tenant, .. } => {
                tenant
            }
        };
        let tenant_id = self.resolve_copy_tenant(identity, tenant_target)?;

        match intent {
            CopyIntent::BackupTenant { .. } => {
                // A spent hard quota refuses the backup before it reads a
                // byte. The charge below is on the success path and so can
                // never be where a cap blocks anything.
                admit_backup_restore_quota(&self.state, request.scope(), tenant_id)
                    .map_err(typed)?;
                let tid = TenantId::new(tenant_id);
                let action = format!("COPY (BACKUP TENANT {tenant_id}) TO STDOUT");
                self.state
                    .audit_record_strict(
                        AuditEvent::ActionIntent,
                        Some(tid),
                        &identity.username,
                        &action,
                    )
                    .map_err(typed)?;
                self.state.audit_record(
                    AuditEvent::SnapshotBegin,
                    Some(tid),
                    &identity.username,
                    &action,
                );
                let bytes = backup::backup_tenant(&self.state, tenant_id)
                    .await
                    .map_err(typed)?;
                let size = bytes.len();
                // Metered here, on the success path, before the response is
                // built below — there is no `PhysicalPlan` for a whole-tenant
                // backup, so the collection dimension is a synthetic
                // `tenant:<id>` marker rather than a real collection name.
                // `rows: None` — the backup produces a byte blob, not a row
                // count; `meter_dispatch` charges one unit for `None`.
                meter_backup_restore(&self.state, request.scope(), tenant_id, None);
                self.state.audit_record(
                    AuditEvent::SnapshotEnd,
                    Some(tid),
                    &identity.username,
                    &format!("{action} wrote {size} bytes"),
                );
                let copy_data = Ok(CopyData::new(bytes));
                let stream = stream::once(async move { copy_data });
                Ok(Response::CopyOut(CopyResponse::new(0, 0, stream)))
            }
            CopyIntent::RestoreTenant { dry_run, force, .. } => {
                if !dry_run && self.sessions.is_read_only_transaction(session_id) {
                    self.sessions.fail_transaction(session_id);
                    return Err(crate::control::server::pgwire::types::error_to_pg(
                        &crate::Error::ReadOnlyTransaction {
                            statement: "COPY RESTORE".to_owned(),
                        },
                    ));
                }
                let connection_id = match session_id {
                    SessionId::Connection(connection_id) => connection_id,
                    SessionId::LegacySocket(_) => {
                        return Err(sqlstate(
                            ss::INTERNAL_ERROR,
                            "COPY restore requires a typed connection",
                        ));
                    }
                };
                self.restore_state.begin(
                    connection_id.get(),
                    backup::RestorePending::new(
                        tenant_id,
                        dry_run,
                        force,
                        COPY_IN_CAP,
                        identity.clone(),
                    ),
                );
                // Empty out-stream — server tells client "send me bytes".
                let empty = stream::empty();
                Ok(Response::CopyIn(CopyResponse::new(0, 0, empty)))
            }
        }
    }

    /// Resolve the target tenant for a wire `COPY` backup/restore.
    ///
    /// Non-superusers are restricted to their own tenant; an unknown tenant
    /// name produces the identical cross-tenant refusal so callers cannot
    /// enumerate tenant names.
    fn resolve_copy_tenant(
        &self,
        identity: &AuthenticatedIdentity,
        target: &CopyTenantTarget,
    ) -> PgWireResult<u64> {
        if !identity.is_superuser {
            let matches_own = match target {
                CopyTenantTarget::Id(id) => TenantId::new(*id) == identity.tenant_id,
                CopyTenantTarget::Name(name) => self
                    .state
                    .credentials
                    .catalog()
                    .load_all_tenants()
                    .map_err(typed)?
                    .into_iter()
                    .any(|t| t.tenant_id == identity.tenant_id.as_u64() && t.name == *name),
            };
            if !matches_own {
                self.state.audit_record(
                    AuditEvent::PermissionDenied,
                    Some(identity.tenant_id),
                    &identity.username,
                    "backup and restore of another tenant require superuser",
                );
                return Err(sqlstate(
                    ss::INSUFFICIENT_PRIVILEGE,
                    "permission denied: backup and restore of another tenant require superuser",
                ));
            }
            let tenant_id = identity.tenant_id;
            let emitter = ArcAuditEmitter(Arc::clone(&self.state.audit));
            let allowed = self.state.permissions.check_tenant(
                identity,
                Permission::Backup,
                tenant_id,
                &self.state.roles,
                &emitter,
            );
            if !allowed {
                return Err(sqlstate(
                    ss::INSUFFICIENT_PRIVILEGE,
                    "permission denied: BACKUP permission on the tenant required",
                ));
            }
            return Ok(tenant_id.as_u64());
        }

        match target {
            CopyTenantTarget::Id(id) => Ok(*id),
            CopyTenantTarget::Name(name) => {
                let stored = self
                    .state
                    .credentials
                    .catalog()
                    .find_tenant_by_name(name)
                    .map_err(typed)?
                    .ok_or_else(|| {
                        sqlstate(
                            ss::UNDEFINED_OBJECT,
                            &format!("tenant '{name}' does not exist"),
                        )
                    })?;
                Ok(stored.tenant_id)
            }
        }
    }
}

/// CopyHandler shared by the factory's per-connection handler. Holds
/// only the `Arc<RestoreState>` it needs — the rest of the SharedState
/// is reachable via the cloned handle for the dispatch on `on_copy_done`.
pub struct NodeDbCopyHandler {
    pub state: Arc<SharedState>,
    pub restore_state: Arc<backup::RestoreState>,
    /// Open `COPY <array> FROM STDIN` loads, keyed by connection.
    pub array_copy: Arc<ArrayCopyState>,
    /// The session store, for the transaction an array load runs in.
    pub sessions: Arc<SessionStore>,
    pub connection_id: ConnectionId,
}

#[async_trait]
impl CopyHandler for NodeDbCopyHandler {
    async fn on_copy_data<C>(&self, _client: &mut C, copy_data: CopyData) -> PgWireResult<()>
    where
        C: ClientInfo + Sink<PgWireBackendMessage> + Unpin + Send + Sync,
        C::Error: Debug,
        PgWireError: From<<C as Sink<PgWireBackendMessage>>::Error>,
    {
        let id = self.connection_id.get();
        let array_conn = ArrayCopyConn {
            state: &self.state,
            sessions: &self.sessions,
            session_id: SessionId::Connection(self.connection_id),
            copies: &self.array_copy,
            conn_id: id,
        };
        // Boxed: an array load dispatches whole statements, and inlining that
        // future here nests past the layout limit.
        if Box::pin(feed_array_copy(&array_conn, &copy_data.data)).await? {
            return Ok(());
        }
        match self.restore_state.append(id, &copy_data.data) {
            Ok(()) => Ok(()),
            Err(e @ AppendError::NotPending) => {
                Err(sqlstate(ss::FEATURE_NOT_SUPPORTED, &e.to_string()))
            }
            Err(e @ AppendError::OverCap { .. }) => {
                self.restore_state.cancel(id);
                Err(sqlstate(ss::PROGRAM_LIMIT_EXCEEDED, &e.to_string()))
            }
        }
    }

    async fn on_copy_fail<C>(&self, _client: &mut C, _fail: CopyFail) -> PgWireError
    where
        C: ClientInfo + Sink<PgWireBackendMessage> + Unpin + Send + Sync,
        C::Error: Debug,
        PgWireError: From<<C as Sink<PgWireBackendMessage>>::Error>,
    {
        if let Some(pending) = self.array_copy.take(self.connection_id.get()) {
            self.sessions
                .fail_transaction(SessionId::Connection(self.connection_id));
            Box::pin(pending.rollback()).await;
            return sqlstate(ss::QUERY_CANCELED.0, "COPY aborted by the client");
        }
        cancel_restore(&self.restore_state, self.connection_id);
        sqlstate(ss::QUERY_CANCELED.0, "COPY restore aborted")
    }

    async fn on_copy_done<C>(&self, client: &mut C, _done: CopyDone) -> PgWireResult<()>
    where
        C: ClientInfo + Sink<PgWireBackendMessage> + Unpin + Send + Sync,
        C::Error: Debug,
        PgWireError: From<<C as Sink<PgWireBackendMessage>>::Error>,
    {
        let id = self.connection_id.get();
        if let Some(pending) = self.array_copy.take(id) {
            let session_id = SessionId::Connection(self.connection_id);
            // Boxed: an array load dispatches whole statements, and inlining
            // that future here nests past the layout limit.
            let rows = Box::pin(finish_array_copy(
                &self.state,
                &self.sessions,
                session_id,
                pending,
                &client.socket_addr().to_string(),
            ))
            .await?;
            return complete_copy_in(client, Tag::new("COPY").with_rows(rows as usize)).await;
        }
        let pending = self.restore_state.take(id).ok_or_else(|| {
            sqlstate(
                ss::FEATURE_NOT_SUPPORTED,
                "no restore pending on this connection",
            )
        })?;
        // Scope resolved here rather than only below, so the quota gate can
        // refuse the restore before it writes anything — the charge further
        // down is on the success path and so can never refuse anything.
        let database_id = pending
            .identity
            .default_database
            .unwrap_or(crate::types::DatabaseId::DEFAULT);
        let scope = RequestAuthScope::for_database(
            &pending.identity,
            self.state.auth_stores(),
            database_id,
        )
        .map_err(typed)?;
        // The lockdown can start after the COPY opened and before it ends.
        crate::control::server::session_auth::check_lockdown(
            &self.state,
            &pending.identity,
            &client.socket_addr().to_string(),
        )
        .map_err(typed)?;
        admit_backup_restore_quota(&self.state, &scope, pending.tenant_id).map_err(typed)?;

        let tid = TenantId::new(pending.tenant_id);
        let action = format!("COPY tenant_restore({}) FROM STDIN", pending.tenant_id);
        if !pending.dry_run {
            self.state
                .audit_record_strict(
                    AuditEvent::ActionIntent,
                    Some(tid),
                    &pending.identity.username,
                    &action,
                )
                .map_err(typed)?;
            self.state.audit_record(
                AuditEvent::RestoreBegin,
                Some(tid),
                &pending.identity.username,
                &action,
            );
        }

        let stats = backup::restore_tenant(
            &self.state,
            pending.tenant_id,
            &pending.bytes,
            pending.dry_run,
            pending.force,
        )
        .await
        .map_err(typed)?;
        // pgwire does not auto-send CommandComplete after `on_copy_done`
        // returns Ok — the trait contract leaves message construction to
        // the handler. Send a `RESTORE TENANT N <op-count>` tag so the
        // client's COPY IN sink can complete.
        let rows =
            stats.documents + stats.kv_tables + stats.vectors + stats.timeseries + stats.edges;
        // Metered on the success path, using the same `rows` count the
        // command tag below reports, and the same scope the quota gate above
        // resolved — `pending.identity` is the caller who opened this COPY IN
        // back in `intent_to_response`, carried through `RestorePending`
        // since this per-connection `CopyHandler` has no identity of its own.
        meter_backup_restore(&self.state, &scope, pending.tenant_id, Some(rows as u64));
        if !pending.dry_run {
            self.state.audit_record(
                AuditEvent::RestoreEnd,
                Some(tid),
                &pending.identity.username,
                &format!("{action} verified {} rows", stats.verified_rows),
            );
        }
        complete_copy_in(client, Tag::new("RESTORE TENANT").with_rows(rows)).await
    }
}

/// Send the COPY's CommandComplete `tag` and leave the COPY-in state.
async fn complete_copy_in<C>(client: &mut C, tag: Tag) -> PgWireResult<()>
where
    C: ClientInfo + Sink<PgWireBackendMessage> + Unpin + Send + Sync,
    C::Error: Debug,
    PgWireError: From<<C as Sink<PgWireBackendMessage>>::Error>,
{
    client
        .send(PgWireBackendMessage::CommandComplete(tag.into()))
        .await
        .map_err(|e| {
            sqlstate(
                ss::INTERNAL_ERROR,
                &format!("CommandComplete send failed: {e:?}"),
            )
        })?;
    // Leave the COPY-in-progress state so the next Sync from the
    // client gets dispatched normally. pgwire's `process_message`
    // only routes Sync via the `AwaitingSync` arm.
    client.set_state(PgWireConnectionState::AwaitingSync);
    Ok(())
}

fn cancel_restore(state: &backup::RestoreState, connection_id: ConnectionId) {
    state.cancel(connection_id.get());
}

fn sqlstate(code: &str, message: &str) -> PgWireError {
    PgWireError::UserError(Box::new(ErrorInfo::new(
        "ERROR".into(),
        code.into(),
        message.into(),
    )))
}

/// Render a backup or restore error with its own SQLSTATE: a spent quota,
/// a tenant mismatch or a wrong key keeps its class. The restore
/// orchestrator already scrubs envelope errors before they reach here.
fn typed(e: crate::Error) -> PgWireError {
    super::super::types::error_to_pg(&e)
}

#[cfg(test)]
mod tests {
    use super::*;

    use crate::bridge::dispatch::Dispatcher;
    use crate::config::auth::AuthMode;
    use crate::control::security::identity::{AuthMethod, DatabaseSet, Role};
    use crate::wal::WalManager;

    fn test_handler() -> (NodeDbPgHandler, tempfile::TempDir) {
        let dir = tempfile::tempdir().expect("create test directory");
        let wal = Arc::new(
            WalManager::open_for_testing(&dir.path().join("test.wal")).expect("open test WAL"),
        );
        let (dispatcher, _data_sides) = Dispatcher::new(1, 64);
        let state = SharedState::new(dispatcher, wal).expect("construct shared state");
        (NodeDbPgHandler::new(state, AuthMode::Trust), dir)
    }

    fn identity(user_id: u64) -> AuthenticatedIdentity {
        AuthenticatedIdentity::new_regular(
            user_id,
            "copy-user",
            TenantId::new(1),
            AuthMethod::Trust,
            vec![Role::ReadWrite],
            None,
            DatabaseSet::All,
        )
    }

    /// `intent_to_response` runs the blacklist and account-status check, so a
    /// blacklisted client cannot run backup/restore.
    #[tokio::test]
    async fn intent_to_response_rejects_blacklisted_identity() {
        let (handler, _dir) = test_handler();
        let identity = identity(101);
        handler
            .state
            .blacklist
            .blacklist_user(&identity.user_id.to_string(), "test ban", "admin", 0)
            .expect("blacklist user");

        let result = handler
            .intent_to_response(
                &identity,
                handler.session_id,
                CopyIntent::BackupTenant {
                    tenant: CopyTenantTarget::Id(1),
                },
            )
            .await;

        assert!(
            result.is_err(),
            "a blacklisted identity must be rejected before backup/restore runs"
        );
    }

    /// A suspended JIT-provisioned account must not be able to run
    /// backup/restore, even though this door skips the rate limiter.
    #[tokio::test]
    async fn intent_to_response_rejects_suspended_account() {
        let (handler, _dir) = test_handler();
        let identity = identity(102);
        handler
            .state
            .auth_users
            .upsert(crate::control::security::jit::auth_user::AuthUserRecord {
                id: crate::control::security::jit::auth_user::namespaced_auth_user_key(
                    identity.tenant_id.as_u64(),
                    identity.auth_user_provider(),
                    &identity.user_id.to_string(),
                ),
                username: identity.username.clone(),
                email: String::new(),
                tenant_id: identity.tenant_id.as_u64(),
                provider: identity.auth_user_provider().into(),
                first_seen: 0,
                last_seen: 0,
                is_active: false,
                status: crate::control::security::auth_context::AuthStatus::Suspended,
                is_external: true,
                synced_claims: std::collections::HashMap::new(),
                escalation_suspensions: 0,
            })
            .expect("register suspended auth user");

        let result = handler
            .intent_to_response(
                &identity,
                handler.session_id,
                CopyIntent::BackupTenant {
                    tenant: CopyTenantTarget::Id(1),
                },
            )
            .await;

        assert!(
            result.is_err(),
            "a suspended account must be rejected before backup/restore runs"
        );
    }

    #[test]
    fn copy_fail_cancels_only_the_exact_pending_restore() {
        let state = backup::RestoreState::new();
        let first = ConnectionId::new(1).unwrap_or_else(|_| unreachable!());
        let second = ConnectionId::new(2).unwrap_or_else(|_| unreachable!());
        state.begin(
            first.get(),
            backup::RestorePending::new(1, false, false, 16, identity(1)),
        );
        state.begin(
            second.get(),
            backup::RestorePending::new(1, false, false, 16, identity(2)),
        );

        cancel_restore(&state, first);

        assert_eq!(
            state.append(first.get(), b"x"),
            Err(AppendError::NotPending)
        );
        assert!(state.append(second.get(), b"x").is_ok());
    }

    /// `meter_backup_restore` is called unconditionally from both the backup
    /// success arm of `intent_to_response` and the restore success tail of
    /// `on_copy_done` — never from an error path in either (see the source
    /// above: it runs after `?` has already propagated any failure) — so
    /// covering it directly here exercises the same enabled/disabled and
    /// row-count behavior every call site relies on.
    #[test]
    fn metering_disabled_by_default_records_nothing() {
        let (handler, _dir) = test_handler();
        assert!(
            !handler.state.metering_config.enabled,
            "default is disabled"
        );
        let user = identity(1);
        let scope = RequestAuthScope::for_database(
            &user,
            handler.state.auth_stores(),
            crate::types::DatabaseId::DEFAULT,
        )
        .expect("resolve request scope");

        meter_backup_restore(&handler.state, &scope, 7, Some(42));

        assert_eq!(handler.state.usage_counter.total_tokens(), 0);
    }

    #[test]
    fn enabled_backup_restore_records_one_event_for_the_tenant() {
        let dir = tempfile::tempdir().expect("create test directory");
        let wal = Arc::new(
            WalManager::open_for_testing(&dir.path().join("test.wal")).expect("open test WAL"),
        );
        let (dispatcher, _data_sides) = Dispatcher::new(1, 64);
        let mut state = SharedState::new(dispatcher, wal).expect("construct shared state");
        // Sole owner at this point — construction below is the only clone.
        std::sync::Arc::get_mut(&mut state)
            .expect("sole owner in test")
            .metering_config
            .enabled = true;
        let handler = NodeDbPgHandler::new(state, AuthMode::Trust);
        let user = identity(1);
        let scope = RequestAuthScope::for_database(
            &user,
            handler.state.auth_stores(),
            crate::types::DatabaseId::DEFAULT,
        )
        .expect("resolve request scope");

        meter_backup_restore(&handler.state, &scope, 7, Some(42));

        let events = handler.state.usage_counter.drain();
        assert_eq!(events.len(), 1);
        assert_eq!(events[0].collection, "tenant:7");
        assert_eq!(events[0].engine, "meta");
        assert_eq!(events[0].tokens, 42);
    }

    #[tokio::test]
    async fn intent_to_response_rejects_cross_tenant_backup_and_restore_even_with_grant() {
        let (handler, _dir) = test_handler();
        let user = identity(103);
        // Even an explicit Backup grant on tenant 2 must not let a non-superuser
        // in tenant 1 back up or restore tenant 2.
        handler
            .state
            .permissions
            .grant(
                &crate::control::security::permission::tenant_target(TenantId::new(2)),
                &format!("user:{}", user.username),
                Permission::Backup,
                "nodedb",
                None,
            )
            .expect("grant tenant backup");

        for intent in [
            CopyIntent::BackupTenant {
                tenant: CopyTenantTarget::Id(2),
            },
            CopyIntent::RestoreTenant {
                tenant: CopyTenantTarget::Id(2),
                dry_run: false,
                force: false,
            },
        ] {
            let err = handler
                .intent_to_response(&user, handler.session_id, intent)
                .await
                .expect_err("cross-tenant backup/restore must require superuser");
            assert!(
                err.to_string().contains("another tenant require superuser"),
                "unexpected error: {err}"
            );
        }
    }

    fn pg_code_and_message(err: PgWireError) -> (String, String) {
        match err {
            PgWireError::UserError(info) => (info.code.clone(), info.message.clone()),
            other => panic!("expected PgWireError::UserError, got {other:?}"),
        }
    }

    #[tokio::test]
    async fn non_superuser_by_name_matches_only_own_tenant_with_no_oracle() {
        use crate::control::security::catalog::StoredTenant;

        let (handler, _dir) = test_handler();
        let catalog = handler.state.credentials.catalog();
        for (id, name, admin) in [(1, "alpha", "alpha_admin"), (2, "beta", "beta_admin")] {
            catalog
                .put_tenant(&StoredTenant {
                    tenant_id: id,
                    name: name.to_string(),
                    created_at: 0,
                    is_active: true,
                    admin_username: admin.to_string(),
                })
                .expect("put tenant");
        }
        let user = identity(104);
        handler
            .state
            .permissions
            .grant(
                &crate::control::security::permission::tenant_target(TenantId::new(2)),
                &format!("user:{}", user.username),
                Permission::Backup,
                "nodedb",
                None,
            )
            .expect("grant tenant 2 backup");

        // Foreign tenant name and unknown tenant name must produce identical
        // refusals for both backup and restore.
        let b_foreign = pg_code_and_message(
            handler
                .intent_to_response(
                    &user,
                    handler.session_id,
                    CopyIntent::BackupTenant {
                        tenant: CopyTenantTarget::Name("beta".into()),
                    },
                )
                .await
                .expect_err("foreign tenant backup must fail"),
        );
        let b_unknown = pg_code_and_message(
            handler
                .intent_to_response(
                    &user,
                    handler.session_id,
                    CopyIntent::BackupTenant {
                        tenant: CopyTenantTarget::Name("nonexistent".into()),
                    },
                )
                .await
                .expect_err("unknown tenant backup must fail"),
        );
        assert_eq!(b_foreign, b_unknown);
        assert_eq!(b_foreign.0, "42501");

        let r_foreign = pg_code_and_message(
            handler
                .intent_to_response(
                    &user,
                    handler.session_id,
                    CopyIntent::RestoreTenant {
                        tenant: CopyTenantTarget::Name("beta".into()),
                        dry_run: false,
                        force: false,
                    },
                )
                .await
                .expect_err("foreign tenant restore must fail"),
        );
        let r_unknown = pg_code_and_message(
            handler
                .intent_to_response(
                    &user,
                    handler.session_id,
                    CopyIntent::RestoreTenant {
                        tenant: CopyTenantTarget::Name("nonexistent".into()),
                        dry_run: false,
                        force: false,
                    },
                )
                .await
                .expect_err("unknown tenant restore must fail"),
        );
        assert_eq!(r_foreign, r_unknown);
        assert_eq!(r_foreign.0, "42501");

        // Own tenant name passes the cross-tenant gate and reaches the
        // `Permission::Backup` check (no grant on tenant 1 yet).
        let own_no_grant = pg_code_and_message(
            handler
                .intent_to_response(
                    &user,
                    handler.session_id,
                    CopyIntent::BackupTenant {
                        tenant: CopyTenantTarget::Name("alpha".into()),
                    },
                )
                .await
                .expect_err("without Backup grant, own tenant backup must fail"),
        );
        assert_eq!(own_no_grant.0, "42501");
        assert!(
            own_no_grant
                .1
                .contains("BACKUP permission on the tenant required"),
            "own tenant name must resolve and hit BACKUP permission gate: {own_no_grant:?}"
        );

        // Superuser gets 42704 on unknown tenant name.
        let su = AuthenticatedIdentity::new_internal_service(
            0,
            "nodedb",
            TenantId::new(1),
            vec![Role::Superuser],
            true,
            None,
            DatabaseSet::All,
        );
        let su_unknown = pg_code_and_message(
            handler
                .intent_to_response(
                    &su,
                    handler.session_id,
                    CopyIntent::BackupTenant {
                        tenant: CopyTenantTarget::Name("nonexistent".into()),
                    },
                )
                .await
                .expect_err("superuser unknown tenant must return 42704"),
        );
        assert_eq!(su_unknown.0, "42704");
    }

    #[tokio::test]
    async fn intent_to_response_denies_backup_and_restore_for_database_roles_and_cluster_admin() {
        let (handler, _dir) = test_handler();
        for (idx, role) in [
            Role::DatabaseOwner(crate::types::DatabaseId::DEFAULT),
            Role::DatabaseOwner(crate::types::DatabaseId::new(2)),
            Role::DatabaseEditor(crate::types::DatabaseId::DEFAULT),
            Role::DatabaseReader(crate::types::DatabaseId::DEFAULT),
            Role::ClusterAdmin,
        ]
        .into_iter()
        .enumerate()
        {
            let caller = AuthenticatedIdentity::new_regular(
                200 + idx as u64,
                format!("role_user_{idx}"),
                TenantId::new(1),
                AuthMethod::Trust,
                vec![role.clone()],
                None,
                DatabaseSet::All,
            );
            for intent in [
                CopyIntent::BackupTenant {
                    tenant: CopyTenantTarget::Id(1),
                },
                CopyIntent::RestoreTenant {
                    tenant: CopyTenantTarget::Id(1),
                    dry_run: false,
                    force: false,
                },
            ] {
                let (code, msg) = pg_code_and_message(
                    handler
                        .intent_to_response(&caller, handler.session_id, intent)
                        .await
                        .expect_err("role without explicit BACKUP grant must be denied"),
                );
                assert_eq!(code, "42501", "role={role:?}");
                assert!(
                    msg.contains("BACKUP permission on the tenant required"),
                    "role={role:?}, msg={msg}"
                );
            }
        }
    }
}
