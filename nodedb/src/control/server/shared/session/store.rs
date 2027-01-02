// SPDX-License-Identifier: BUSL-1.1

//! Concurrent session store keyed by collision-free session identities.

use std::collections::HashMap;
use std::sync::atomic::Ordering::Relaxed;
use std::sync::{Arc, RwLock};

use nodedb_types::DatabaseId;

use crate::types::TenantId;

use super::connection::{ConnectionId, ConnectionMetadata, ConnectionRegistrationError, SessionId};
use super::state::{ConnSession, TransactionState, now_unix_ms};

struct SessionEntry {
    session: ConnSession,
    metadata: Option<ConnectionMetadata>,
}

impl SessionEntry {
    fn legacy() -> Self {
        Self {
            session: ConnSession::new(),
            metadata: None,
        }
    }

    fn connection(metadata: ConnectionMetadata) -> Self {
        Self {
            session: ConnSession::new(),
            metadata: Some(metadata),
        }
    }
}

/// Concurrent session store with typed connection registrations and legacy
/// socket-address compatibility.
pub struct SessionStore {
    sessions: RwLock<HashMap<SessionId, SessionEntry>>,
}

impl Default for SessionStore {
    fn default() -> Self {
        Self::new()
    }
}

impl SessionStore {
    pub fn new() -> Self {
        Self {
            sessions: RwLock::new(HashMap::new()),
        }
    }

    /// Preserve the legacy address-keyed session behavior.
    pub fn ensure_session(&self, addr: std::net::SocketAddr) {
        let mut sessions = self.sessions.write().unwrap_or_else(|p| p.into_inner());
        sessions
            .entry(SessionId::from(addr))
            .or_insert_with(SessionEntry::legacy);
    }

    /// Park a connection's scoped admission permit on its session.
    ///
    /// Returns `false` when no session is registered under `id`; the permit is
    /// then dropped, releasing the slots it holds. Any permit already parked is
    /// replaced and released.
    pub fn set_admission_permit(
        &self,
        id: impl Into<SessionId>,
        permit: crate::control::server::admission::ScopedConnectionPermit,
    ) -> bool {
        self.write_session(id, move |session| {
            session.admission_permit = Some(permit);
        })
        .is_some()
    }

    /// Park the session's registry binding on its entry. Returns `false` when no
    /// session is registered under `id`, and the dropped binding removes its row.
    pub fn set_binding(
        &self,
        id: impl Into<SessionId>,
        binding: Arc<crate::control::security::sessions::SessionBinding>,
    ) -> bool {
        self.write_session(id, move |session| {
            session.binding = Some(binding);
        })
        .is_some()
    }

    /// The session's registry binding, once startup has parked it.
    pub fn binding(
        &self,
        id: impl Into<SessionId>,
    ) -> Option<Arc<crate::control::security::sessions::SessionBinding>> {
        self.read_session(id, |session| session.binding.clone())
            .flatten()
    }

    /// Record the pgwire backend PID advertised in `BackendKeyData`.
    pub fn set_backend_pid(&self, id: impl Into<SessionId>, pid: i32) {
        self.write_session(id, move |session| {
            session.backend_pid = Some(pid);
        });
    }

    /// Return the pgwire backend PID recorded for this session, if any.
    pub fn backend_pid(&self, id: impl Into<SessionId>) -> Option<i32> {
        self.read_session(id, |session| session.backend_pid)
            .flatten()
    }

    /// Register one immutable typed connection. Existing registrations are
    /// never overwritten, including registrations with matching endpoints.
    pub fn register_connection(
        &self,
        id: ConnectionId,
        metadata: ConnectionMetadata,
    ) -> Result<(), ConnectionRegistrationError> {
        let mut sessions = self.sessions.write().unwrap_or_else(|p| p.into_inner());
        let key = SessionId::from(id);
        if sessions.contains_key(&key) {
            return Err(ConnectionRegistrationError::Duplicate(id));
        }
        sessions.insert(key, SessionEntry::connection(metadata));
        Ok(())
    }

    /// Return immutable accept-time metadata for a registered connection.
    pub fn connection_metadata(&self, id: ConnectionId) -> Option<ConnectionMetadata> {
        let sessions = self.sessions.read().unwrap_or_else(|p| p.into_inner());
        sessions
            .get(&SessionId::from(id))
            .and_then(|entry| entry.metadata)
    }

    /// Snapshot registered typed connections and their immutable metadata.
    pub fn connection_snapshot(&self) -> Vec<(ConnectionId, ConnectionMetadata)> {
        let sessions = self.sessions.read().unwrap_or_else(|p| p.into_inner());
        sessions
            .iter()
            .filter_map(|(key, entry)| match (key, entry.metadata) {
                (SessionId::Connection(id), Some(metadata)) => Some((*id, metadata)),
                _ => None,
            })
            .collect()
    }

    /// Count registered typed connections per current database.
    ///
    /// A connection without a current database counts under `DatabaseId::DEFAULT`.
    /// Legacy socket-keyed sessions are not connections and never count.
    pub fn connections_by_database(&self) -> HashMap<DatabaseId, u64> {
        let sessions = self.sessions.read().unwrap_or_else(|p| p.into_inner());
        let mut counts = HashMap::new();
        for entry in sessions.values().filter(|e| e.metadata.is_some()) {
            let db = entry
                .session
                .current_database
                .unwrap_or(DatabaseId::DEFAULT);
            *counts.entry(db).or_insert(0) += 1;
        }
        counts
    }

    /// Snapshot only exact typed connections for administrative display.
    pub fn connection_snapshot_with_state(
        &self,
    ) -> Vec<(ConnectionId, ConnectionMetadata, TransactionState)> {
        let sessions = self
            .sessions
            .read()
            .unwrap_or_else(|poison| poison.into_inner());
        let mut snapshot: Vec<_> = sessions
            .iter()
            .filter_map(|(key, entry)| match (key, entry.metadata) {
                (SessionId::Connection(id), Some(metadata)) => {
                    Some((*id, metadata, entry.session.tx_state))
                }
                _ => None,
            })
            .collect();
        snapshot.sort_unstable_by_key(|(id, _, _)| *id);
        snapshot
    }

    /// Remove a session (connection closed).
    pub fn remove(&self, id: impl Into<SessionId>) {
        let mut sessions = self.sessions.write().unwrap_or_else(|p| p.into_inner());
        sessions.remove(&id.into());
    }

    pub fn all_sessions(&self) -> Vec<(String, String)> {
        let sessions = self.sessions.read().unwrap_or_else(|p| p.into_inner());
        sessions
            .iter()
            .map(|(id, entry)| {
                let label = match id {
                    SessionId::Connection(id) => format!("connection:{id}"),
                    SessionId::LegacySocket(addr) => addr.to_string(),
                };
                let tx = match entry.session.tx_state {
                    TransactionState::Idle => "idle",
                    TransactionState::InBlock => "in_transaction",
                    TransactionState::Failed => "failed",
                };
                (label, tx.to_string())
            })
            .collect()
    }

    pub fn count(&self) -> usize {
        let sessions = self.sessions.read().unwrap_or_else(|p| p.into_inner());
        sessions.len()
    }

    pub fn get_cached_plan<F>(
        &self,
        id: impl Into<SessionId>,
        database_id: DatabaseId,
        tenant_id: nodedb_types::TenantId,
        sql: &str,
        current_version: F,
        policies: crate::control::planner::descriptor_set::PolicyVersions,
    ) -> Option<(
        Vec<nodedb_physical::physical_task::PhysicalTask>,
        crate::control::planner::descriptor_set::DescriptorVersionSet,
        crate::control::server::response_shape::schema::OutputSchema,
    )>
    where
        F: Fn(
            &nodedb_cluster::DescriptorId,
        ) -> Option<crate::control::planner::descriptor_set::DescriptorStamp>,
    {
        let mut sessions = self.sessions.write().unwrap_or_else(|p| p.into_inner());
        sessions.get_mut(&id.into()).and_then(|entry| {
            entry
                .session
                .plan_cache
                .get(database_id, tenant_id, sql, current_version, policies)
        })
    }

    #[allow(clippy::too_many_arguments)]
    pub fn put_cached_plan(
        &self,
        id: impl Into<SessionId>,
        database_id: DatabaseId,
        tenant_id: nodedb_types::TenantId,
        sql: &str,
        tasks: Vec<nodedb_physical::physical_task::PhysicalTask>,
        versions: crate::control::planner::descriptor_set::DescriptorVersionSet,
        output_schema: crate::control::server::response_shape::schema::OutputSchema,
    ) {
        let mut sessions = self.sessions.write().unwrap_or_else(|p| p.into_inner());
        if let Some(entry) = sessions.get_mut(&id.into()) {
            entry.session.plan_cache.put(
                database_id,
                tenant_id,
                sql,
                tasks,
                versions,
                output_schema,
            );
        }
    }

    pub fn get_current_database(&self, id: impl Into<SessionId>) -> Option<DatabaseId> {
        let sessions = self.sessions.read().unwrap_or_else(|p| p.into_inner());
        sessions.get(&id.into())?.session.current_database
    }

    pub fn set_current_database(&self, id: impl Into<SessionId>, db_id: DatabaseId) {
        self.write_session(id, |session| session.current_database = Some(db_id));
    }

    pub fn get_effective_tenant_id(&self, id: impl Into<SessionId>) -> Option<TenantId> {
        let sessions = self.sessions.read().unwrap_or_else(|p| p.into_inner());
        sessions
            .get(&id.into())
            .and_then(|entry| entry.session.effective_tenant_id)
    }

    pub fn set_effective_tenant_id(&self, id: impl Into<SessionId>, tenant: Option<TenantId>) {
        self.write_session(id, |session| {
            session.effective_tenant_id = tenant;
            session.plan_cache.clear();
            session.prepared_stmts.clear();
            session.pending_wire_portal_clear = true;
        });
    }

    pub fn identity(
        &self,
        id: impl Into<SessionId>,
    ) -> Option<crate::control::security::identity::AuthenticatedIdentity> {
        let sessions = self.sessions.read().unwrap_or_else(|p| p.into_inner());
        sessions
            .get(&id.into())
            .and_then(|entry| entry.session.identity.clone())
    }

    pub fn set_identity(
        &self,
        id: impl Into<SessionId>,
        identity: crate::control::security::identity::AuthenticatedIdentity,
    ) {
        let mut sessions = self.sessions.write().unwrap_or_else(|p| p.into_inner());
        sessions
            .entry(id.into())
            .or_insert_with(SessionEntry::legacy)
            .session
            .identity = Some(identity);
    }

    pub fn begin_request(&self, id: impl Into<SessionId>) {
        let mut sessions = self.sessions.write().unwrap_or_else(|p| p.into_inner());
        sessions
            .entry(id.into())
            .or_insert_with(SessionEntry::legacy)
            .session
            .in_flight
            .fetch_add(1, Relaxed);
    }

    pub fn end_request(&self, id: impl Into<SessionId>) {
        self.write_session(id, |session| {
            if session.in_flight.load(Relaxed) > 0 {
                session.in_flight.fetch_sub(1, Relaxed);
            }
            session.last_activity_ms.store(now_unix_ms(), Relaxed);
        });
    }

    pub fn idle_eligible(&self, id: impl Into<SessionId>, idle_ms: u64, now_ms: u64) -> bool {
        self.read_session(id, |session| {
            session.in_flight.load(Relaxed) == 0
                && now_ms.saturating_sub(session.last_activity_ms.load(Relaxed)) >= idle_ms
        })
        .unwrap_or(false)
    }

    pub fn reset_for_database_switch(&self, id: impl Into<SessionId>, new_db: DatabaseId) {
        self.write_session(id, |session| {
            session.tx_state = TransactionState::Idle;
            session.clear_txn_access_mode();
            debug_assert_eq!(session.tx_buffer.len(), session.tx_lease_scopes.len());
            session.tx_buffer.clear();
            session.tx_lease_scopes.clear();
            session.tx_dp_staged.clear();
            session.tx_check_values.clear();
            session.tx_body_tasks.clear();
            session.tx_ts_preview_rejected.clear();
            session.tx_snapshot = None;
            session.tx_id = None;
            session.tx_vshards.clear();
            session.tx_read_set.clear();
            session.tx_reservation_vshards.clear();
            session.tx_reservation_owner = None;
            session.savepoints.clear();
            session.pending_offset_commits.clear();
            session.pending_field_inference.clear();
            session.pending_notifies.clear();
            session.pending_publishes.clear();
            // Cursors can retain rows from the previous database, including
            // WITH HOLD cursors, so no cursor can survive a database switch.
            session.cursors.clear();
            // LIVE subscriptions are bound to the database selected when they
            // are created. Retaining them across USE DATABASE will deliver
            // events from the previous database on the new session binding.
            session.live_subscriptions.clear();
            session.prepared_stmts.clear();
            session.plan_cache.clear();
            session.pending_wire_portal_clear = true;
            session.effective_tenant_id = None;
            session.current_database = Some(new_db);
        });
    }

    pub(super) fn read_session<R>(
        &self,
        id: impl Into<SessionId>,
        f: impl FnOnce(&ConnSession) -> R,
    ) -> Option<R> {
        let sessions = self.sessions.read().unwrap_or_else(|p| p.into_inner());
        sessions.get(&id.into()).map(|entry| f(&entry.session))
    }

    pub(super) fn write_session<R>(
        &self,
        id: impl Into<SessionId>,
        f: impl FnOnce(&mut ConnSession) -> R,
    ) -> Option<R> {
        let mut sessions = self.sessions.write().unwrap_or_else(|p| p.into_inner());
        sessions
            .get_mut(&id.into())
            .map(|entry| f(&mut entry.session))
    }

    /// Count of this session's own currently-held lease-scope entries for
    /// `descriptor` at a version `<= up_to_version`. A session with no open
    /// transaction, or none registered under `id`, holds none. Used by the
    /// DDL drain to exclude the requesting transaction's own hold from what
    /// it waits on — a session cannot conflict with itself.
    pub(super) fn own_lease_hold_count(
        &self,
        id: impl Into<SessionId>,
        descriptor: &nodedb_cluster::DescriptorId,
        up_to_version: u64,
    ) -> u32 {
        self.read_session(id, |session| {
            super::transaction::buffer::unique_session_lease_scopes(session)
                .into_iter()
                .flat_map(|scope| scope.descriptor_versions().iter())
                .filter(|(held, version)| held == descriptor && *version <= up_to_version)
                .count() as u32
        })
        .unwrap_or(0)
    }
}

#[cfg(test)]
#[path = "store_tests.rs"]
mod tests;
