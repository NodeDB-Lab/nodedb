// SPDX-License-Identifier: BUSL-1.1

//! The transaction's buffered write tasks, read-set, and descriptor leases.

use std::sync::Arc;

use nodedb_cluster::DescriptorId;
use nodedb_physical::physical_task::PhysicalTask;

use crate::control::lease::QueryLeaseScope;

use super::super::connection::SessionId;
use super::super::read_set::ReadSetEntry;
use super::super::state::{ConnSession, DpStagedMarker, TransactionState};
use super::super::store::SessionStore;

/// Distinct descriptor-lease scopes currently held across buffered writes and
/// Data-Plane staged markers, deduplicated by pointer identity.
pub(in crate::control::server::shared::session) fn unique_session_lease_scopes(
    session: &ConnSession,
) -> Vec<&Arc<QueryLeaseScope>> {
    let mut scopes: Vec<&Arc<QueryLeaseScope>> = Vec::new();
    let all = session.tx_lease_scopes.iter().flatten().chain(
        session
            .tx_dp_staged
            .iter()
            .filter_map(|marker| marker.lease_scope.as_ref()),
    );
    for scope in all {
        if !scopes.iter().any(|seen| Arc::ptr_eq(seen, scope)) {
            scopes.push(scope);
        }
    }
    scopes
}

impl SessionStore {
    /// Append captured read-set entries for write conflict detection.
    ///
    /// The single write path behind [`super::super::read_set::record_read_set`]: the
    /// neutral capture helper builds one [`ReadSetEntry`] per observed shard and
    /// hands them here. Guarded on the connection being inside a transaction
    /// block — outside one, the entries are dropped (autocommit reads never
    /// enter validation).
    pub fn record_read_entries(&self, addr: impl Into<SessionId>, entries: Vec<ReadSetEntry>) {
        if entries.is_empty() {
            return;
        }
        self.write_session(addr, |session| {
            if session.tx_state == TransactionState::InBlock {
                session.tx_read_set.extend(entries);
            }
        });
    }

    /// Clone the read-set without draining it, so a caller can classify the
    /// commit's dispatch before COMMIT runs.
    pub fn read_set(&self, addr: impl Into<SessionId>) -> Vec<ReadSetEntry> {
        self.read_session(addr, |session| session.tx_read_set.clone())
            .unwrap_or_default()
    }

    /// Drain the read-set for conflict checking at COMMIT time.
    pub fn take_read_set(&self, addr: impl Into<SessionId>) -> Vec<ReadSetEntry> {
        self.write_session(addr, |session| std::mem::take(&mut session.tx_read_set))
            .unwrap_or_default()
    }

    /// Clone the current transaction's buffered write tasks WITHOUT consuming
    /// them or transitioning session state, so COMMIT can classify dispatch off
    /// the buffered writes while still holding the option to `rollback` on a
    /// conflict. `commit()` remains the consuming drain.
    pub fn buffered_tasks(&self, addr: impl Into<SessionId>) -> Vec<PhysicalTask> {
        self.read_session(addr, |s| s.tx_buffer.clone())
            .unwrap_or_default()
    }

    /// Buffer a write task during a transaction block.
    ///
    /// Stamps the task's `txn_id` from the session's active transaction
    /// identity before buffering, inside the same session-lock scope, so
    /// there is no separate lock acquisition that can race or deadlock
    /// against `buffer_write`'s own lock.
    ///
    /// Returns `true` if buffered (in transaction), `false` if not (dispatch immediately).
    pub fn buffer_write(&self, addr: impl Into<SessionId>, mut task: PhysicalTask) -> bool {
        self.write_session(addr, |session| {
            if session.tx_state == TransactionState::InBlock {
                task.txn_id = session.tx_id;
                session.tx_vshards.insert(task.vshard_id);
                session.tx_buffer.push(task);
                session.tx_lease_scopes.push(None);
                debug_assert_eq!(session.tx_buffer.len(), session.tx_lease_scopes.len());
                true
            } else {
                false
            }
        })
        .unwrap_or(false)
    }

    /// Record a marker for a write staged directly on the Data Plane during an
    /// active transaction block without pushing per-row `PhysicalTask`s into
    /// `tx_buffer`. Inserts `marker.vshard_id` into `tx_vshards` so overlay
    /// teardown and savepoints include it.
    pub fn record_dp_staged(&self, addr: impl Into<SessionId>, marker: DpStagedMarker) -> bool {
        self.write_session(addr, |session| {
            if session.tx_state == TransactionState::InBlock {
                session.tx_vshards.insert(marker.vshard_id);
                session.tx_dp_staged.push(marker);
                true
            } else {
                false
            }
        })
        .unwrap_or(false)
    }

    /// Record `vshard_id` in `tx_vshards` so `DropTxnOverlay` reaches it on
    /// rollback/abort even if an expander fails mid-source-staging before any
    /// point write is buffered.
    pub(crate) fn note_staged_vshard(
        &self,
        addr: impl Into<SessionId>,
        vshard_id: crate::types::VShardId,
    ) {
        self.write_session(addr, |session| {
            if session.tx_state == TransactionState::InBlock {
                session.tx_vshards.insert(vshard_id);
            }
        });
    }

    /// Clone the current transaction's DP-staged write markers without
    /// consuming them or leaving the block.
    pub fn dp_staged_markers(&self, addr: impl Into<SessionId>) -> Vec<DpStagedMarker> {
        self.read_session(addr, |s| s.tx_dp_staged.clone())
            .unwrap_or_default()
    }

    /// Mark every task buffered since `start` as a trigger body's.
    pub fn mark_body_tasks_since(&self, addr: impl Into<SessionId>, start: usize) {
        self.write_session(addr, |session| {
            let end = session.tx_buffer.len();
            session.tx_body_tasks.extend(start.min(end)..end);
        });
    }

    /// Record that the stage-time preview of the most recently buffered task,
    /// a timeseries ingest, rejected `rejected` lines.
    pub fn note_ts_preview_rejected(&self, addr: impl Into<SessionId>, rejected: u64) {
        if rejected == 0 {
            return;
        }
        self.write_session(addr, |session| {
            if let Some(index) = session.tx_buffer.len().checked_sub(1) {
                session.tx_ts_preview_rejected.insert(index, rejected);
            }
        });
    }

    /// Lines each buffered timeseries ingest's stage-time preview rejected,
    /// by index into the buffered tasks.
    pub fn ts_preview_rejected(
        &self,
        addr: impl Into<SessionId>,
    ) -> std::collections::BTreeMap<usize, u64> {
        self.read_session(addr, |session| session.tx_ts_preview_rejected.clone())
            .unwrap_or_default()
    }

    /// Indexes into the buffered tasks of the tasks a trigger body buffered.
    pub fn body_tasks(&self, addr: impl Into<SessionId>) -> std::collections::BTreeSet<usize> {
        self.read_session(addr, |session| session.tx_body_tasks.clone())
            .unwrap_or_default()
    }

    /// Number of tasks currently buffered for this transaction.
    pub fn buffered_task_count(&self, addr: impl Into<SessionId>) -> usize {
        self.read_session(addr, |session| {
            debug_assert_eq!(session.tx_buffer.len(), session.tx_lease_scopes.len());
            session.tx_buffer.len()
        })
        .unwrap_or(0)
    }

    /// Every distinct `(descriptor, version)` pair this transaction's
    /// buffered tasks were planned against.
    ///
    /// Scopes are deduplicated by identity: one statement attaches the same
    /// `Arc<QueryLeaseScope>` to every task it buffered, so walking the
    /// holders without deduplicating repeats one statement's holds once per
    /// task it produced.
    pub fn tx_descriptor_versions(&self, addr: impl Into<SessionId>) -> Vec<(DescriptorId, u64)> {
        self.read_session(addr, |session| {
            unique_session_lease_scopes(session)
                .into_iter()
                .flat_map(|scope| scope.descriptor_versions().iter().cloned())
                .collect()
        })
        .unwrap_or_default()
    }

    /// The retryable error if this node lost a lease any of this
    /// transaction's buffered statements or DP-staged markers holds, else `None`.
    pub fn tx_lease_revoked(&self, addr: impl Into<SessionId>) -> Option<crate::Error> {
        self.read_session(addr, |session| {
            unique_session_lease_scopes(session)
                .into_iter()
                .find_map(|scope| scope.check_not_revoked().err())
        })
        .flatten()
    }

    /// Retain a statement's descriptor lease scope for every task buffered
    /// since `start`. Fails closed when the transaction state or the aligned
    /// holders are invalid, or when a different statement already owns one.
    pub fn attach_tx_lease_scope_since(
        &self,
        addr: impl Into<SessionId>,
        start: usize,
        scope: Arc<QueryLeaseScope>,
    ) -> bool {
        self.write_session(addr, |session| {
            if session.tx_state != TransactionState::InBlock
                || session.tx_buffer.len() != session.tx_lease_scopes.len()
                || start > session.tx_buffer.len()
            {
                return false;
            }
            for holder in &mut session.tx_lease_scopes[start..] {
                if let Some(existing) = holder
                    && !Arc::ptr_eq(existing, &scope)
                {
                    return false;
                }
            }
            for holder in &mut session.tx_lease_scopes[start..] {
                if holder.is_none() {
                    *holder = Some(Arc::clone(&scope));
                }
            }
            debug_assert_eq!(session.tx_buffer.len(), session.tx_lease_scopes.len());
            true
        })
        .unwrap_or(false)
    }
}

#[cfg(test)]
mod tests {
    use nodedb_physical::physical_plan::{PhysicalPlan, TimeseriesOp};
    use nodedb_physical::physical_task::{PhysicalTask, PostSetOp};

    use super::super::super::store::SessionStore;
    use crate::types::{DatabaseId, TenantId, VShardId};

    fn ingest_task() -> PhysicalTask {
        PhysicalTask {
            tenant_id: TenantId::new(1),
            vshard_id: VShardId::new(0),
            database_id: DatabaseId::DEFAULT,
            plan: PhysicalPlan::Timeseries(TimeseriesOp::Ingest {
                collection: nodedb_types::QualifiedCollection::new(DatabaseId::DEFAULT, "metrics"),
                payload: b"metrics value=1".to_vec(),
                format: "ilp".to_owned(),
                wal_lsn: None,
                surrogates: Vec::new(),
                provenance: None,
                rls_write_check: nodedb_types::RlsWriteCheck::NoPolicyApplies,
                returning: None,
                rls_filters: Vec::new(),
            }),
            post_set_op: PostSetOp::None,
            txn_id: None,
        }
    }

    /// A staged ingest's preview count is kept against its buffer index
    /// until the transaction ends. A preview that rejected nothing keeps no
    /// entry.
    #[test]
    fn a_preview_rejection_is_kept_until_the_transaction_ends() {
        let store = SessionStore::new();
        let addr: std::net::SocketAddr = "127.0.0.1:5311".parse().expect("addr");
        store.ensure_session(addr);
        store.begin(addr).expect("begin");

        assert!(store.buffer_write(addr, ingest_task()));
        store.note_ts_preview_rejected(addr, 0);
        assert!(store.buffer_write(addr, ingest_task()));
        store.note_ts_preview_rejected(addr, 2);
        assert_eq!(
            store.ts_preview_rejected(addr),
            std::collections::BTreeMap::from([(1usize, 2u64)])
        );

        store.rollback(addr).expect("rollback");
        assert!(store.ts_preview_rejected(addr).is_empty());
    }

    fn dp_marker(
        vshard_id: u32,
        collection: &str,
        lease_scope: Option<std::sync::Arc<crate::control::lease::QueryLeaseScope>>,
    ) -> super::super::super::state::DpStagedMarker {
        super::super::super::state::DpStagedMarker {
            vshard_id: VShardId::new(vshard_id),
            database_id: DatabaseId::DEFAULT,
            collection: nodedb_types::QualifiedCollection::new(DatabaseId::DEFAULT, collection),
            incarnation_kind: nodedb_cluster::calvin::types::IncarnationKind::Collection,
            sum_targets: Vec::new(),
            adds_storage: true,
            lease_scope,
        }
    }

    #[tokio::test]
    async fn record_dp_staged_tracks_vshards_leases_and_clears_on_commit_and_rollback() {
        use crate::bridge::dispatch::Dispatcher;
        use crate::control::lease::QueryLeaseScope;
        use crate::control::state::SharedState;
        use crate::wal::WalManager;
        use nodedb_cluster::{DescriptorId, DescriptorKind};
        use std::sync::Arc;

        let dir = tempfile::tempdir().expect("tempdir");
        let wal = Arc::new(
            WalManager::open_for_testing(&dir.path().join("dp-staged-buffer.wal")).expect("wal"),
        );
        let (dispatcher, _data_sides) = Dispatcher::new(1, 64);
        let state = SharedState::new(dispatcher, wal).expect("state");

        let desc_a = DescriptorId::new(
            DatabaseId::DEFAULT.as_u64(),
            1,
            DescriptorKind::Collection,
            "orders",
        );
        let desc_b = DescriptorId::new(
            DatabaseId::DEFAULT.as_u64(),
            1,
            DescriptorKind::Collection,
            "items",
        );
        state.lease_refcount.increment(&desc_a, 3);
        state.lease_refcount.increment(&desc_b, 5);
        let scope_a = Arc::new(QueryLeaseScope::new(vec![(desc_a.clone(), 3)], &state).expect("a"));
        let scope_b = Arc::new(QueryLeaseScope::new(vec![(desc_b.clone(), 5)], &state).expect("b"));

        let store = SessionStore::new();
        let addr: std::net::SocketAddr = "127.0.0.1:5312".parse().expect("addr");
        store.ensure_session(addr);

        // Outside a transaction block, recording does nothing.
        assert!(!store.record_dp_staged(addr, dp_marker(4, "orders", Some(Arc::clone(&scope_a)))));
        assert!(store.dp_staged_markers(addr).is_empty());

        store.begin(addr).expect("begin");
        assert!(store.record_dp_staged(addr, dp_marker(4, "orders", Some(Arc::clone(&scope_a)))));
        // Sharing the same scope across markers must deduplicate descriptor versions.
        assert!(store.record_dp_staged(addr, dp_marker(7, "orders", Some(Arc::clone(&scope_a)))));
        assert!(store.record_dp_staged(addr, dp_marker(7, "items", Some(Arc::clone(&scope_b)))));

        let (_txn_id, mut vshards) = store.txn_identity(addr);
        vshards.sort_by_key(|v| v.as_u32());
        assert_eq!(vshards, vec![VShardId::new(4), VShardId::new(7)]);
        assert_eq!(store.dp_staged_markers(addr).len(), 3);
        assert_eq!(
            store.tx_descriptor_versions(addr),
            vec![(desc_a.clone(), 3), (desc_b.clone(), 5)]
        );
        assert_eq!(store.own_lease_hold_count(addr, &desc_a, 3), 1);
        assert!(store.tx_lease_revoked(addr).is_none());

        state.lease_runtime.holders.revoke(&[desc_b]);
        assert!(matches!(
            store.tx_lease_revoked(addr),
            Some(crate::Error::RetryableSchemaChanged { .. })
        ));

        let (tasks, holders) = store.commit(addr);
        assert!(tasks.is_empty());
        assert_eq!(holders.len(), 3);
        assert!(store.dp_staged_markers(addr).is_empty());
        assert!(store.txn_identity(addr).1.is_empty());
        assert!(store.tx_descriptor_versions(addr).is_empty());
        assert!(store.tx_lease_revoked(addr).is_none());
        // Drained lease holders keep the scopes alive until `post_commit` drops them.
        assert_eq!(Arc::strong_count(&scope_a), 3);
        drop(holders);
        assert_eq!(Arc::strong_count(&scope_a), 1);
        assert_eq!(Arc::strong_count(&scope_b), 1);

        // Rollback also clears `tx_dp_staged` and releases its scope holds.
        store.begin(addr).expect("begin 2");
        let scope_c = Arc::new(QueryLeaseScope::empty());
        assert!(store.record_dp_staged(addr, dp_marker(9, "orders", Some(Arc::clone(&scope_c)))));
        assert_eq!(Arc::strong_count(&scope_c), 2);
        store.rollback(addr).expect("rollback");
        assert!(store.dp_staged_markers(addr).is_empty());
        assert!(store.txn_identity(addr).1.is_empty());
        assert_eq!(Arc::strong_count(&scope_c), 1);
    }
}
