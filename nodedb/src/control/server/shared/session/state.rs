// SPDX-License-Identifier: BUSL-1.1

//! Per-connection session state types.

use std::collections::{BTreeMap, BTreeSet, HashMap};
use std::sync::Arc;
use std::sync::atomic::{AtomicU32, AtomicU64};
use std::time::{SystemTime, UNIX_EPOCH};

/// Milliseconds since the Unix epoch. Falls back to `0` instead of panicking
/// if the system clock is set before the epoch (`duration_since` errors).
pub(crate) fn now_unix_ms() -> u64 {
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .map(|d| d.as_millis() as u64)
        .unwrap_or(0)
}

use crate::control::lease::QueryLeaseScope;
use crate::event::cdc::CdcOffset;
use crate::types::{DatabaseId, TenantId, TxnId, VShardId};

use nodedb_cluster::calvin::types::IncarnationKind;
use nodedb_physical::physical_task::PhysicalTask;
use nodedb_types::QualifiedCollection;

/// Metadata marker for a write staged directly on the Data Plane for this
/// transaction without pushing per-row [`PhysicalTask`]s into `tx_buffer`.
#[derive(Clone)]
pub struct DpStagedMarker {
    pub vshard_id: VShardId,
    pub database_id: DatabaseId,
    pub collection: QualifiedCollection,
    pub incarnation_kind: IncarnationKind,
    pub sum_targets: Vec<String>,
    pub adds_storage: bool,
    pub lease_scope: Option<Arc<QueryLeaseScope>>,
}

/// One entry on the transaction's savepoint stack.
///
/// A savepoint captures the write-buffer and deferred-offset lengths. Each
/// Data-Plane core that hosts a staged vShard records its overlay
/// undo-journal lengths under `overlay_savepoint`. On ROLLBACK TO, the buffer
/// is truncated to `buffer_len` and every currently staged vShard's core
/// rewinds its overlays to its own record. A core with no record rewinds to
/// empty: it hosted no staged vShard when the savepoint was established.
pub struct SavepointEntry {
    /// User-visible savepoint name.
    pub name: String,
    /// `tx_buffer` length captured when the savepoint was established.
    pub buffer_len: usize,
    /// `tx_dp_staged` length captured when the savepoint was established.
    pub dp_staged_len: usize,
    /// `pending_offset_commits` length captured when the savepoint was established.
    pub pending_offset_len: usize,
    /// `pending_field_inference` length captured when the savepoint was established.
    pub pending_inference_len: usize,
    /// Task-local DDL buffer length captured when the savepoint was established.
    pub ddl_buffer_len: usize,
    /// `pending_publishes` length captured when the savepoint was established.
    pub pending_publish_len: usize,
    /// `pending_notifies` length captured when the savepoint was established.
    pub pending_notify_len: usize,
    /// The id the cores record their overlay positions under. Unique for
    /// the transaction, and larger for each later savepoint.
    pub overlay_savepoint: u64,
}

/// PostgreSQL transaction state for ReadyForQuery status byte.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum TransactionState {
    /// 'I' — not in a transaction block.
    Idle,
    /// 'T' — in a transaction block (after BEGIN).
    InBlock,
    /// 'E' — in a failed transaction block (error occurred after BEGIN).
    Failed,
}

/// A consumer offset commit deferred until its transaction commits.
#[derive(Debug)]
pub struct PendingOffsetCommit {
    pub database_id: DatabaseId,
    pub tenant_id: u64,
    pub stream: String,
    pub group: String,
    pub partition_id: u32,
    pub offset: CdcOffset,
}

/// Schema fields a transaction's writes inferred, deferred until it commits.
///
/// Recording them at statement time will move the descriptor version out from
/// under the transaction's own buffered writes, which `commit_fence` then
/// rejects, and will drain against a lease the same session still holds.
#[derive(Debug)]
pub struct PendingFieldInference {
    pub database_id: DatabaseId,
    pub tenant_id: u64,
    pub collection: String,
    /// `(field, sql_type)` pairs, unioned into the descriptor at COMMIT.
    pub fields: Vec<(String, String)>,
}

/// Server-side cursor state.
pub struct CursorState {
    /// The declaring SELECT's result set, shaped as the plain SELECT shapes
    /// it. FETCH reads its columns and a slice of its rows.
    pub result: crate::control::server::response_shape::types::ShapedRows,
    /// Current position (next row to return).
    pub position: usize,
    /// Whether this cursor supports backward fetching (SCROLL).
    pub scrollable: bool,
    /// Whether this cursor survives transaction commit (WITH HOLD).
    pub with_hold: bool,
}

/// Per-connection session state.
pub struct ConnSession {
    pub tx_state: TransactionState,
    /// Database bound to this connection session.
    ///
    /// Set at startup from the `database` parameter in the PostgreSQL StartupMessage
    /// (i.e. `psql -d <name>` or `dbname=<name>` in the connection string). If the
    /// client sends no database parameter, falls back to the resolution chain:
    /// user-default → tenant-default → `DatabaseId::DEFAULT` ("default").
    ///
    /// Mutable only via `USE DATABASE <name>`, which issues a full session reset.
    pub current_database: Option<DatabaseId>,
    /// Authenticated tenant from connection login, preserved across `SET TENANT` and `DISCARD ALL`.
    pub base_tenant_id: Option<TenantId>,
    /// Per-session tenant override applied only to superuser connections.
    ///
    /// `None` means queries route to the identity-bound tenant
    /// (`AuthenticatedIdentity::tenant_id`). When set — only ever by
    /// `SET TENANT = '<name>' | <id> | DEFAULT` / `SET nodedb.tenant_id = <id>`
    /// from a superuser session — `resolve_identity` overlays this value onto
    /// the resolved identity for every subsequent request on the connection.
    /// Cleared by `RESET TENANT`, `SET TENANT = DEFAULT`, or `DISCARD ALL`.
    ///
    /// Non-superuser sessions never carry an override (the SET handler rejects
    /// with `42501` before this field is written), so the identity-bound
    /// invariant continues to hold for tenant-scoped users.
    pub effective_tenant_id: Option<TenantId>,
    /// Authenticated identity resolved for queries on this connection.
    ///
    /// Stashed by `resolve_identity` (the per-query auth chokepoint) so that a
    /// connection torn down mid-transaction can reclaim its Data-Plane staging
    /// overlays without a live query in flight — `run_rollback` requires the
    /// identity (tenant + username) to dispatch `MetaOp::DropTxnOverlay` and to
    /// audit any GAP_FREE reservation rollback. `None` until the first query
    /// resolves an identity on this connection.
    pub identity: Option<crate::control::security::identity::AuthenticatedIdentity>,
    /// Session parameters set via SET commands.
    pub parameters: HashMap<String, String>,
    /// Buffered write tasks accumulated between BEGIN and COMMIT.
    /// Dispatched atomically on COMMIT, discarded on ROLLBACK.
    pub tx_buffer: Vec<PhysicalTask>,
    /// Descriptor lease scopes retained per buffered task. This vector stays
    /// aligned with `tx_buffer`; a statement scope is shared by every task it
    /// buffers, keeping descriptor admission alive until transaction cleanup.
    pub tx_lease_scopes: Vec<Option<Arc<QueryLeaseScope>>>,
    /// Markers for writes staged directly on the Data Plane for this
    /// transaction without pushing per-row `PhysicalTask`s into `tx_buffer`.
    pub tx_dp_staged: Vec<DpStagedMarker>,
    /// Indexes into `tx_buffer` of the tasks a trigger body buffered. COMMIT
    /// commits their rows under `Trigger`, so they fire no trigger.
    pub tx_body_tasks: BTreeSet<usize>,
    /// Lines each staged timeseries ingest's stage-time preview rejected,
    /// keyed by the ingest's index into `tx_buffer`. Only an ingest that
    /// rejected a line has an entry. COMMIT compares these counts with its
    /// authoritative resolve.
    pub tx_ts_preview_rejected: BTreeMap<usize, u64>,
    /// The snapshot every read of the transaction block reads at, taken at
    /// the block's first statement, not at `BEGIN`. `None` outside a block
    /// and before the block's first statement.
    pub tx_snapshot: Option<super::txn_snapshot::HeldTxnSnapshot>,
    /// What this session's transaction does with a TRUNCATE of an edge-bearing
    /// collection. Only the private session of an implicit transaction that
    /// reads nothing after its TRUNCATE sets `CutAtCommit`, and that session
    /// ends with the transaction.
    pub tx_edge_truncate: crate::control::planner::calvin::node_delete_txn::TxnEdgeTruncate,
    /// The subquery `CHECK` values the running statement read. A write of the
    /// transaction to a collection they were read from drops them.
    pub tx_check_values: super::check_values::StatementCheckValues,
    /// Identity of the current session transaction block, minted on `BEGIN`
    /// and cleared on `COMMIT`/`ROLLBACK`. Keys the per-transaction staging
    /// overlay. `None` outside a transaction block.
    pub tx_id: Option<TxnId>,
    /// Set of vShards this transaction has staged writes to, recorded on every
    /// staged/buffered write. A transaction can stage to multiple vShards/cores
    /// (e.g. two INSERTs to collections homed on different cores), so overlay
    /// teardown (`MetaOp::DropTxnOverlay` at ROLLBACK) and per-vShard savepoint
    /// mark/rewind must fan over ALL of them. Ordered (BTree) for deterministic
    /// teardown. Empty until the first staged write.
    pub tx_vshards: BTreeSet<VShardId>,
    /// Read-set: predicate-aware entries for conflict detection, captured on
    /// the shared read seam by every transport. The COMMIT's apply validates
    /// them at the transaction's snapshot: a committed version of anything an
    /// entry names above the snapshot rejects the transaction with
    /// SERIALIZATION_FAILURE.
    pub tx_read_set: Vec<super::read_set::ReadSetEntry>,
    /// Distinct vShards this transaction took a SHARED read reservation on. A
    /// hot-key read reserves under the transaction's single `tx_reservation_owner`
    /// and routes to the key's owning vShard; release at every graceful txn exit
    /// only needs the OWNER plus the SET of vShards touched (one sequenced
    /// `ReleaseReservation` per distinct vShard), so the per-key lock identity is
    /// not retained. Ordered (BTree) for deterministic release. Cleared alongside
    /// `tx_read_set` at transaction boundaries.
    pub tx_reservation_vshards: BTreeSet<u32>,
    /// The single reservation owner id minted for this transaction, set on the
    /// FIRST hot-key read and reused for every subsequent reservation so one
    /// `lock_owner` covers the whole transaction. `None` until the first hot-key
    /// read reserves, and reset at transaction boundaries.
    pub tx_reservation_owner: Option<nodedb_cluster::calvin::types::TxnIdWire>,
    /// Savepoint stack. On ROLLBACK TO, truncate tx_buffer to the saved length
    /// AND rewind the three Data-Plane staging overlays (value/TTL, GRAPH, and
    /// ARRAY) on each staged vShard's core. See [`SavepointEntry`].
    pub savepoints: Vec<SavepointEntry>,
    /// Pending consumer offset commits deferred until COMMIT. Flushed
    /// atomically on COMMIT and discarded on ROLLBACK.
    pub pending_offset_commits: Vec<PendingOffsetCommit>,
    /// Schema fields this transaction's writes inferred, recorded on COMMIT
    /// and discarded on ROLLBACK.
    pub pending_field_inference: Vec<PendingFieldInference>,
    /// Server-side cursors: name → (cached result rows as JSON strings, current position).
    pub cursors: HashMap<String, CursorState>,
    /// LIVE SELECT subscriptions: active change stream subscriptions for this connection.
    /// Each subscription retains its last accepted publication cursor so
    /// notification delivery can reject gaps and epoch rotations.
    pub live_subscriptions: Vec<super::live::LiveSubscription>,
    /// Active LISTEN subscriptions for this session, each bound to its immutable database.
    /// Drained between queries to deliver pgwire NotificationResponse messages.
    pub listen_handles: Vec<crate::control::notify_bus::ListenHandle>,
    /// NOTIFY messages buffered inside an open transaction (COMMIT fires them).
    /// Each entry captures (database_id, channel, payload) at NOTIFY time.
    pub pending_notifies: Vec<(DatabaseId, String, String)>,
    /// Publishes the transaction's trigger bodies made. COMMIT writes them
    /// into the transaction's redo record, ROLLBACK drops them.
    pub pending_publishes: Vec<crate::wal::RedoPublish>,
    /// Pending pgwire NOTICE messages queued during query execution.
    /// Drained between query and response delivery so the client receives a
    /// `NoticeResponse` for warnings raised by the response shaper (e.g. an
    /// array slice request whose `system_as_of` fell below the oldest tile
    /// version). Populated by `payload_to_response` when the decoded
    /// `ArraySliceResponse` carries `truncated_before_horizon = true`.
    pub pending_notices: Vec<String>,
    /// Unified per-session prepared statements: SQL `PREPARE` and
    /// extended-protocol `Parse` share this namespace.
    pub prepared_stmts: super::prepared_cache::PreparedStatementCache,
    /// Set by `DISCARD ALL`, `USE DATABASE`, or `SET TENANT` so the pgwire
    /// outer loop clears extended-protocol portals on `client.portal_store()`.
    pub pending_wire_portal_clear: bool,
    /// Temporary tables: per-session, auto-dropped on disconnect.
    pub temp_tables: super::temp_tables::TempTableRegistry,
    /// Per-session plan cache for prepared statement execution.
    /// Keyed by (sql_hash, schema_version) — auto-invalidates on DDL.
    pub plan_cache: crate::control::server::shared::session::plan_cache::PlanCache,
    /// GAP_FREE sequence reservations pending commit/rollback.
    /// On COMMIT: each reservation is finalized. On ROLLBACK: counter decremented.
    pub pending_sequence_reservations: Vec<crate::control::sequence::gap_free::ReservationHandle>,
    /// Last `nextval` value this session obtained per sequence — what SQL
    /// `currval` returns. Shared with the plan-time catalog adapter, which
    /// writes it on `nextval` and reads it on `currval`.
    pub sequence_values: Arc<crate::control::sequence::SessionSequenceValues>,
    /// Millis-since-epoch of the last statement COMPLETION on this connection
    /// (also set to "now" at connection start). Read by the pgwire listener
    /// watchdog to decide idle eligibility: a connection is idle only when it
    /// has been silent (no statement completing) for the idle window.
    pub last_activity_ms: AtomicU64,
    /// Count of currently-executing statements on this connection. A connection
    /// is idle-eligible only when this is zero — a legitimately long-running
    /// statement (in flight) must never be idle-killed.
    pub in_flight: AtomicU32,
    /// The pgwire connection's registry row and kill signal. Set at startup,
    /// after authentication. Removing the session entry removes the row.
    pub binding: Option<std::sync::Arc<crate::control::security::sessions::SessionBinding>>,
    /// Backend PID advertised in pgwire `BackendKeyData` for `CancelRequest`
    /// and `pg_backend_pid()`.
    pub backend_pid: Option<i32>,
    /// Database- and tenant-scoped connection slots this session holds.
    ///
    /// pgwire takes them during the startup handshake, once the bound database
    /// and the authenticated tenant are both known, and parks them here. The
    /// store releases them when the session entry is removed at connection
    /// teardown, so both scopes count exactly the connections that are live.
    ///
    /// `None` before admission runs. Native sessions park their permit on the
    /// session object itself and leave this unset.
    pub admission_permit: Option<crate::control::server::admission::ScopedConnectionPermit>,
}

pub(super) fn default_parameters() -> HashMap<String, String> {
    let mut parameters = HashMap::new();
    // Default session parameters (PostgreSQL compatibility).
    parameters.insert("application_name".into(), String::new());
    parameters.insert("client_encoding".into(), "UTF8".into());
    parameters.insert("client_min_messages".into(), "notice".into());
    parameters.insert("server_encoding".into(), "UTF8".into());
    parameters.insert("DateStyle".into(), "ISO, MDY".into());
    parameters.insert("TimeZone".into(), "UTC".into());
    parameters.insert(
        "default_transaction_isolation".into(),
        "serializable".into(),
    );
    parameters.insert("default_transaction_read_only".into(), "off".into());
    parameters.insert("extra_float_digits".into(), "1".into());
    parameters.insert("IntervalStyle".into(), "postgres".into());
    parameters.insert("lc_collate".into(), "C".into());
    parameters.insert("lc_ctype".into(), "C".into());
    parameters.insert("lc_messages".into(), "C".into());
    parameters.insert("lc_monetary".into(), "C".into());
    parameters.insert("lc_numeric".into(), "C".into());
    parameters.insert("lc_time".into(), "C".into());
    parameters.insert("standard_conforming_strings".into(), "on".into());
    parameters.insert("integer_datetimes".into(), "on".into());
    parameters.insert("search_path".into(), "public".into());
    parameters.insert("statement_timeout".into(), "0".into());
    parameters.insert("transaction_isolation".into(), "serializable".into());
    parameters.insert("transaction_read_only".into(), "off".into());
    // Version info (PostgreSQL compatibility — tools like psql check this).
    parameters.insert(
        "server_version".into(),
        nodedb_types::pg_compat::server_version_string(crate::version::VERSION),
    );
    parameters.insert(
        "server_version_num".into(),
        nodedb_types::pg_compat::PG_COMPAT_VERSION_NUM.into(),
    );
    // NodeDB-specific defaults.
    parameters.insert("nodedb.consistency".into(), "strong".into());
    parameters.insert("default_read_consistency".into(), "strong".into());
    parameters.insert("cross_shard_txn".into(), "strict".into());
    parameters.insert("rounding_mode".into(), "HALF_EVEN".into());
    parameters
}

impl ConnSession {
    pub(super) fn new() -> Self {
        Self {
            parameters: default_parameters(),
            tx_state: TransactionState::Idle,
            current_database: None,
            base_tenant_id: None,
            effective_tenant_id: None,
            identity: None,
            tx_buffer: Vec::new(),
            tx_lease_scopes: Vec::new(),
            tx_dp_staged: Vec::new(),
            tx_body_tasks: BTreeSet::new(),
            tx_ts_preview_rejected: BTreeMap::new(),
            tx_snapshot: None,
            tx_edge_truncate:
                crate::control::planner::calvin::node_delete_txn::TxnEdgeTruncate::Refuse,
            tx_check_values: Default::default(),
            tx_id: None,
            tx_vshards: BTreeSet::new(),
            tx_read_set: Vec::new(),
            tx_reservation_vshards: BTreeSet::new(),
            tx_reservation_owner: None,
            savepoints: Vec::new(),
            pending_offset_commits: Vec::new(),
            pending_field_inference: Vec::new(),
            cursors: HashMap::new(),
            live_subscriptions: Vec::new(),
            listen_handles: Vec::new(),
            pending_notifies: Vec::new(),
            pending_publishes: Vec::new(),
            pending_notices: Vec::new(),
            prepared_stmts: super::prepared_cache::PreparedStatementCache::new(256),
            pending_wire_portal_clear: false,
            temp_tables: super::temp_tables::TempTableRegistry::new(),
            plan_cache: crate::control::server::shared::session::plan_cache::PlanCache::new(128),
            pending_sequence_reservations: Vec::new(),
            sequence_values: Arc::new(crate::control::sequence::SessionSequenceValues::new()),
            last_activity_ms: AtomicU64::new(now_unix_ms()),
            in_flight: AtomicU32::new(0),
            binding: None,
            admission_permit: None,
            backend_pid: None,
        }
    }

    pub(crate) fn default_read_only_enabled(&self) -> bool {
        self.parameters
            .get("default_transaction_read_only")
            .and_then(|v| {
                crate::control::server::shared::planning_overrides::parse_bool_session_value(v)
            })
            .unwrap_or(false)
    }

    pub(crate) fn is_read_only_transaction(&self) -> bool {
        match self
            .parameters
            .get("transaction_access_mode")
            .map(String::as_str)
        {
            Some("read_only") => return true,
            Some("read_write") => return false,
            _ => {}
        }
        if let Some(v) = self.parameters.get("transaction_read_only")
            && let Some(b) =
                crate::control::server::shared::planning_overrides::parse_bool_session_value(v)
        {
            return b;
        }
        self.default_read_only_enabled()
    }

    pub(crate) fn apply_begin_access_mode(
        &mut self,
        access: Option<nodedb_sql::txn_control::AccessMode>,
    ) {
        match access {
            Some(nodedb_sql::txn_control::AccessMode::ReadOnly) => {
                self.set_current_txn_read_only(true);
            }
            Some(nodedb_sql::txn_control::AccessMode::ReadWrite) => {
                self.set_current_txn_read_only(false);
            }
            None => self.clear_txn_access_mode(),
        }
    }

    pub(crate) fn set_current_txn_read_only(&mut self, read_only: bool) {
        self.parameters.insert(
            "transaction_access_mode".into(),
            if read_only { "read_only" } else { "read_write" }.into(),
        );
        self.parameters.insert(
            "transaction_read_only".into(),
            if read_only { "on" } else { "off" }.into(),
        );
    }

    pub(crate) fn set_session_read_only_default(&mut self, read_only: bool) {
        let flag = if read_only { "on" } else { "off" };
        self.parameters
            .insert("default_transaction_read_only".into(), flag.into());
        if self.tx_state == TransactionState::Idle {
            self.parameters
                .insert("transaction_read_only".into(), flag.into());
        }
    }

    pub(crate) fn clear_txn_access_mode(&mut self) {
        self.parameters.remove("transaction_access_mode");
        let flag = if self.default_read_only_enabled() {
            "on"
        } else {
            "off"
        };
        self.parameters
            .insert("transaction_read_only".into(), flag.into());
    }
}
