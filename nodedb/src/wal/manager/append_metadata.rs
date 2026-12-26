// SPDX-License-Identifier: BUSL-1.1

//! WAL appends for node-global metadata: temporal-purge audit, surrogate
//! allocation/binding, applied Raft proposals, and sync watermarks.

use nodedb_wal::record::RecordType;

use super::appender::WalAppender;
use crate::types::{DatabaseId, Lsn, TenantId, VShardId};

impl WalAppender<'_> {
    /// Append a `TemporalPurge` audit record. Emitted by the
    /// Control Plane's bitemporal-retention scheduler after a successful
    /// dispatch of `MetaOp::TemporalPurge*` to the Data Plane, providing
    /// a durable audit trail distinct from regular `Delete` records.
    ///
    /// `vshard_id` is `0` — bitemporal audit-purge is collection-scoped
    /// metadata, not sharded user data.
    pub fn append_temporal_purge(
        &self,
        database_id: DatabaseId,
        tid: TenantId,
        engine: nodedb_wal::TemporalPurgeEngine,
        collection: &str,
        cutoff_system_ms: i64,
        purged_count: u64,
    ) -> crate::Result<Lsn> {
        let payload = nodedb_wal::TemporalPurgePayload::new(
            engine,
            collection,
            cutoff_system_ms,
            purged_count,
        )
        .to_bytes()
        .map_err(crate::Error::Wal)?;
        self.append_record(
            RecordType::TemporalPurge,
            tid,
            VShardId::new(0),
            database_id,
            &payload,
        )
    }

    /// Append a `SurrogateAlloc` high-watermark record. Emitted by
    /// `SurrogateRegistry::flush` (every 1024 allocations or 200 ms,
    /// whichever first) so the global surrogate counter is
    /// crash-recoverable independent of the redb `_system.surrogate_hwm`
    /// row. `vshard_id` is `0` — the surrogate hwm is a node-global
    /// allocator counter, not sharded user data.
    pub fn append_surrogate_alloc(&self, hi: u32) -> crate::Result<Lsn> {
        let payload = nodedb_wal::record::SurrogateAllocPayload::new(hi).to_bytes();
        self.append_record(
            RecordType::SurrogateAlloc,
            TenantId::new(0),
            VShardId::new(0),
            DatabaseId::DEFAULT,
            &payload,
        )
    }

    /// Append the `(surrogate, pk_bytes)` bindings of one collection as
    /// `SurrogateBindBatch` records. Emitted by the surrogate assigner after
    /// the catalog txn that writes `_system.surrogate_pk{,_rev}`.
    ///
    /// Each record fits one double-write slot, so a batch costs one slot
    /// write per record, never one per binding. The caller syncs. An empty
    /// `binds` appends nothing. Returns the LSN of every appended record.
    /// `vshard_id` is `0` — surrogate bindings are node-global metadata.
    pub fn append_surrogate_binds(
        &self,
        database_id: DatabaseId,
        tenant_id: TenantId,
        collection: &str,
        binds: &[(u32, &[u8])],
    ) -> crate::Result<Vec<Lsn>> {
        let max_payload = self
            .max_payload()
            .min(nodedb_wal::record::SURROGATE_BIND_PAYLOAD_MAX);
        let payloads = nodedb_wal::record::SurrogateBindBatchPayload::encode_chunks(
            collection,
            binds,
            max_payload,
        )
        .map_err(crate::Error::Wal)?;
        payloads
            .iter()
            .map(|payload| {
                self.append_record(
                    RecordType::SurrogateBindBatch,
                    tenant_id,
                    VShardId::new(0),
                    database_id,
                    payload,
                )
            })
            .collect()
    }

    /// Append a payload-free `ProposalApplied` marker carrying this
    /// appender's apply key. An apply that writes no record of its own
    /// appends it in place of its forward record, so the proposal's key still
    /// reaches the WAL.
    ///
    /// Returns `None` and appends nothing for an appender with no apply key.
    pub fn append_proposal_applied(
        &self,
        tenant_id: TenantId,
        vshard_id: VShardId,
        database_id: DatabaseId,
    ) -> crate::Result<Option<Lsn>> {
        if self.apply_key() == super::appender::NO_APPLY_KEY {
            return Ok(None);
        }
        self.append_record(
            RecordType::ProposalApplied,
            tenant_id,
            vshard_id,
            database_id,
            &[],
        )
        .map(Some)
    }

    /// Append a `SnapshotInstalled` record: a Raft snapshot install replaced
    /// the state of data group `group_id` on this node.
    pub fn append_snapshot_installed(&self, group_id: u64) -> crate::Result<Lsn> {
        self.append_record(
            RecordType::SnapshotInstalled,
            TenantId::new(0),
            VShardId::new(0),
            DatabaseId::DEFAULT,
            &group_id.to_le_bytes(),
        )
    }

    /// Append a `ChangePosition` marker. `payload` names a Raft entry's
    /// proposal key and its replicated log position.
    pub fn append_change_position(
        &self,
        tenant_id: TenantId,
        vshard_id: VShardId,
        database_id: DatabaseId,
        payload: &[u8],
    ) -> crate::Result<Lsn> {
        self.append_record(
            RecordType::ChangePosition,
            tenant_id,
            vshard_id,
            database_id,
            payload,
        )
    }

    /// Append a `SyncSeqAdvance` watermark record. Emitted by the Data Plane sync
    /// handler after durably applying an ingest message, to make the per-stream
    /// high-watermark crash-recoverable.
    ///
    /// `vshard_id` is `0` — the sync HWM is a node-global idempotency state,
    /// not sharded user data.
    pub fn append_sync_seq_advance(
        &self,
        producer_id: u64,
        epoch: u64,
        stream_id: u64,
        seq: u64,
    ) -> crate::Result<Lsn> {
        self.append_sync_mark(nodedb_wal::record::SyncSeqAdvancePayload::new(
            producer_id,
            epoch,
            stream_id,
            seq,
        ))
    }

    /// Append the `SyncSeqAdvance` record `mark`. A mark that names its
    /// frame's record takes effect at that record in replay.
    pub fn append_sync_mark(
        &self,
        mark: nodedb_wal::record::SyncSeqAdvancePayload,
    ) -> crate::Result<Lsn> {
        let payload = mark.to_bytes();
        self.append_record(
            RecordType::SyncSeqAdvance,
            TenantId::new(0),
            VShardId::new(0),
            DatabaseId::DEFAULT,
            &payload,
        )
    }
}
