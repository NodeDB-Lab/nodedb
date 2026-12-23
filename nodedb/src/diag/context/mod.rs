// SPDX-License-Identifier: BUSL-1.1

//! Forensic payloads for capture sites outside the WAL, grouped by the
//! subsystem that detects them.
//!
//! A grouping key excludes per-occurrence values, so a retry loop files one
//! report with a rising count instead of one per attempt.

mod array_sync;
mod audit;
mod boot_judge;
mod calvin_frozen;
mod catalog;
mod change_feed;
mod columnar;
mod continuous_agg;
mod crdt;
mod crdt_dead_letter_store;
mod crs;
mod cut_barrier;
mod data_plane;
mod event_image;
mod held_entry;
mod index_rebuild;
mod index_rollback;
mod ingest;
mod install_fence;
mod kv_expiry;
mod lease;
mod mirror;
mod outcome_floor;
mod quota;
mod raft_apply;
mod read_cut;
mod recovery;
mod redo_stream;
mod retention;
mod spill;
mod storage_bytes;
mod sync_frame;
mod vector;
mod vector_build;
mod version_cleanup;
mod vshard_departure;
mod write_path;

pub(in crate::diag) use array_sync::ArraySnapshotBufferPoisoned;
pub(in crate::diag) use audit::{
    AuditFlushNotPersisted, AuditPruneNotApplied, AuditWalAppendFailed, AuditWalNotTruncated,
    SecurityBusLagged, SecurityBusRowsNotRecorded,
};
pub(in crate::diag) use boot_judge::{RedoBoundaryMissing, RedoEventSourceUnknown};
pub(in crate::diag) use calvin_frozen::CalvinFrozenReplyStoreFailed;
pub(in crate::diag) use catalog::{
    CatalogApplyOrphanRow, ConsumerGroupOffsetsRetained, MetadataApplyWedged,
    PermissionTreeSourceReloadFailed, PurgeLogPruneNotProposed, RegistryRowUnread,
    SynonymGroupNotApplied,
};
pub(in crate::diag) use change_feed::{
    ChangeJournalFailed, ChangeJournalHalted, ChangeRunRejected,
};
pub(in crate::diag) use columnar::{
    ColumnarSegmentCorrupt, QuarantineRecordEvicted, TimeseriesFlushNotInstalled,
    TimeseriesIdleFlushFailed, TimeseriesPartitionUnreadable,
};
pub(in crate::diag) use continuous_agg::{
    ContinuousAggregateNotApplied, ContinuousAggregateStateFault,
};
pub(in crate::diag) use crdt::{
    ConstraintInstallDeferred, CrdtDeadLetterNotEnqueued, HistoryCompactionNotApplied,
};
pub(in crate::diag) use crdt_dead_letter_store::{
    CrdtDeadLetterNotRestored, CrdtDeadLetterNotStored,
};
pub(in crate::diag) use crs::{CustomCrsSetDigestUnencoded, CustomCrsSetNotApplied};
pub(in crate::diag) use cut_barrier::CutBarrierNotPlaced;
pub use data_plane::LostResponseWrite;
pub(in crate::diag) use data_plane::{
    CalvinApplyHalted, CalvinCompletionTimeout, CalvinStageRefusedInternal, CoreFailStopped,
    DataPlaneResponseLost, RedoNoteMisnamed, VectorPayloadUndecodable,
};
pub(in crate::diag) use event_image::{StrictRowImageUnrendered, TimeseriesRowImageUndecodable};
pub(in crate::diag) use held_entry::{ApplyPanicked, HeldEntryDebtNotRecorded, RedoEntryMalformed};
pub(in crate::diag) use index_rebuild::{
    DocIndexStepDeferred, IndexRebuildNotInstalled, TextIndexStepOwed,
};
pub(in crate::diag) use index_rollback::IndexRollbackFailed;
pub use ingest::IlpFlushOutcome;
pub(in crate::diag) use ingest::{CatchupRecordMisnamed, IlpAcceptedLinesDropped};
pub(in crate::diag) use install_fence::{StoredCollectionNameMalformed, StreamKeyUndeclared};
pub(in crate::diag) use kv_expiry::KvReapEntryUnusable;
pub(in crate::diag) use lease::{
    DdlCleanupNotCompleted, DescriptorDrainNotEnded, DescriptorLeaseNotRenewed,
    DescriptorLeaseReleaseDropped,
};
pub(in crate::diag) use mirror::{MirrorLinkStopped, MirrorStatusUnread};
pub(in crate::diag) use outcome_floor::{WriteWindowHeld, WriteWindowLeaked};
pub use quota::{DATABASE_SCOPE, TENANT_SCOPE};
pub(in crate::diag) use quota::{
    QuotaRowNotInstalled, QuotaRowWriteFailed, QuotaScopePurgeIncomplete, QuotaScopeReplayAborted,
    ScopeQuotaNotInstalled,
};
pub(in crate::diag) use raft_apply::{
    CalvinBarrierLogStoreFailed, CalvinLeftStateNotForgotten, RaftEntryReapplied,
};
pub(in crate::diag) use read_cut::OrdinalReservationLeaked;
pub(in crate::diag) use recovery::WalArchivalFailedTruncationHeld;
pub(in crate::diag) use redo_stream::{
    RedoAbandonGivenUp, RedoChangesUnstaged, RedoSnapshotDebtNotRecorded, RedoStreamLostHere,
};
pub(in crate::diag) use retention::{RetentionAutowireOrphaned, SequenceRestartFailed};
pub(in crate::diag) use spill::SpillCleanupFailed;
pub(in crate::diag) use storage_bytes::{
    StorageBytesResidue, StorageBytesSampleFailed, StorageBytesUnderflow, StorageSharePeerSkipped,
};
pub(in crate::diag) use sync_frame::{SyncFrameBodyUndecodable, SyncFrameUndecodable};
pub(in crate::diag) use vector::VectorIndexNotApplied;
pub(in crate::diag) use vector_build::{
    VectorBuildNotInstalled, VectorBuilderUnavailable, VectorCodecNotBuilt,
};
pub(in crate::diag) use version_cleanup::{HistoryChargeStale, VersionCleanupFailed};
pub(in crate::diag) use vshard_departure::VShardDeparturePurgeFailed;
pub(in crate::diag) use write_path::{
    BatchInsertWithoutSurrogates, FtsIndexUpdateFailed, OrphanedIndexEntryAfterDelete,
    StrictRowUndecodable, WriteAckedWithoutDurability,
};
