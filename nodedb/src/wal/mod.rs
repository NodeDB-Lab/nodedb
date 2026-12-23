// SPDX-License-Identifier: BUSL-1.1

pub mod archiver;
pub mod audit_archive;
pub mod audit_segment;
pub mod columnar_dml_updates;
pub mod crdt_doc_payload;
pub mod crdt_list_payload;
pub mod crdt_payload;
pub mod document_index_payload;
pub mod group_commit;
pub mod manager;
pub mod redo;
pub mod replay;
pub mod timeseries_batch_payload;

pub use audit_segment::AuditWalSegment;
pub(crate) use columnar_dml_updates::{decode_columnar_dml_updates, encode_columnar_dml_updates};
pub(crate) use crdt_doc_payload::CrdtDocOpWalRecord;
pub(crate) use crdt_list_payload::CrdtListOpWalRecord;
pub(crate) use crdt_payload::{
    CrdtDeltaSigning, CrdtDeltaTarget, CrdtDeltaWalError, CrdtDeltaWalPayload,
};
pub(crate) use document_index_payload::{DocumentIndexBuildRecord, DocumentIndexRetireRecord};
pub use manager::WalManager;
pub use redo::{
    ARRAY_RESTORE, ArrayRestoreRedo, BootVerdict, BootVerdictOutcome, COLUMNAR_RESTORE,
    CalvinPositionId, CalvinStamp, CapturedEntry, CarriedRedoStream, ColumnarRestoreRedo,
    ColumnarRestoreVersion, CommitBoundary, ContinuedRedo, CrossShardAppliedKey,
    DeclaredStreamKeys, DocumentDeleteRedo, DocumentPutRedo, DocumentPutStamp, EVERY_ROW,
    EdgeCutRedo, EdgeDeleteRedo, EdgePutRedo, GroupMembership, JudgedRedo, KV_RESTORE,
    KvRestoreLive, KvRestoreRedo, KvRestoreVersion, NeverDurableRedos, NodeLabelRedo, OriginAppend,
    PublishPosition, RedoBoundary, RedoBoundaryPiece, RedoChunkHeader, RedoChunkPiece,
    RedoChunkRecord, RedoChunkRef, RedoJudgeError, RedoPublish, RedoRecord, RedoRowChange,
    RedoRowKind, RedoRowSource, RedoStreamId, RedoStreamKeys, RedoStreamReader, RedoStreamRef,
    RedoSubRecord, RedoSyncStream, ReplayedCaptures, RowSourceIndex, SPATIAL_SRID, SpatialSridRedo,
    SplitRedo, StoredBoundary, StreamKeysWalk, TIMESERIES_ENDED_PARTITION, TIMESERIES_RESTORE,
    TIMESERIES_SERIES_CATALOG, TimeseriesEndedPartitionRedo, TimeseriesRestoreRedo,
    TimeseriesSeriesCatalogRedo, VECTOR_RESTORE, VectorRestoreIndex, VectorRestoreLive,
    VectorRestoreNode, VectorRestoreRedo, VectorSidecarVersion, WalReadSource, WriteGroup,
    WriteGroupRecord, WriteSetCapture, boundaries_in, boundary_of, chunk_crc, split_redo,
};
pub use replay::SyncHwmReplayMaps;
pub use replay::SyncHwmReplayStats;
pub use replay::replay_surrogate_records;
pub use replay::replay_sync_hwm_records;
pub(crate) use timeseries_batch_payload::{
    ColumnarConflictPolicy, DecodedBatchRecord, decode_batch_record,
};
