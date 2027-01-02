// SPDX-License-Identifier: Apache-2.0

//! Physical plan types dispatched from Control Plane to Data Plane.
//!
//! The top-level [`PhysicalPlan`] enum delegates to per-engine sub-enums,
//! each defined in its own module. This keeps each engine's operations
//! isolated.

pub mod aggregate_functions;
pub mod array;
pub mod calvin_reply;
pub mod cluster_array;
pub mod cluster_event;
pub mod collection;
pub mod columnar;
pub mod crdt;
pub mod doc_config_canon;
pub mod doc_config_wire;
pub mod document;
pub mod document_pin_needs;
pub mod exchange;
pub mod gathered_source;
pub mod graph;
pub mod join_type;
pub mod kv;
pub mod lateral_on;
pub mod meta;
pub mod meta_calvin;
pub mod meta_restore;
pub mod meta_restore_keys;
pub mod meta_snapshot;
pub mod meta_version_purge;
pub mod plan;
pub mod query;
mod recursive_step;
pub mod redo_origin;
pub mod redo_pins;
pub mod redo_stream_page;
pub mod resolve_part;
pub mod returning_accessor;
pub mod rls_write_check_accessor;
pub mod routing;
pub mod set_op;
pub mod side_rows;
pub mod sort_key;
pub mod spatial;
pub mod staged_classify;
pub mod streaming;
pub mod text;
pub mod tiering;
pub mod timeseries;
pub mod truncate_target;
pub mod vector;
pub mod wire;
pub mod written_collections;

pub use aggregate_functions::{
    AggregateParam, GENERIC_AGGREGATE_FUNCTIONS, PARAMETERIZED_AGGREGATE_FUNCTIONS,
};
pub use array::{ArrayBinaryOp, ArrayOp, ArrayReducer};
pub use calvin_reply::{CalvinInstall, CalvinReplySpec, CalvinResolvedPart};
pub use cluster_array::ClusterArrayOp;
pub use cluster_event::{ClusterEventOp, MAX_REMOTE_CDC_COMMITTED_OFFSETS};
pub use columnar::{ColumnarInsertIntent, ColumnarOp};
pub use crdt::{CrdtDeleteTarget, CrdtOp, CrdtWriteVerb, decode_fields_body, encode_fields_body};
pub use doc_config_canon::CanonError;
pub use doc_config_wire::{DocConfigWire, DocConfigWireError};
pub use document::{
    BalancedDef, CheckConstraintWire, CheckFacts, CheckMembershipWire, DeclaredColumn,
    DocIndexFence, DocIndexOwner, DocumentOp, DocumentPageSource, DocumentRegisterSpec,
    DocumentResolveOutcome, DocumentResolvedMutation, EmptyValidTime, EnforcementOptions,
    GeneratedColumnSpec, IndexProbe, MaterializedSumBinding, OllpPredictedEdge, PendingColumns,
    PeriodLockConfig, QuerySource, RedoSumTargets, RegisteredIndex, RegisteredIndexState,
    ResolvedSumTarget, ReturningColumns, ReturningItem, ReturningSpec, RowSource,
    StorageConversion, StorageMode, SumTargetKey, TOP_LEVEL_BUILD_PATH, TextFieldSet,
    TimeseriesSchema, UpdateValue, UpsertValidTime, ValidTimeBounds, ValidTimeChange,
    ValidTimeRowMissing, resolved_sum_surrogate, row_valid_time,
};
pub use document_pin_needs::{DocumentPinNeeds, document_pin_needs};
pub use exchange::{ExchangeMode, ExchangeOp};
pub use gathered_source::{GatheredSource, RenamedColumn};
pub use graph::{
    ALL_VERSIONS_REFUSED, AlgoEdge, AlgoStage, BatchEdge, BspSuperstepPlan, BspSuperstepResult,
    EdgePrecondition, GraphOp, GraphReadScope, GraphSystemCut, RagBindingRow, RagLegs, RagStage,
    RagTextHit, RagVectorHit, WccSuperstepPlan, WccSuperstepResult,
};
pub use join_type::{ANTI_NULL_AWARE_CORRELATED_JOIN, SCALAR_CROSS_JOIN, SCALAR_LEFT_JOIN};
pub use kv::{
    KvBatchIntent, KvColumnsPending, KvCounterShape, KvDeclaredColumns, KvOp, KvResolveOutcome,
    KvResolvedMutation, KvTtlMode, KvZeroTtl, SortedIndexRead, SortedIndexSpec, TransferAmount,
};
pub use lateral_on::{LateralOnSubquery, LateralOnTest};
pub use meta::MetaOp;
pub use meta_restore::{
    RestoredArrayCells, RestoredEdgeVersion, RestoredIdentity, RestoredKvKey, RestoredNodeLabels,
    RestoredRedo, RestoredRow,
};
pub use meta_restore_keys::{RestoredColumnarKey, RestoredSyncedText, RestoredVectorRow};
pub use meta_snapshot::{CutCaptureRequest, DepartedCollection, SnapshotClearTarget};
pub use meta_version_purge::{MirrorHistoryFloor, PURGE_REMAINING_KEY, RetainedHistory};
pub use plan::PhysicalPlan;
pub use query::{AggregateSpec, GroupKeySpec, JoinProjection, QueryOp};
pub use recursive_step::RecursiveStep;
pub use redo_origin::RedoOrigin;
pub use redo_pins::{ConfigPin, ConfigPinKey, CrsPin, PinnedWrite, RedoPins, pin_digest};
pub use redo_stream_page::{RedoStreamPage, RedoStreamSection};
pub use resolve_part::{RejectedLines, ResolvedTxnOpen, ResolvedTxnPart};
pub use routing::plan_contains_cluster_partitioned_leaf;
pub use set_op::SetOpKind;
pub use side_rows::SideRows;
pub use sort_key::SortKeySpec;
pub use spatial::{SpatialOp, SpatialPredicate};
pub use staged_classify::StagedClassifyPage;
pub use text::{ScoreScanBound, ScoreScanOrder, TextOp, TextRebuildProgress, TextScoreSpec};
pub use tiering::{TierRead, TierSegment, TierSource, TieringError, TieringPlan};
pub use timeseries::{
    AggregateIncarnation, PartitionsAction, RefreshCut, TimeseriesOp, TimeseriesResolve,
    UNBOUNDED_TIME_RANGE,
};
pub use vector::{
    VectorDirectRow, VectorDirectWriteIntent, VectorOp, VectorResolveOutcome,
    VectorResolvedMutation, VectorWriteTargets,
};
pub use wire::{decode, encode};
pub use written_collections::{
    pin_required_collections, restored_collections, written_collections,
};
