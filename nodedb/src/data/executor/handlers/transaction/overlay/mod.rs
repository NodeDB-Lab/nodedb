// SPDX-License-Identifier: BUSL-1.1

mod array_merge;
mod array_staged;
mod columnar_keys;
mod columnar_merge;
mod doc_view;
mod fts_merge;
mod fts_score;
mod graph_staged;
mod kv_merge;
mod lease;
mod merge;
mod multi_vector_merge;
mod row_tags;
mod sparse_merge;
mod spatial_merge;
mod staged;
mod staged_journal;
mod staged_read;
mod staged_rows;
mod staged_sidecar;
mod staged_slot_alloc;
mod staged_slots;
mod staged_spill;
mod staged_truncate;
mod staged_unique;
mod staged_valid;
mod staged_vector;
mod timeseries_merge;
mod vector_merge;
mod vector_primary_merge;

pub use array_merge::ArrayOverlayMergeError;
pub(in crate::data::executor) use array_merge::ArrayOverlayMergeParams;
pub use array_staged::{ArrayTxnOverlay, StagedCellPut};
pub(in crate::data::executor) use columnar_merge::{
    ColumnarMatchedRow, ColumnarOverlayMergeParams, decode_staged_row,
};
pub(in crate::data::executor) use doc_view::{DocBaseRow, DocOverlayView};
pub(in crate::data::executor) use fts_merge::staged_phrase_hits;
pub use graph_staged::{EdgeValidTime, GraphCollKey, GraphTxnOverlay, NodeLabelDelta, StagedEdge};
pub(in crate::data::executor) use kv_merge::KvBaseRow;
pub(in crate::data::executor) use merge::IndexOverlayMergeParams;
pub(in crate::data::executor) use multi_vector_merge::MultiVectorHides;
pub use row_tags::BodyWrites;
pub(in crate::data::executor) use sparse_merge::SparseMergeParams;
pub(in crate::data::executor) use spatial_merge::{
    SpatialOverlayMergeParams, decode_staged_spatial_row,
};
pub use staged::{CollectionOverlay, Staged, TouchedSlot, TxnOverlay};
pub(in crate::data::executor) use staged_rows::{StagedRead, StagedRows};
pub use staged_sidecar::{BitemporalStamp, StagedTtl};
pub use staged_slots::StagedSlot;
pub(in crate::data::executor) use staged_unique::StagedUniqueCache;
pub use staged_valid::StagedValidity;
pub use staged_vector::StagedVectorRow;
pub(in crate::data::executor) use timeseries_merge::{StagedTsRows, TimeseriesOverlayMergeParams};
pub(in crate::data::executor) use vector_merge::VectorMergeParams;
pub(in crate::data::executor) use vector_primary_merge::{
    SidecarRowShape, staged_vector_scan_body, staged_vector_sidecar,
};
