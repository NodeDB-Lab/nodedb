// SPDX-License-Identifier: Apache-2.0

//! CRDT state management backed by loro.
//!
//! Each `CrdtState` wraps a `LoroDoc` representing one tenant/namespace's
//! state. Collections within the doc are `LoroMap` instances keyed by row ID,
//! where each row is itself a `LoroMap` of field→value.

pub mod changed_rows;
pub mod container_merge;
pub mod core;
pub(crate) mod document_cell;
pub mod frontier_digest;
pub mod history;
pub(crate) mod import_admission;
mod materialize;
pub mod preview;
mod preview_current;
pub mod rekey;
pub mod remove_fields;
pub(crate) mod restore_containers;
mod row_deep;
pub mod row_image;
pub mod row_merge;
pub mod row_snapshot;
pub mod row_write;
pub mod scalar_row;
pub mod snapshot;
mod write_fork;
pub mod write_set;

pub use changed_rows::TrackedImport;
pub use container_merge::ORIGIN_MERGE_PEER_ID;
pub use core::CrdtState;
pub use import_admission::{
    CrdtImportLimits, DEFAULT_MAX_IMPORT_BYTES, DEFAULT_MAX_IMPORT_OPS, ImportAdmission,
};
pub use preview::{
    CrdtDeltaPreview, CrdtDeltaPreviewLimits, DEFAULT_MAX_DELTA_BYTES,
    DEFAULT_MAX_ENCODED_DELTA_OPS, DEFAULT_MAX_POST_IMAGE_BYTES,
};
pub use row_image::RowImage;
pub use row_write::RowWrite;
pub use scalar_row::ScalarRowBase;
pub use write_set::WriteSetImport;
