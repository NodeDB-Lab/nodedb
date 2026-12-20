// SPDX-License-Identifier: Apache-2.0

//! Batchable payload for [`DocumentOp::RegisterBatch`].

use nodedb_types::QualifiedCollection;

use super::declared_column::DeclaredColumn;
use super::op::DocumentOp;
use super::pending_columns::PendingColumns;
use super::text_field_set::TextFieldSet;
use super::timeseries_schema::TimeseriesSchema;
use super::types::{EnforcementOptions, RegisteredIndex, StorageMode};

/// Collection registration parameters carried inside
/// [`DocumentOp::RegisterBatch`]. Mirrors the fields of
/// [`DocumentOp::Register`].
#[derive(
    Debug,
    Clone,
    PartialEq,
    serde::Serialize,
    serde::Deserialize,
    zerompk::ToMessagePack,
    zerompk::FromMessagePack,
)]
pub struct DocumentRegisterSpec {
    pub collection: QualifiedCollection,
    pub indexes: Vec<RegisteredIndex>,
    pub crdt_enabled: bool,
    pub storage_mode: StorageMode,
    pub enforcement: Box<EnforcementOptions>,
    pub bitemporal: bool,
    pub conflict_policy: Option<String>,
    pub timeseries: Option<Box<TimeseriesSchema>>,
    pub vector_primary: Option<Box<nodedb_types::VectorPrimaryConfig>>,
    pub vector_fields: Vec<(String, usize)>,
    pub declared_columns: Vec<DeclaredColumn>,
    pub declared_key: Option<String>,
    #[serde(default)]
    pub text_fields: TextFieldSet,
    #[serde(default)]
    pub incarnation: nodedb_types::Hlc,
    pub digest: u64,
    #[serde(default)]
    pub added_columns: Vec<nodedb_types::columnar::ColumnDef>,
    #[serde(default)]
    pub pending: Option<PendingColumns>,
}

impl DocumentRegisterSpec {
    /// Convert a [`DocumentOp::Register`] into a [`DocumentRegisterSpec`].
    /// Returns `None` for any other variant.
    pub fn from_register_op(op: DocumentOp) -> Option<Self> {
        match op {
            DocumentOp::Register {
                collection,
                indexes,
                crdt_enabled,
                storage_mode,
                enforcement,
                bitemporal,
                conflict_policy,
                timeseries,
                vector_primary,
                vector_fields,
                declared_columns,
                declared_key,
                text_fields,
                incarnation,
                digest,
                added_columns,
                pending,
            } => Some(Self {
                collection,
                indexes,
                crdt_enabled,
                storage_mode,
                enforcement,
                bitemporal,
                conflict_policy,
                timeseries,
                vector_primary,
                vector_fields,
                declared_columns,
                declared_key,
                text_fields,
                incarnation,
                digest,
                added_columns,
                pending,
            }),
            _ => None,
        }
    }

    /// Convert this spec back into a [`DocumentOp::Register`] op.
    pub fn into_register_op(self) -> DocumentOp {
        DocumentOp::Register {
            collection: self.collection,
            indexes: self.indexes,
            crdt_enabled: self.crdt_enabled,
            storage_mode: self.storage_mode,
            enforcement: self.enforcement,
            bitemporal: self.bitemporal,
            conflict_policy: self.conflict_policy,
            timeseries: self.timeseries,
            vector_primary: self.vector_primary,
            vector_fields: self.vector_fields,
            declared_columns: self.declared_columns,
            declared_key: self.declared_key,
            text_fields: self.text_fields,
            incarnation: self.incarnation,
            digest: self.digest,
            added_columns: self.added_columns,
            pending: self.pending,
        }
    }
}
