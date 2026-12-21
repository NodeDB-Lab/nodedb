// SPDX-License-Identifier: BUSL-1.1

//! The CRDT row a Calvin install leaves, predicted when the slice stages.
//!
//! The install replays each CRDT row write of the slice in plan order
//! against the collection's Loro document, and each write lands the row its
//! prediction names. The stage predicts the same rows without running any
//! write: it starts from the row the Loro document holds and folds every
//! earlier write of the slice to that row, in plan order, before the write
//! it answers for.
//!
//! A sync delta that merges into the row between the stage and the install
//! is part of the installed row only.

use loro::LoroValue;
use nodedb_crdt::state::ScalarRowBase;
use nodedb_physical::physical_plan::{CrdtOp, PhysicalPlan};

use crate::bridge::envelope::ErrorCode;
use crate::engine::crdt::tenant_state::TenantCrdtEngine;

/// One CRDT row write a plan of the slice stages.
#[derive(Debug, Clone, PartialEq)]
pub(super) struct StagedCrdtWrite {
    collection: String,
    document_id: String,
    write: CrdtRowWrite,
}

#[derive(Debug, Clone, PartialEq)]
enum CrdtRowWrite {
    /// Replace (`partial == false`) or merge the row's scalar fields.
    Upsert { fields: Vec<u8>, partial: bool },
    /// Remove the row.
    Delete,
    /// Remove every bound row in the batch.
    DeleteMany(Vec<String>),
    /// Remove every row of the collection. The write names no row.
    Truncate,
}

impl StagedCrdtWrite {
    /// The row write `plan` stages, or `None` for a plan that writes no CRDT
    /// row. A delete of an unbound key names no row.
    pub(super) fn of_plan(plan: &PhysicalPlan) -> Option<Self> {
        let (collection, document_id, write) = match plan {
            PhysicalPlan::Crdt(CrdtOp::DocUpsert {
                collection,
                document_id,
                fields,
                partial,
                ..
            }) => (
                collection,
                document_id,
                CrdtRowWrite::Upsert {
                    fields: fields.clone(),
                    partial: *partial,
                },
            ),
            PhysicalPlan::Crdt(CrdtOp::DocDelete {
                collection,
                document_id,
                surrogate: Some(_),
                ..
            }) => (collection, document_id, CrdtRowWrite::Delete),
            PhysicalPlan::Crdt(CrdtOp::DocDeleteMany {
                collection,
                targets,
                ..
            }) => {
                let deleted: Vec<String> = targets
                    .iter()
                    .filter(|t| t.surrogate.is_some())
                    .map(|t| t.document_id.clone())
                    .collect();
                if deleted.is_empty() {
                    return None;
                }
                return Some(Self {
                    collection: collection.as_str().to_string(),
                    document_id: String::new(),
                    write: CrdtRowWrite::DeleteMany(deleted),
                });
            }
            PhysicalPlan::Crdt(CrdtOp::DocTruncate { collection, .. }) => {
                return Some(Self {
                    collection: collection.as_str().to_string(),
                    document_id: String::new(),
                    write: CrdtRowWrite::Truncate,
                });
            }
            _ => return None,
        };
        Some(Self {
            collection: collection.as_str().to_string(),
            document_id: document_id.clone(),
            write,
        })
    }

    /// Whether this earlier write changes the row `other` writes. A
    /// truncate changes every row of its collection.
    fn reaches(&self, other: &Self) -> bool {
        if self.collection != other.collection {
            return false;
        }
        match &self.write {
            CrdtRowWrite::Truncate => true,
            CrdtRowWrite::DeleteMany(ids) => ids.iter().any(|id| id == &other.document_id),
            CrdtRowWrite::Upsert { .. } | CrdtRowWrite::Delete => {
                self.document_id == other.document_id
            }
        }
    }
}

/// The deep row the upsert `this` leaves once the install replayed every
/// write of `earlier` to the same row, then `this`. `engine` is the
/// tenant's CRDT engine, `None` when it holds no document yet.
pub(super) fn predicted_upsert_row(
    engine: Option<&TenantCrdtEngine>,
    earlier: &[StagedCrdtWrite],
    this: &StagedCrdtWrite,
) -> Result<LoroValue, ErrorCode> {
    let mut base =
        engine.and_then(|engine| engine.scalar_row_base(&this.collection, &this.document_id));
    let mut predicted = None;
    for write in earlier
        .iter()
        .filter(|write| write.reaches(this))
        .chain(std::iter::once(this))
    {
        match &write.write {
            CrdtRowWrite::Delete | CrdtRowWrite::DeleteMany(_) | CrdtRowWrite::Truncate => {
                base = None;
                predicted = None;
            }
            CrdtRowWrite::Upsert { fields, partial } => {
                let row = predict_upsert(base.as_ref(), write, fields, *partial)?;
                base = Some(ScalarRowBase::after_write(base.as_ref(), &row));
                predicted = Some(row);
            }
        }
    }
    predicted.ok_or_else(|| ErrorCode::Internal {
        detail: format!(
            "calvin RETURNING: the CRDT write of '{}'/'{}' is not an upsert",
            this.collection, this.document_id
        ),
    })
}

/// The row one upsert of `fields` leaves over `base`, with the error the
/// install raises for it.
fn predict_upsert(
    base: Option<&ScalarRowBase>,
    write: &StagedCrdtWrite,
    fields: &[u8],
    partial: bool,
) -> Result<LoroValue, ErrorCode> {
    let field_map =
        nodedb_physical::physical_plan::decode_fields_body(fields).map_err(|detail| {
            ErrorCode::DataException {
                detail: format!(
                    "crdt doc upsert into '{}'/'{}': {detail}",
                    write.collection, write.document_id
                ),
            }
        })?;
    let loro_fields = nodedb_crdt::loro_value::fields_to_loro_map(&field_map)
        .map_err(|error| ErrorCode::from(&error))?;
    let fields: Vec<(&str, LoroValue)> = loro_fields
        .iter()
        .map(|(name, value)| (name.as_str(), value.clone()))
        .collect();
    ScalarRowBase::predict(
        base,
        &write.collection,
        &write.document_id,
        &fields,
        !partial,
    )
    .map_err(|error| ErrorCode::from(crate::Error::Crdt(error)))
}

#[cfg(test)]
#[path = "crdt_writes_tests.rs"]
mod tests;
