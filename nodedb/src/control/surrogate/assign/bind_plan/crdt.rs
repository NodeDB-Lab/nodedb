// SPDX-License-Identifier: BUSL-1.1

//! CRDT ops: every document-level op keys its row by `document_id.as_bytes()`.

use nodedb_physical::physical_plan::CrdtOp;

use super::binder::IdentityBinder;

pub(super) fn bind(binder: &IdentityBinder<'_>, op: &mut CrdtOp) -> crate::Result<()> {
    match op {
        // Every document-level op carries the surrogate its coordinator bound.
        CrdtOp::Apply {
            collection,
            document_id,
            surrogate,
            ..
        }
        | CrdtOp::ApplyAuthenticated {
            collection,
            document_id,
            surrogate,
            ..
        }
        | CrdtOp::DocUpsert {
            collection,
            document_id,
            surrogate,
            ..
        }
        | CrdtOp::RestoreToVersion {
            collection,
            document_id,
            surrogate,
            ..
        }
        | CrdtOp::ListInsert {
            collection,
            document_id,
            surrogate,
            ..
        }
        | CrdtOp::ListDelete {
            collection,
            document_id,
            surrogate,
            ..
        }
        | CrdtOp::ListMove {
            collection,
            document_id,
            surrogate,
            ..
        } => binder.resolve_in_place(
            binder.plan_key(collection.as_str())?,
            document_id.as_bytes(),
            surrogate,
        ),
        // A delete removes a row it never creates: a key its coordinator
        // found unbound stays unbound unless the catalog binds it.
        CrdtOp::DocDelete {
            collection,
            document_id,
            surrogate,
            ..
        } => binder.resolve_existing_in_place(
            binder.plan_key(collection.as_str())?,
            document_id.as_bytes(),
            surrogate,
        ),
        CrdtOp::DocDeleteMany {
            collection,
            targets,
            ..
        } => {
            let key = binder.plan_key(collection.as_str())?;
            for target in targets {
                binder.resolve_existing_in_place(
                    key,
                    target.document_id.as_bytes(),
                    &mut target.surrogate,
                )?;
            }
            Ok(())
        }
        // Reads, snapshots, constraints, policies and previews create no row.
        // A truncate names its rows by surrogate once applied.
        CrdtOp::Read { .. }
        | CrdtOp::DocTruncate { .. }
        | CrdtOp::ImportSnapshot { .. }
        | CrdtOp::SetConstraints { .. }
        | CrdtOp::DropConstraints { .. }
        | CrdtOp::ReadConstraints { .. }
        | CrdtOp::SetPolicy { .. }
        | CrdtOp::GetPolicy { .. }
        | CrdtOp::ReadAtVersion { .. }
        | CrdtOp::GetVersionVector { .. }
        | CrdtOp::ExportDelta { .. }
        | CrdtOp::CompactAtVersion { .. }
        | CrdtOp::PreviewApply { .. }
        | CrdtOp::BuildMergeDelta { .. } => Ok(()),
    }
}
