// SPDX-License-Identifier: BUSL-1.1

//! Document ops: every row is keyed by `document_id.as_bytes()`, the same key
//! the planner assigned under.

use nodedb_physical::physical_plan::{DocumentOp, DocumentResolvedMutation};

use super::binder::{BindSlot, IdentityBinder};

pub(super) fn bind(binder: &IdentityBinder<'_>, op: &mut DocumentOp) -> crate::Result<()> {
    match op {
        DocumentOp::PointPut {
            collection,
            document_id,
            surrogate,
            ..
        }
        | DocumentOp::PointInsert {
            collection,
            document_id,
            surrogate,
            ..
        }
        | DocumentOp::Upsert {
            collection,
            document_id,
            surrogate,
            ..
        } => binder.resolve_in_place(
            binder.plan_key(collection.as_str())?,
            document_id.as_bytes(),
            surrogate,
        ),
        // A delete or update mutates a row it never creates: a key its
        // coordinator found unbound stays unbound unless the catalog binds it.
        DocumentOp::PointDelete {
            collection,
            document_id,
            surrogate,
            ..
        }
        | DocumentOp::PointUpdate {
            collection,
            document_id,
            surrogate,
            ..
        } => binder.resolve_existing_in_place(
            binder.plan_key(collection.as_str())?,
            document_id.as_bytes(),
            surrogate,
        ),
        DocumentOp::BatchInsert {
            collection,
            documents,
            surrogates,
            ..
        }
        | DocumentOp::BatchUpsert {
            collection,
            documents,
            surrogates,
            ..
        } => {
            // `zip` truncates silently; a row with no identity is a
            // malformed plan, refused here.
            if documents.len() != surrogates.len() {
                return Err(crate::Error::Serialization {
                    format: "physical_plan".into(),
                    detail: format!(
                        "document page into '{}' carries {} documents but {} surrogates; every \
                         row must carry its own surrogate",
                        collection.as_str(),
                        documents.len(),
                        surrogates.len(),
                    ),
                });
            }
            let key = binder.plan_key(collection.as_str())?;
            let slots = documents
                .iter()
                .zip(surrogates.iter_mut())
                .map(|((document_id, _value), surrogate)| {
                    BindSlot::keyed(key, document_id.as_bytes(), surrogate)
                })
                .collect();
            binder.resolve_slots_in_place(slots)
        }
        // The NOT-MATCHED rows a resolved MERGE inserts, keyed by the document
        // id the orchestrator derived when it assigned each surrogate. The
        // join-keyed slot the handler applies is index-aligned with the
        // identities, so an earlier binding replaces the carried value in both.
        DocumentOp::Merge {
            target_collection,
            resolved_inserts,
            resolved_insert_identities,
            ..
        } => {
            let key = binder.plan_key(target_collection.as_str())?;
            let identities: Vec<_> = resolved_insert_identities
                .iter()
                .map(|(document_id, surrogate)| {
                    (
                        key,
                        document_id.as_bytes(),
                        nodedb_types::Surrogate::new(*surrogate),
                    )
                })
                .collect();
            // Every inserted row binds in one catalog transaction.
            let bound_all = binder.resolve_many(&identities)?;
            drop(identities);
            for (index, ((_, surrogate), bound)) in resolved_insert_identities
                .iter_mut()
                .zip(bound_all)
                .enumerate()
            {
                let carried = nodedb_types::Surrogate::new(*surrogate);
                if bound == carried {
                    continue;
                }
                *surrogate = bound.as_u32();
                if let Some((_, applied)) = resolved_inserts
                    .as_mut()
                    .and_then(|inserts| inserts.get_mut(index))
                    && *applied == carried.as_u32()
                {
                    *applied = bound.as_u32();
                }
            }
            Ok(())
        }
        DocumentOp::ResolveWrite(inner) => bind(binder, inner),
        DocumentOp::ResolvedWrite { mutations, .. } => {
            let mut slots = Vec::with_capacity(mutations.len());
            for mutation in mutations.iter_mut() {
                match mutation {
                    DocumentResolvedMutation::Put {
                        collection,
                        document_id,
                        surrogate,
                        precondition: None,
                        ..
                    } => slots.push(BindSlot::keyed(
                        binder.plan_key(collection.as_str())?,
                        document_id.as_bytes(),
                        surrogate,
                    )),
                    // Existing-row updates (`precondition: Some(_)`) and
                    // deletes mutate rows whose identities are already bound
                    // in the catalog; never register a new key for them (#792).
                    DocumentResolvedMutation::Put {
                        precondition: Some(_),
                        ..
                    }
                    | DocumentResolvedMutation::Delete { .. } => {}
                }
            }
            if slots.is_empty() {
                return Ok(());
            }
            binder.resolve_slots_in_place(slots)
        }
        // A predicate or scan-driven write names its rows by surrogate alone
        // once applied; nothing here carries a key to bind.
        DocumentOp::ApplyBalanceDelta { .. }
        | DocumentOp::BulkUpdate { .. }
        | DocumentOp::BulkDelete { .. }
        | DocumentOp::UpdateFromJoin { .. }
        | DocumentOp::InsertSelect { .. }
        | DocumentOp::Truncate { .. }
        | DocumentOp::PointGet { .. }
        | DocumentOp::Scan { .. }
        | DocumentOp::RangeScan { .. }
        | DocumentOp::Register { .. }
        | DocumentOp::RegisterBatch(_)
        | DocumentOp::IndexLookup { .. }
        | DocumentOp::IndexedFetch { .. }
        | DocumentOp::DropIndex { .. }
        | DocumentOp::BackfillIndex { .. }
        | DocumentOp::EstimateCount { .. }
        | DocumentOp::MaterializeScan { .. } => Ok(()),
    }
}
