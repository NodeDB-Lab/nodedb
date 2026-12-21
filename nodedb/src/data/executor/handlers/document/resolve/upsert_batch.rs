// SPDX-License-Identifier: BUSL-1.1

//! Resolver for `BatchUpsert`. Judges every row as `execute_upsert_batch`
//! judges it and ships one `Put` per key the page writes. A key the page
//! names twice ships its final body, with the stored row the page read as
//! its precondition: the apply checks every precondition before it applies
//! any.

use std::collections::HashMap;

use nodedb_physical::physical_plan::{
    DocumentResolveOutcome, ResolvedSumTarget, ReturningSpec, UpdateValue, UpsertValidTime,
    ValidTimeBounds, ValidTimeChange,
};
use nodedb_types::{RlsWriteCheck, Surrogate};

use super::context::{
    ResolveResult, ResolvedPut, put_mutation, resolved_response_payload, row_key_of,
};
use crate::bridge::envelope::ErrorCode;
use crate::data::executor::core_loop::CoreLoop;
use crate::data::executor::handlers::point::apply_put::stored_body::StoredBodyInput;
use crate::data::executor::handlers::rls_write_gate;
use crate::data::executor::handlers::upsert::merge_upsert_body;
use crate::data::executor::task::ExecutionTask;
use crate::engine::document::store::RowIdentity;

/// Borrowed arguments for [`CoreLoop::resolve_upsert_batch`].
pub(super) struct ResolveUpsertBatch<'a> {
    pub tid: u64,
    pub collection: &'a str,
    pub documents: &'a [(String, Vec<u8>)],
    pub surrogates: &'a [Surrogate],
    pub on_conflict_updates: &'a [(String, UpdateValue)],
    pub returning: Option<&'a ReturningSpec>,
    pub rls_filters: &'a [u8],
    pub rls_write_check: &'a RlsWriteCheck,
    pub resolved_sum_targets: &'a [ResolvedSumTarget],
    /// The interval each row names, parallel to `documents`.
    pub valid_times: &'a [Option<ValidTimeBounds>],
    /// The valid-time change of `DO UPDATE SET`, one for every row.
    pub on_conflict_valid_time: ValidTimeChange,
}

/// One key the page writes.
struct ResolvedKey<'a> {
    document_id: &'a str,
    surrogate: Surrogate,
    /// The stored row the page read. `None` when the key was absent.
    precondition: Option<Vec<u8>>,
    /// The stored valid interval the page read on a bitemporal collection.
    precondition_valid_time: Option<ValidTimeBounds>,
    /// The MessagePack body the page stores.
    body: Vec<u8>,
    /// The fields the merges wrote. `None` for an absent key.
    assigned: Option<Vec<String>>,
    /// The valid interval the page stores.
    valid: ValidTimeBounds,
}

impl CoreLoop {
    /// Resolve a `BatchUpsert` to the row writes it would apply.
    pub(super) fn resolve_upsert_batch(
        &self,
        task: &ExecutionTask,
        args: ResolveUpsertBatch<'_>,
    ) -> ResolveResult {
        let ResolveUpsertBatch {
            tid,
            collection,
            documents,
            surrogates,
            on_conflict_updates,
            returning,
            rls_filters,
            rls_write_check,
            resolved_sum_targets,
            valid_times,
            on_conflict_valid_time,
        } = args;
        if surrogates.len() != documents.len() || valid_times.len() != documents.len() {
            return Err(ErrorCode::Internal {
                detail: format!(
                    "document batch upsert for '{collection}' carries {} documents, {} \
                     surrogates and {} valid times; every row must carry its own",
                    documents.len(),
                    surrogates.len(),
                    valid_times.len(),
                ),
            });
        }
        let ctx = self.doc_resolve_ctx(task, tid, collection);
        let mut keys: Vec<ResolvedKey<'_>> = Vec::new();
        let mut slot_of: HashMap<Surrogate, usize> = HashMap::new();
        // The key slot of every row, in `documents` order.
        let mut row_slots: Vec<usize> = Vec::with_capacity(documents.len());
        for (((document_id, value), &surrogate), &row_valid) in
            documents.iter().zip(surrogates).zip(valid_times)
        {
            let valid_time = UpsertValidTime {
                row: row_valid,
                on_conflict: on_conflict_valid_time,
            };
            let assigns = valid_time.conflict_assigns(!on_conflict_updates.is_empty());
            if let Some(&slot) = slot_of.get(&surrogate) {
                let Some(key) = keys.get_mut(slot) else {
                    continue;
                };
                let existing = crate::data::executor::doc_format::decode_document_value(&key.body)
                    .map_err(|_| ErrorCode::Internal {
                        detail: "failed to decode document for upsert".into(),
                    })?;
                let merged = merge_upsert_body(
                    existing,
                    value,
                    on_conflict_updates,
                    assigns,
                    &self.crs_context(),
                )?;
                key.body = merged.body;
                // A repeated key merges into the version its earlier row
                // stored, interval included.
                key.valid = valid_time
                    .on_conflict(assigns)
                    .apply_to(key.valid)
                    .map_err(|e| ErrorCode::from(crate::Error::from(e)))?;
                if let Some(assigned) = &mut key.assigned {
                    assigned.extend(merged.assigned);
                }
                row_slots.push(slot);
                continue;
            }
            let existing = self.doc_resolve_read(&ctx, collection, &row_key_of(surrogate))?;
            let change = if existing.is_some() {
                valid_time.on_conflict(assigns)
            } else {
                valid_time.on_insert()
            };
            let prior_valid_time = if ctx.bitemporal {
                existing
                    .as_ref()
                    .and_then(|row| row.valid_time)
                    .unwrap_or(ValidTimeBounds::ALL_TIME)
            } else {
                ValidTimeBounds::ALL_TIME
            };
            let valid = change
                .apply_to(prior_valid_time)
                .map_err(|e| ErrorCode::from(crate::Error::from(e)))?;
            let (precondition, precondition_valid_time, body, assigned) = match existing {
                Some(row) => {
                    let existing_value =
                        crate::data::executor::handlers::upsert::decode_stored_row(
                            &row.body,
                            ctx.strict_schema.as_ref(),
                        )?;
                    let merged = merge_upsert_body(
                        existing_value,
                        value,
                        on_conflict_updates,
                        assigns,
                        &self.crs_context(),
                    )?;
                    (
                        Some(row.body),
                        row.valid_time,
                        merged.body,
                        Some(merged.assigned),
                    )
                }
                None => (None, None, value.clone(), None),
            };
            slot_of.insert(surrogate, keys.len());
            row_slots.push(keys.len());
            keys.push(ResolvedKey {
                document_id: document_id.as_str(),
                surrogate,
                precondition,
                precondition_valid_time,
                body,
                assigned,
                valid,
            });
        }

        let config_key = (
            task.request.database_id,
            crate::types::TenantId::new(tid),
            collection.to_string(),
        );
        let sys_from = self.bitemporal_ordinal();
        let mut stored_images: Vec<Vec<u8>> = Vec::with_capacity(keys.len());
        for key in &keys {
            let row_identity =
                crate::engine::document::store::StorageKey::for_surrogate(key.surrogate)
                    .to_identity();
            let crs = self.crs_context();
            rls_write_gate::admit_optional_stored_row(
                rls_write_check,
                key.precondition
                    .as_deref()
                    .map(|prior| rls_write_gate::GatedRow {
                        body: prior,
                        identity: &row_identity,
                        strict_schema: ctx.strict_schema.as_ref(),
                        identity_column: &ctx.identity_column,
                    }),
                tid,
                collection,
                &crs,
            )
            .map_err(ErrorCode::from)?;
            rls_write_gate::admit_stored_row(
                rls_write_check,
                rls_write_gate::GatedRow {
                    body: &key.body,
                    identity: &row_identity,
                    strict_schema: None,
                    identity_column: &ctx.identity_column,
                },
                tid,
                collection,
                &crs,
            )
            .map_err(ErrorCode::from)?;
            let guards = match &key.assigned {
                Some(assigned) => {
                    crate::data::executor::enforcement::typeguard::GuardScope::Assigned(assigned)
                }
                None => crate::data::executor::enforcement::typeguard::GuardScope::Document,
            };
            // `RETURNING` projects the stored image the apply builds.
            let stored = self
                .build_stored_body(StoredBodyInput {
                    config_key: &config_key,
                    surrogate: key.surrogate,
                    value: &key.body,
                    bitemporal: ctx.bitemporal,
                    sys_from,
                    valid_from_ms: key.valid.from_ms,
                    valid_until_ms: key.valid.until_ms,
                    guards,
                })
                .map_err(ErrorCode::from)?
                .stored;
            let doc_id = RowIdentity::from_user_key(key.document_id);
            self.check_stored_document_constraints(
                &config_key,
                &stored,
                ctx.strict_schema.as_ref(),
                Some(&doc_id),
                &ctx.identity_column,
            )?;
            stored_images.push(stored);
        }

        // One reply row per page row, each its key's stored image.
        let identities: Vec<RowIdentity> = keys
            .iter()
            .map(|key| RowIdentity::from_user_key(key.document_id))
            .collect();
        let rows: Vec<(&RowIdentity, &[u8])> = row_slots
            .iter()
            .filter_map(|&slot| Some((identities.get(slot)?, stored_images.get(slot)?.as_slice())))
            .collect();
        let response_payload =
            resolved_response_payload(returning, rls_filters, &ctx, &rows, &self.crs_context())?;

        Ok(DocumentResolveOutcome {
            mutations: keys
                .into_iter()
                .map(|key| {
                    put_mutation(
                        task.request.database_id,
                        ResolvedPut {
                            collection,
                            document_id: key.document_id,
                            surrogate: key.surrogate,
                            value: key.body,
                            precondition: key.precondition,
                            precondition_valid_time: key.precondition_valid_time,
                            resolved_sum_targets,
                            valid_time: key.valid,
                        },
                    )
                })
                .collect::<Result<Vec<_>, ErrorCode>>()?,
            response_payload,
        })
    }
}
