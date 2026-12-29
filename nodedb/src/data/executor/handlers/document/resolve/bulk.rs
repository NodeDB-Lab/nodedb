// SPDX-License-Identifier: BUSL-1.1

//! Resolvers for the predicate document writes: `BulkUpdate`, `BulkDelete`.
//! Each resolves the matched set via [`CoreLoop::resolve_matched_rows`],
//! decides the write policy per row, and reports one mutation per row. The
//! matched set is resolved and shipped here so no replica re-scans the
//! predicate — drift is caught by each row's own content precondition instead.
//!
//! A resolve that carries a transaction id reads the transaction's own staged
//! writes too. The transaction route uses a `BulkDelete` resolve to find the
//! rows a predicate `UPDATE` or `DELETE` matches, and writes each one by its
//! primary key so its row triggers fire.

use nodedb_physical::physical_plan::{
    DocumentResolveOutcome, ResolvedSumTarget, ReturningSpec, UpdateValue, ValidTimeChange,
};
use nodedb_types::{RlsWriteCheck, SystemTimeScope};

use super::context::{
    ResolveResult, ResolvedDelete, ResolvedPut, affected_payload, delete_mutation, put_mutation,
    resolved_response_payload,
};
use crate::bridge::envelope::ErrorCode;
use crate::data::executor::core_loop::CoreLoop;
use crate::data::executor::doc_format;
use crate::data::executor::handlers::bulk_dml::decode_bulk_filters;
use crate::data::executor::handlers::bulk_dml::update_project::{
    MatchedRows, ProjectUpdateRows, ProjectedUpdateRow,
};
use crate::data::executor::handlers::{returning_rows, rls_write_gate};
use crate::data::executor::task::ExecutionTask;
use crate::engine::document::store::RowIdentity;

/// Borrowed arguments for [`CoreLoop::resolve_bulk_update`].
pub(super) struct ResolveBulkUpdate<'a> {
    pub tid: u64,
    pub collection: &'a str,
    pub filter_bytes: &'a [u8],
    pub updates: &'a [(String, UpdateValue)],
    pub returning: Option<&'a ReturningSpec>,
    pub rls_filters: &'a [u8],
    pub rls_write_check: &'a RlsWriteCheck,
    pub resolved_sum_targets: &'a [ResolvedSumTarget],
    /// Declared `PRIMARY KEY` column of a schemaless collection, `None`
    /// otherwise — see `ProjectUpdateRows::declared_primary_key`.
    pub declared_primary_key: Option<&'a str>,
    /// The scope the predicate matches rows at — see
    /// `DocumentOp::BulkUpdate::system_time`.
    pub system_time: &'a SystemTimeScope,
    /// See `DocumentOp::BulkUpdate::valid_time`.
    pub valid_time: ValidTimeChange,
}

/// Borrowed arguments for [`CoreLoop::resolve_bulk_delete`].
pub(super) struct ResolveBulkDelete<'a> {
    pub tid: u64,
    pub collection: &'a str,
    pub filter_bytes: &'a [u8],
    pub returning: Option<&'a ReturningSpec>,
    pub rls_filters: &'a [u8],
    pub rls_write_check: &'a RlsWriteCheck,
    pub resolved_sum_targets: &'a [ResolvedSumTarget],
    /// The scope the predicate matches rows at — see
    /// `DocumentOp::BulkDelete::system_time`.
    pub system_time: &'a SystemTimeScope,
}

impl CoreLoop {
    /// Resolve a `BulkUpdate` to one row write per matched row.
    pub(super) fn resolve_bulk_update(
        &self,
        task: &ExecutionTask,
        args: ResolveBulkUpdate<'_>,
    ) -> ResolveResult {
        let ResolveBulkUpdate {
            tid,
            collection,
            filter_bytes,
            updates,
            returning,
            rls_filters,
            rls_write_check,
            resolved_sum_targets,
            declared_primary_key,
            system_time,
            valid_time,
        } = args;
        let ctx = self.doc_resolve_ctx(task, tid, collection);
        let config_key = (
            task.request.database_id,
            crate::types::TenantId::new(tid),
            collection.to_string(),
        );
        if let Some(config) = self.doc_configs.get(&config_key) {
            crate::data::executor::handlers::generated::check_generated_readonly(
                updates,
                &config.enforcement.generated_columns,
            )?;
        }

        let filters = decode_bulk_filters(filter_bytes).map_err(ErrorCode::from)?;
        let matched = self.resolve_matched_rows(task, &ctx, collection, &filters, system_time)?;

        // The same projection the live handler runs before it writes anything,
        // so the resolve and the apply agree on each row's post-image.
        let projected = self
            .project_bulk_update_rows(ProjectUpdateRows {
                database_id: ctx.database_id,
                tid,
                collection,
                rows: MatchedRows::Read(matched),
                updates,
                strict_schema: ctx.strict_schema.as_ref(),
                declared_primary_key,
                // Stamped as the live handler stamps it, so a strict
                // bitemporal image takes the bitemporal tuple layout. The
                // apply mints its own system time on write.
                bitemporal_sys_from: ctx.bitemporal.then(|| self.bitemporal_ordinal()),
                valid_time,
            })
            .map_err(ErrorCode::from)?;

        let mut mutations = Vec::with_capacity(projected.len());
        let mut returned_docs: Vec<nodedb_types::Value> = Vec::new();
        for row in projected {
            let ProjectedUpdateRow {
                key: storage_key,
                current_bytes,
                old_doc,
                doc,
                old_post: _,
                post: _,
                updated_bytes: _,
                valid,
            } = row;
            // Gate both pre-image and post-image, matching `gate_bulk_update_rows`.
            let crs = self.crs_context();
            rls_write_gate::admit_row(rls_write_check, &old_doc, tid, collection, &crs)
                .map_err(ErrorCode::from)?;
            rls_write_gate::admit_row(rls_write_check, &doc, tid, collection, &crs)
                .map_err(ErrorCode::from)?;
            let surrogate = storage_key.surrogate();
            let precondition_valid_time =
                self.doc_resolve_valid_time(&ctx, collection, &storage_key)?;
            // Carry the logical user identity, never the hex `StorageKey`:
            // `ResolvedWrite` binds `document_id` into the surrogate catalog
            // on new-row puts, and existing-row mutations must not register
            // the hex storage key as a second primary key (#792).
            let value_bytes = doc_format::encode_to_msgpack(&doc);
            let doc_value = nodedb_types::Value::from(doc);
            let doc_identity =
                RowIdentity::of_row_value(&doc_value, Some(&ctx.identity_column), storage_key);
            mutations.push(put_mutation(
                task.request.database_id,
                ResolvedPut {
                    collection,
                    document_id: doc_identity.as_str(),
                    surrogate,
                    value: value_bytes,
                    precondition: Some(current_bytes),
                    precondition_valid_time,
                    resolved_sum_targets,
                    valid_time: valid,
                },
            )?);
            if returning.is_some() {
                returned_docs.push(doc_value);
            }
        }

        let response_payload = match returning {
            Some(spec) => returning_rows::build_rows_payload(
                spec,
                rls_filters,
                &returned_docs,
                &self.crs_context(),
            )
            .map_err(|e| ErrorCode::Internal {
                detail: format!("RETURNING encode: {e}"),
            })?,
            None => affected_payload(mutations.len()),
        };
        Ok(DocumentResolveOutcome {
            mutations,
            response_payload,
        })
    }

    /// Resolve a `BulkDelete` to one row removal per matched row.
    pub(super) fn resolve_bulk_delete(
        &self,
        task: &ExecutionTask,
        args: ResolveBulkDelete<'_>,
        limit: Option<usize>,
    ) -> ResolveResult {
        let ResolveBulkDelete {
            tid,
            collection,
            filter_bytes,
            returning,
            rls_filters,
            rls_write_check,
            resolved_sum_targets,
            system_time,
        } = args;
        let ctx = self.doc_resolve_ctx(task, tid, collection);
        let filters = decode_bulk_filters(filter_bytes).map_err(ErrorCode::from)?;
        let mut matched =
            self.resolve_matched_rows(task, &ctx, collection, &filters, system_time)?;
        if let Some(max) = limit {
            matched.truncate(max);
        }

        let mut mutations = Vec::with_capacity(matched.len());
        let mut rows: Vec<(RowIdentity, Vec<u8>)> = Vec::new();
        for (key, stored) in matched {
            // `RETURNING` and resolved mutations carry the row's logical
            // identity, never the hex storage key (#792).
            let identity = match &ctx.strict_schema {
                Some(schema) => {
                    crate::data::executor::strict_format::binary_tuple_to_msgpack(&stored, schema)
                        .map(|mp| RowIdentity::of_stored_row(&mp, Some(&ctx.identity_column), key))
                        .unwrap_or_else(|| key.to_identity())
                }
                None => RowIdentity::of_stored_row(&stored, Some(&ctx.identity_column), key),
            };
            rls_write_gate::admit_stored_row(
                rls_write_check,
                rls_write_gate::GatedRow {
                    body: &stored,
                    identity: &identity,
                    strict_schema: ctx.strict_schema.as_ref(),
                    identity_column: &ctx.identity_column,
                },
                tid,
                collection,
                &self.crs_context(),
            )
            .map_err(ErrorCode::from)?;
            let surrogate = key.surrogate();
            let precondition_valid_time = self.doc_resolve_valid_time(&ctx, collection, &key)?;
            let doc_id = identity.as_str();
            mutations.push(delete_mutation(
                task.request.database_id,
                ResolvedDelete {
                    collection,
                    document_id: doc_id,
                    surrogate,
                    precondition: Some(stored.clone()),
                    precondition_valid_time,
                    resolved_sum_targets,
                },
            )?);
            rows.push((identity, stored));
        }

        let borrowed: Vec<(&RowIdentity, &[u8])> = rows
            .iter()
            .map(|(id, body)| (id, body.as_slice()))
            .collect();
        let response_payload = resolved_response_payload(
            returning,
            rls_filters,
            &ctx,
            &borrowed,
            &self.crs_context(),
        )?;
        Ok(DocumentResolveOutcome {
            mutations,
            response_payload,
        })
    }
}
