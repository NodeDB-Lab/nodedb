// SPDX-License-Identifier: BUSL-1.1

//! The upsert handler entry point: probe for an existing row and dispatch to
//! the overwrite branch ([`overwrite`]) or the insert branch ([`insert`]).
//!
//! Works for schemaless and strict collections. All internal transport
//! uses nodedb_types::Value + zerompk (msgpack). No JSON roundtrips.

use tracing::debug;

use crate::bridge::envelope::{ErrorCode, Response};
use crate::data::executor::core_loop::CoreLoop;
use crate::data::executor::enforcement::write_hook::HookCtx;
use crate::data::executor::task::ExecutionTask;
use nodedb_physical::physical_plan::{ResolvedSumTarget, UpsertValidTime};
use nodedb_types::Surrogate;

use super::insert::InsertCtx;
use super::overwrite::OverwriteCtx;

/// Parameters for `execute_upsert`.
pub(in crate::data::executor) struct UpsertParams<'a> {
    pub tid: u64,
    pub collection: &'a str,
    pub document_id: &'a str,
    pub surrogate: Surrogate,
    pub value: &'a [u8],
    pub on_conflict_updates: &'a [(String, nodedb_physical::physical_plan::UpdateValue)],
    /// Compiled RLS write policy gating the PERSIST, decided against whichever
    /// body this call actually stores — the merged row on the conflict branch,
    /// the incoming body on the insert branch.
    pub rls_write_check: &'a nodedb_types::RlsWriteCheck,
    /// When `Some`, project the STORED post-image per spec: the merged row on
    /// the conflict branch, the inserted row otherwise. Never the submitted
    /// body — on a conflict the caller's values are only part of the result.
    pub returning: Option<&'a nodedb_physical::physical_plan::ReturningSpec>,
    /// Compiled read policy bounding which of those rows may be shown back.
    pub rls_filters: &'a [u8],
    /// Join-key VALUE → target row surrogate for every materialized-sum target
    /// this upsert may touch, resolved on the Control Plane at plan time.
    pub resolved_sum_targets: &'a [ResolvedSumTarget],
    /// The interval the row names and the change `DO UPDATE SET` makes.
    pub valid_time: UpsertValidTime,
}

impl CoreLoop {
    /// Upsert: insert if absent, merge fields if present.
    ///
    /// If a document with `document_id` exists, merges `value` fields into the
    /// existing document (preserving fields not in `value`). If it doesn't exist,
    /// inserts as a new document (identical to PointPut).
    ///
    /// `value` is msgpack-encoded (zerompk). Strict collections decode binary
    /// tuples for existing docs, merge, and re-encode via `apply_point_put`.
    pub(in crate::data::executor) fn execute_upsert(
        &mut self,
        task: &ExecutionTask,
        params: UpsertParams<'_>,
    ) -> Response {
        let UpsertParams {
            tid,
            collection,
            document_id,
            surrogate,
            value,
            on_conflict_updates,
            rls_write_check,
            returning,
            rls_filters,
            resolved_sum_targets,
            valid_time,
        } = params;
        if let Some(refusal) = crate::data::executor::handlers::unbound_surrogate::refuse_unbound(
            "document", collection, surrogate,
        ) {
            return self.response_error(task, refusal);
        }
        debug!(
            core = self.core_id,
            %collection,
            %document_id,
            has_on_conflict = !on_conflict_updates.is_empty(),
            "upsert"
        );

        let database_id = task.request.database_id.as_u64();
        let hook_ctx = HookCtx {
            database_id,
            tid,
            collection,
            resolved_targets: resolved_sum_targets,
            deferred_sum_targets: &[],
            wal_lsn: task.wal_lsn(),
            target_unique: crate::data::executor::enforcement::unique::UniqueJudge::Unit,
        };

        // Detect strict storage mode for this collection.
        let config_key = (
            task.request.database_id,
            crate::types::TenantId::new(tid),
            collection.to_string(),
        );
        let strict_schema = self.doc_configs.get(&config_key).and_then(|config| {
            if let nodedb_physical::physical_plan::StorageMode::Strict { ref schema } =
                config.storage_mode
            {
                Some(schema.clone())
            } else {
                None
            }
        });

        let key = nodedb_types::StorageKey::for_surrogate(surrogate);
        // Whether the row already exists, at its current version.
        let existing = self.current_row_body(database_id, tid, collection, &key);

        match existing {
            Ok(Some(current_bytes)) => self.execute_upsert_overwrite(
                task,
                OverwriteCtx {
                    tid,
                    collection,
                    document_id,
                    surrogate,
                    value,
                    on_conflict_updates,
                    rls_write_check,
                    returning,
                    rls_filters,
                    database_id,
                    hook_ctx: &hook_ctx,
                    strict_schema: strict_schema.as_ref(),
                    current_bytes,
                    valid_time,
                },
            ),
            Ok(None) => self.execute_upsert_insert(
                task,
                InsertCtx {
                    tid,
                    collection,
                    document_id,
                    surrogate,
                    value,
                    rls_write_check,
                    returning,
                    rls_filters,
                    database_id,
                    hook_ctx: &hook_ctx,
                    strict_schema: strict_schema.as_ref(),
                    valid_time: valid_time.on_insert(),
                },
            ),
            Err(e) => self.response_error(task, ErrorCode::from(e)),
        }
    }
}

#[cfg(test)]
#[path = "dispatch_tests.rs"]
mod tests;
