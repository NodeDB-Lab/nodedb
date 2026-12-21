// SPDX-License-Identifier: BUSL-1.1

//! The PointUpdate statement itself: read the row, decide, write, answer.
//!
//! Holds only the sequencing — read the current row, decide what the update
//! makes it, gate the write policy on that decision, persist, then re-index,
//! emit, and project. The two halves it delegates to are the ones with their
//! own rules: `post_image` computes bytes and may not touch storage, `persist`
//! touches storage and may not reinterpret bytes. Keeping the order here, in
//! one readable pass, is what makes the "nothing is written before the policy
//! gate" property checkable at a glance.

use tracing::debug;

use crate::bridge::envelope::{ErrorCode, Response};
use crate::data::executor::core_loop::CoreLoop;
use crate::data::executor::core_loop::valid_time::ValidTimeRow;
use crate::data::executor::enforcement::period_lock::PeriodDocEncoding;
use crate::data::executor::handlers::rls_write_gate;
use crate::data::executor::task::ExecutionTask;
use crate::engine::document::store::{RowIdentity, StorageKey};
use nodedb_physical::physical_plan::{
    ResolvedSumTarget, ReturningSpec, StorageMode, UpdateValue, ValidTimeChange,
};
use nodedb_types::Surrogate;

use super::persist::PointUpdatePersist;
use super::post_image::PointUpdateImage;

/// Parameters for `execute_point_update`.
pub(in crate::data::executor) struct PointUpdateParams<'a> {
    pub tid: u64,
    pub collection: &'a str,
    pub document_id: &'a str,
    /// `None` when the key is unbound in this database: the update matches
    /// no row.
    pub surrogate: Option<Surrogate>,
    pub updates: &'a [(String, UpdateValue)],
    pub returning: Option<&'a ReturningSpec>,
    /// Compiled RLS read policy gating the `RETURNING` rows. Empty = no policy.
    pub rls_filters: &'a [u8],
    /// Compiled RLS write policy gating the PERSIST, decided against the
    /// post-update image. A separate slot from `rls_filters`: that one bounds
    /// what may be shown back, this one bounds what may be written.
    pub rls_write_check: &'a nodedb_types::RlsWriteCheck,
    /// Join-key VALUE → target row surrogate for every materialized-sum target
    /// this update may touch — both sides of a join-key change. Resolved on the
    /// Control Plane at plan time.
    pub resolved_sum_targets: &'a [ResolvedSumTarget],
    /// Declared `PRIMARY KEY` column of a schemaless collection, `None`
    /// otherwise — see `PointUpdateImage::declared_primary_key`.
    pub declared_primary_key: Option<&'a str>,
    /// The valid-time change of the SET clause. The new version keeps the
    /// current version's interval except for the bounds this names.
    pub valid_time: ValidTimeChange,
}

impl CoreLoop {
    pub(in crate::data::executor) fn execute_point_update(
        &mut self,
        task: &ExecutionTask,
        params: PointUpdateParams<'_>,
    ) -> Response {
        let PointUpdateParams {
            tid,
            collection,
            document_id,
            surrogate,
            updates,
            returning,
            rls_filters,
            rls_write_check,
            resolved_sum_targets,
            declared_primary_key,
            valid_time,
        } = params;
        // A key unbound in this database names no row here.
        let Some(surrogate) = surrogate else {
            return self.point_dml_matched_nothing(task, returning, rls_filters);
        };
        let storage_key = StorageKey::for_surrogate(surrogate);
        let document_identity = RowIdentity::from_user_key(document_id);
        debug!(
            core = self.core_id,
            %collection,
            %document_id,
            fields = updates.len(),
            has_returning = returning.is_some(),
            "point update"
        );

        let config_key = (
            task.request.database_id,
            crate::types::TenantId::new(tid),
            collection.to_string(),
        );
        // `Some` exactly when the collection stores Binary Tuples. Held (not
        // just a bool) because the RETURNING projection below has to decode the
        // re-encoded post-image, and the MessagePack decoder accepts a Binary
        // Tuple without erroring — it would return a document with none of the
        // row's real columns rather than fail.
        let strict_schema = self
            .doc_configs
            .get(&config_key)
            .and_then(|c| match &c.storage_mode {
                StorageMode::Strict { schema } => Some(schema.clone()),
                StorageMode::Schemaless => None,
            });
        let is_strict = strict_schema.is_some();

        // Reject direct updates to generated columns. Each rule reads the
        // judged config: a pinned write judges by its proposer's rules.
        if let Some(config) = self.judged_doc_config(&config_key)
            && let Err(e) = crate::data::executor::handlers::generated::check_generated_readonly(
                updates,
                &config.enforcement.generated_columns,
            )
        {
            return self.response_error(task, e);
        }

        // Refuse the statement outright on a collection that declared its rows
        // immutable. A hash-chained collection is refused here for the reason
        // its links exist: `VERIFY_HASH_CHAIN` reports a rewritten row as a
        // break, so an admitted update reads as tampering.
        if let Some(config) = self.judged_doc_config(&config_key)
            && let Err(e) = crate::data::executor::enforcement::append_only::check_point_update(
                collection,
                &config.enforcement,
            )
        {
            return self.response_error(task, e);
        }

        let bitemporal = self.is_bitemporal(task.request.database_id.as_u64(), tid, collection);
        let database_id = task.request.database_id.as_u64();
        // The ordinal the apply stamps the row's new version with. A
        // `bitemporal=true` strict tuple carries it in its temporal columns.
        let sys_from_for_encode =
            match self.row_version_ordinal(database_id, tid, collection, &storage_key) {
                Ok(ordinal) => ordinal,
                Err(e) => return self.response_error(task, ErrorCode::from(e)),
            };
        match self.current_row_body(database_id, tid, collection, &storage_key) {
            Ok(Some(current_bytes)) => {
                // A period lock gates both images of an update: the PRE-image,
                // because a closed period must reject any edit to a row it
                // already holds, and the POST-image, because the update may
                // itself assign the period column into a closed period. Put
                // and delete each check the one image they have; update has
                // both, and skipping either admits a write put and delete
                // both refuse.
                if let Some(config) = self.judged_doc_config(&config_key)
                    && let Some(ref pl) = config.enforcement.period_lock
                    && let Err(e) = self.check_period_lock_at(
                        database_id,
                        tid,
                        collection,
                        &current_bytes,
                        PeriodDocEncoding::Stored,
                        pl,
                        resolved_sum_targets,
                    )
                {
                    return self.response_error(task, e);
                }

                // The new version keeps the stored version's interval except
                // for the bounds the SET clause names.
                let valid = match self.resolve_valid_time(
                    ValidTimeRow {
                        database_id,
                        tid,
                        collection,
                        key: &storage_key,
                    },
                    bitemporal,
                    valid_time,
                ) {
                    Ok(valid) => valid,
                    Err(e) => return self.response_error(task, ErrorCode::from(e)),
                };

                let updated_bytes = match self.build_point_update_image(PointUpdateImage {
                    config_key: &config_key,
                    current_bytes: &current_bytes,
                    updates,
                    is_strict,
                    bitemporal,
                    sys_from: sys_from_for_encode,
                    valid,
                    declared_primary_key,
                }) {
                    Ok(bytes) => bytes,
                    Err(e) => return self.response_error(task, e),
                };

                // The POST-image half of the period-lock check: refuses an
                // update that assigns the period column into a closed period,
                // even when the pre-image lived in an open one.
                if let Some(config) = self.judged_doc_config(&config_key)
                    && let Some(ref pl) = config.enforcement.period_lock
                    && let Err(e) = self.check_period_lock_at(
                        database_id,
                        tid,
                        collection,
                        &updated_bytes,
                        PeriodDocEncoding::Installed,
                        pl,
                        resolved_sum_targets,
                    )
                {
                    return self.response_error(task, e);
                }

                // State and transition constraints judge the change from the
                // stored row to the post-image, as they do for a put.
                if let Err(e) = self.check_stored_update_transitions(
                    &config_key,
                    collection,
                    &current_bytes,
                    &updated_bytes,
                    &task.request.user_roles,
                ) {
                    return self.response_error(task, e);
                }

                // Table-level CHECK constraints judge the actual merged + coerced
                // post-image (after generated columns and before any write).
                let identity_column = self.identity_column(database_id, tid, collection);
                if let Err(e) = self.check_stored_document_constraints(
                    &config_key,
                    &updated_bytes,
                    strict_schema.as_ref(),
                    Some(&document_identity),
                    &identity_column,
                ) {
                    return self.response_error(task, e);
                }

                // Gate the pre-image first so a caller cannot take over
                // another owner's row by rewriting the policy column.
                if let Err(e) = rls_write_gate::admit_stored_row(
                    rls_write_check,
                    rls_write_gate::GatedRow {
                        body: &current_bytes,
                        identity: &document_identity,
                        strict_schema: strict_schema.as_ref(),
                        identity_column: &identity_column,
                    },
                    tid,
                    collection,
                    &self.crs_context(),
                ) {
                    return self.response_error(task, e);
                }
                // Gate the persist on the collection's write policy, decided
                // against the post-update image the row will actually hold.
                // Placed after the generated columns are recomputed — a policy
                // may reference one — and before any store or index is touched,
                // so a rejected row leaves nothing behind.
                if let Err(e) = rls_write_gate::admit_stored_row(
                    rls_write_check,
                    rls_write_gate::GatedRow {
                        body: &updated_bytes,
                        identity: &document_identity,
                        strict_schema: strict_schema.as_ref(),
                        identity_column: &identity_column,
                    },
                    tid,
                    collection,
                    &self.crs_context(),
                ) {
                    return self.response_error(task, e);
                }

                let image = match self.capture_stored_document(
                    &config_key,
                    &updated_bytes,
                    crate::bridge::envelope::RowVersion {
                        sys_from: sys_from_for_encode,
                        valid_from_ms: valid.from_ms,
                        valid_until_ms: valid.until_ms,
                    },
                ) {
                    Ok(image) => image,
                    Err(error) => return self.response_error(task, error),
                };
                let prepared_note =
                    match self.prepare_surrogate_write(task, tid, collection, surrogate.as_u32()) {
                        Ok(note) => note,
                        Err(error) => return self.response_error(task, error),
                    };
                let prepared_response = match returning {
                    Some(spec) => self.prepare_stored_returning_response(
                        task,
                        spec,
                        rls_filters,
                        strict_schema.as_ref(),
                        &identity_column,
                        &[(&document_identity, updated_bytes.as_slice())],
                    ),
                    None => Ok(self.response_affected(task, 1)),
                };
                let mut response = match prepared_response {
                    Ok(response) => response,
                    Err(error) => return self.response_error(task, error),
                };
                let (write_set, event) = match self.persist_point_update(PointUpdatePersist {
                    database_id,
                    tid,
                    collection,
                    storage_key,
                    identity: document_identity.clone(),
                    image,
                    wal_lsn: task.wal_lsn(),
                    resolved_sum_targets,
                }) {
                    Ok(write_set) => write_set,
                    Err(error) => return self.response_error(task, error),
                };
                response.write_set = write_set;
                self.publish_surrogate_write(prepared_note, sys_from_for_encode);
                self.checkpoint_coordinator.mark_dirty("sparse", 1);
                self.emit_prepared_put_event(task, collection, document_identity, &event);
                response.watermark_lsn = self.watermark;
                response
            }
            Ok(None) => self.point_dml_matched_nothing(task, returning, rls_filters),
            Err(e) => self.response_error(task, e),
        }
    }
}

#[cfg(test)]
#[path = "exec_tests.rs"]
mod tests;
