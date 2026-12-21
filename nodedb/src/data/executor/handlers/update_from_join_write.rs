// SPDX-License-Identifier: BUSL-1.1

//! The `UPDATE ... FROM` write pass: persist each row [`super::update_from_join`]
//! already matched and resolved, under one statement-owned transaction.

use nodedb_physical::physical_plan::{ResolvedSumTarget, ReturningSpec};
use nodedb_types::columnar::StrictSchema;

use crate::bridge::envelope::{Response, WriteSetEntry};
use crate::data::executor::core_loop::CoreLoop;
use crate::data::executor::enforcement::period_lock::PeriodDocEncoding;
use crate::data::executor::enforcement::write_hook;
use crate::data::executor::handlers::point::apply_put::InstalledDocumentRow;
use crate::data::executor::handlers::point::update::prepared::{
    PreparedUpdateRow, PreparedUpdateUndo,
};
use crate::data::executor::handlers::transaction::stage_write::stored_row_identity;
use crate::data::executor::task::ExecutionTask;

use super::update_from_join_types::ResolvedUpdateRow;

/// What the write pass produced, handed back to the caller for response
/// encoding.
pub(in crate::data::executor) struct UpdateFromJoinWriteOutcome {
    pub affected: u64,
    /// One post-apply `Put` redo entry per updated row plus every derived
    /// materialized-sum target write.
    pub write_set: Vec<WriteSetEntry>,
    /// The response payload encoded before the source transaction commits.
    pub payload: Vec<u8>,
}

/// Everything the write pass needs about the statement, gathered once by the
/// caller so this pass never re-derives it.
pub(in crate::data::executor) struct WriteResolvedRowsCtx<'a> {
    pub tid: u64,
    pub target_collection: &'a str,
    pub resolved_sum_targets: &'a [ResolvedSumTarget],
    /// The target collection's strict schema, when it stores Binary Tuples.
    pub strict_schema: Option<&'a StrictSchema>,
    /// The target collection's declared `PRIMARY KEY` column, when it has one.
    pub declared_primary_key: Option<&'a str>,
    pub returning: Option<&'a ReturningSpec>,
    pub rls_filters: &'a [u8],
    /// The system time every new version lands at. The collect pass encoded
    /// the post-images at it.
    pub sys_from: i64,
}

impl CoreLoop {
    /// Publish the complete matched row set and its derived indexes atomically.
    /// An error reverses all statement-owned memory effects and leaves no source rows committed.
    pub(in crate::data::executor) fn write_resolved_update_from_join_rows(
        &mut self,
        task: &ExecutionTask,
        ctx: WriteResolvedRowsCtx<'_>,
        rows: Vec<ResolvedUpdateRow>,
    ) -> Result<UpdateFromJoinWriteOutcome, Response> {
        let WriteResolvedRowsCtx {
            tid,
            target_collection,
            resolved_sum_targets,
            strict_schema,
            declared_primary_key,
            returning,
            rls_filters,
            sys_from,
        } = ctx;
        let database_id = task.request.database_id.as_u64();
        let config_key = (
            crate::types::DatabaseId::new(database_id),
            crate::types::TenantId::new(tid),
            target_collection.to_string(),
        );
        // Each rule reads the judged config: a pinned write judges by its
        // proposer's rules.
        if let Some(config) = self.judged_doc_config(&config_key)
            && let Err(error) = crate::data::executor::enforcement::append_only::check_point_update(
                target_collection,
                &config.enforcement,
            )
        {
            return Err(self.response_error(task, error));
        }
        // Judge both period images before the source transaction begins.
        if let Some(lock) = self
            .judged_doc_config(&config_key)
            .and_then(|config| config.enforcement.period_lock.as_ref())
        {
            for row in &rows {
                for (image, encoding) in [
                    (&row.old_body, PeriodDocEncoding::Stored),
                    (&row.body, PeriodDocEncoding::Installed),
                ] {
                    if let Err(e) = self.check_period_lock_at(
                        database_id,
                        tid,
                        target_collection,
                        image,
                        encoding,
                        lock,
                        resolved_sum_targets,
                    ) {
                        return Err(self.response_error(task, e));
                    }
                }
            }
        }

        // The state and transition rules judge each row's stored image and
        // post-image, before the first row commits, for the same reason.
        let identity_column = self.identity_column(database_id, tid, target_collection);
        for row in &rows {
            if let Err(e) = self.check_stored_update_transitions(
                &config_key,
                target_collection,
                &row.old_body,
                &row.body,
                &task.request.user_roles,
            ) {
                return Err(self.response_error(task, e));
            }
            let identity =
                stored_row_identity(&row.body, strict_schema, declared_primary_key, row.key);
            if let Err(e) = self.check_stored_document_constraints(
                &config_key,
                &row.body,
                strict_schema,
                Some(&identity),
                &identity_column,
            ) {
                return Err(self.response_error(task, e));
            }
        }

        let affected = rows.len() as u64;
        let mut identities = Vec::with_capacity(rows.len());
        let mut images = Vec::with_capacity(rows.len());
        let mut notes = Vec::with_capacity(rows.len());
        for row in &rows {
            identities.push(stored_row_identity(
                &row.body,
                strict_schema,
                declared_primary_key,
                row.key,
            ));
            let image = self
                .capture_stored_document(
                    &config_key,
                    &row.body,
                    crate::bridge::envelope::RowVersion::open(sys_from),
                )
                .map_err(|error| self.response_error(task, error))?;
            let note = self
                .prepare_surrogate_write(task, tid, target_collection, row.key.surrogate().as_u32())
                .map_err(|error| self.response_error(task, error))?;
            images.push(image);
            notes.push(note);
        }
        let payload = match returning {
            Some(spec) => {
                let stored: Vec<_> = identities
                    .iter()
                    .zip(&rows)
                    .map(|(identity, row)| (identity, row.body.as_slice()))
                    .collect();
                super::returning_rows::build_stored_rows_payload(
                    spec,
                    rls_filters,
                    strict_schema,
                    &self.identity_column(database_id, tid, target_collection),
                    &stored,
                    &self.crs_context(),
                )
                .map_err(|error| self.response_error(task, error))?
            }
            None => crate::data::executor::response_codec::encode_affected(affected),
        };
        let txn = self
            .sparse
            .begin_write()
            .map_err(|error| self.response_error(task, error))?;
        let mut undo = PreparedUpdateUndo::default();
        let mut write_set = Vec::with_capacity(rows.len());
        let mut event_images = Vec::with_capacity(rows.len());
        let hook = write_hook::HookCtx {
            target_unique: crate::data::executor::enforcement::unique::UniqueJudge::Unit,
            database_id,
            tid,
            collection: target_collection,
            resolved_targets: resolved_sum_targets,
            deferred_sum_targets: &[],
            wal_lsn: task.wal_lsn(),
        };
        for ((row, image), identity) in rows.iter().zip(images).zip(&identities) {
            let applied = self.apply_prepared_update_row(
                &txn,
                PreparedUpdateRow {
                    row: InstalledDocumentRow {
                        database_id,
                        tid,
                        collection: target_collection,
                        storage_key: row.key,
                        surrogate: row.key.surrogate(),
                        wal_lsn: task.wal_lsn(),
                    },
                    identity: identity.clone(),
                    image,
                    hook: &hook,
                },
                &mut undo,
            );
            match applied {
                Ok(applied) => {
                    write_set.extend(applied.write_set);
                    event_images.push(applied.event);
                }
                Err(error) => {
                    drop(txn);
                    let error = undo.abort(self, database_id, tid, error);
                    return Err(self.response_error(task, error));
                }
            }
        }
        if let Err(error) = undo.check_unique(self, &txn, database_id, tid) {
            drop(txn);
            let error = undo.abort(self, database_id, tid, error);
            return Err(self.response_error(task, error));
        }
        if let Err(error) = txn.commit() {
            let error = crate::Error::Storage {
                engine: "sparse".into(),
                detail: format!("update-from-join commit: {error}"),
            };
            self.fail_journalled(&error);
            let error = undo.abort(self, database_id, tid, error);
            return Err(self.response_error(task, error));
        }
        for note in notes {
            self.publish_surrogate_write(note, sys_from);
        }
        for (identity, event) in identities.into_iter().zip(event_images) {
            self.emit_prepared_put_event(task, target_collection, identity, &event);
        }
        self.checkpoint_coordinator.mark_dirty("sparse", rows.len());
        Ok(UpdateFromJoinWriteOutcome {
            affected,
            write_set,
            payload,
        })
    }
}

#[cfg(test)]
#[path = "update_from_join_write_tests.rs"]
mod tests;
