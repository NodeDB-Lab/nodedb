// SPDX-License-Identifier: BUSL-1.1

//! Validation, overlay staging, and paged output recording for
//! `ClassifyStagedWrite` (`stage_direct == true` vs `false`).

use std::collections::HashSet;

use nodedb_physical::physical_plan::{ReturningSpec, UpdateValue, ValidTimeBounds};
use nodedb_types::columnar::StrictSchema;
use nodedb_types::{
    DatabaseId, RlsWriteCheck, RowIdentity, StorageKey, TenantId, WriteGateDecision,
};

use crate::data::executor::core_loop::CoreLoop;
use crate::data::executor::doc_format;
use crate::data::executor::enforcement::append_only;
use crate::data::executor::enforcement::typeguard::GuardScope;
use crate::data::executor::handlers::generated;
use crate::data::executor::handlers::merge_orchestrated::plan::{MergeInsert, MergeTargetAction};
use crate::data::executor::handlers::returning_rows::{StoredRow, build_stored_rows_payload};
use crate::data::executor::handlers::transaction::stage_write::{
    StagedStatement, stored_row_identity,
};
use crate::data::executor::handlers::update_from_join_types::ResolvedUpdateRow;
use crate::types::TxnId;

use super::cursor::{ClassifyCursor, ClassifyRecorder, classify_spill_path};
use super::direct_buffer::{DirectOverlayBuffer, DirectOverlayOp, apply_direct_op};

const RETURNING_CHUNK_ROWS: usize = 512;

/// Sink context driving direct overlay staging or paged classify output.
pub(super) struct ClassifySink<'a> {
    pub stage_direct: bool,
    pub database_id: u64,
    pub tid: u64,
    pub txn_id: TxnId,
    pub coll_key: (DatabaseId, TenantId, String),
    pub strict_schema: Option<StrictSchema>,
    pub bitemporal: bool,
    pub identity_column: String,
    pub declared_primary_key: Option<&'a str>,
    pub returning: Option<&'a ReturningSpec>,
    pub rls_filters: &'a [u8],
    pub rls_write_check: &'a RlsWriteCheck,
    pub user_roles: &'a [String],
    pub track_unique: bool,
    pub written_surrogates: HashSet<u32>,
    pub direct_affected: u64,
    pub append_only_update_checked: bool,
    pub append_only_delete_checked: bool,
    returning_batch: Vec<(RowIdentity, Vec<u8>)>,
    recorder: ClassifyRecorder,
}

impl<'a> ClassifySink<'a> {
    #[allow(clippy::too_many_arguments)]
    pub(super) fn new(
        core: &CoreLoop,
        txn_id: TxnId,
        stage_id: u64,
        tid: u64,
        database_id: u64,
        collection: &str,
        stage_direct: bool,
        max_part_bytes: usize,
        returning: Option<&'a ReturningSpec>,
        rls_filters: &'a [u8],
        rls_write_check: &'a RlsWriteCheck,
        declared_primary_key: Option<&'a str>,
        user_roles: &'a [String],
    ) -> crate::Result<Self> {
        let coll_key = (
            DatabaseId::new(database_id),
            TenantId::new(tid),
            collection.to_string(),
        );
        let strict_schema = core.resolve_strict_schema(database_id, tid, collection);
        let bitemporal = core.install_is_bitemporal(database_id, tid, collection)?;
        let identity_column = core.identity_column(database_id, tid, collection);
        let track_unique =
            stage_direct && core.unique_config(database_id, tid, collection).is_some();
        let spill_path = classify_spill_path(&core.data_dir, core.core_id, txn_id, stage_id);
        let lease = core.spill_quota.lease(TenantId::new(tid), true);
        Ok(Self {
            stage_direct,
            database_id,
            tid,
            txn_id,
            coll_key,
            strict_schema,
            bitemporal,
            identity_column,
            declared_primary_key,
            returning,
            rls_filters,
            rls_write_check,
            user_roles,
            track_unique,
            written_surrogates: HashSet::new(),
            direct_affected: 0,
            append_only_update_checked: false,
            append_only_delete_checked: false,
            returning_batch: Vec::new(),
            recorder: ClassifyRecorder::new(max_part_bytes, spill_path, lease),
        })
    }

    pub(super) fn cleanup_aborted(self) {
        self.recorder.cleanup_aborted();
    }

    /// Record a classified `UpdateFromJoin` row into the direct overlay or
    /// paged classify cursor.
    pub(super) fn record_update_from_join(
        &mut self,
        core: &mut CoreLoop,
        row: ResolvedUpdateRow,
        valid: ValidTimeBounds,
    ) -> crate::Result<()> {
        if !self.stage_direct {
            return self.record_update_for_expand(
                row.key,
                &row.body,
                &row.old_body,
                row.key.surrogate().as_u32() as u64,
            );
        }
        let op = self.validate_update_from_join_direct(core, row, valid)?;
        self.direct_affected = self.direct_affected.saturating_add(1);
        let overlay = core.txn_overlay_mut(self.txn_id);
        apply_direct_op(overlay, &self.coll_key, op)?;
        self.flush_returning_if_full(core)
    }

    /// Fast-path variant when `core` cannot be borrowed mutably yet (`for_each_target_row`).
    pub(super) fn buffer_update_from_join(
        &mut self,
        core: &CoreLoop,
        row: ResolvedUpdateRow,
        valid: ValidTimeBounds,
        buf: &mut DirectOverlayBuffer,
    ) -> crate::Result<()> {
        let op = self.validate_update_from_join_direct(core, row, valid)?;
        self.direct_affected = self.direct_affected.saturating_add(1);
        buf.push(op)?;
        self.flush_returning_if_full(core)
    }

    fn validate_update_from_join_direct(
        &mut self,
        core: &CoreLoop,
        row: ResolvedUpdateRow,
        valid: ValidTimeBounds,
    ) -> crate::Result<DirectOverlayOp> {
        let collection = self.coll_key.2.clone();
        self.check_append_only_update(core, &collection)?;
        let identity =
            self.validate_stored_put(core, &collection, row.key, &row.old_body, &row.body)?;
        Ok(DirectOverlayOp::Put {
            surrogate: row.key.surrogate().as_u32(),
            identity,
            body: row.body,
            valid,
        })
    }

    fn validate_stored_put(
        &mut self,
        core: &CoreLoop,
        collection: &str,
        key: StorageKey,
        old_stored: &[u8],
        new_stored: &[u8],
    ) -> crate::Result<RowIdentity> {
        core.check_stored_update_transitions(
            &self.coll_key,
            collection,
            old_stored,
            new_stored,
            self.user_roles,
        )
        .map_err(crate::Error::DataPlane)?;
        let identity = stored_row_identity(
            new_stored,
            self.strict_schema.as_ref(),
            self.declared_primary_key,
            key,
        );
        core.stage_check_row_image(
            self.database_id,
            self.tid,
            collection,
            &identity,
            new_stored,
        )?;
        core.stage_check_doc_constraints(
            new_stored,
            &identity,
            self.database_id,
            self.tid,
            collection,
        )?;
        core.stage_admit_write(
            self.rls_write_check,
            new_stored,
            &identity,
            self.database_id,
            self.tid,
            collection,
        )?;
        let surrogate = key.surrogate().as_u32();
        if self.track_unique {
            self.written_surrogates.insert(surrogate);
        }
        if self.returning.is_some() {
            self.returning_batch
                .push((identity.clone(), new_stored.to_vec()));
        }
        Ok(identity)
    }

    /// Record a classified `UpdateFromJoin` row in expand mode without
    /// borrowing `CoreLoop`.
    pub(super) fn record_update_for_expand(
        &mut self,
        key: StorageKey,
        body: &[u8],
        old_body: &[u8],
        ordinal: u64,
    ) -> crate::Result<()> {
        let schema_ref = self.strict_schema.as_ref();
        let typed_body = |bytes: &[u8], context: &str| {
            doc_format::decode_typed_document_or_binary_tuple(bytes, schema_ref, context)
                .and_then(|doc| doc_format::encode_typed_resolved_body(&doc))
        };
        let msg_body = typed_body(body, "UPDATE ... FROM post-image")?;
        let msg_old = typed_body(old_body, "UPDATE ... FROM pre-image")?;
        self.recorder.push_update(
            &key.to_string(),
            key.surrogate().as_u32(),
            &msg_body,
            &msg_old,
            ordinal,
        )
    }

    /// Record a classified `MERGE` target action in expand mode without
    /// borrowing `CoreLoop`.
    pub(super) fn record_merge_target_expand(
        &mut self,
        action: MergeTargetAction,
    ) -> crate::Result<()> {
        match action {
            MergeTargetAction::Update(u) => self.recorder.push_update(
                &u.key.to_string(),
                u.key.surrogate().as_u32(),
                &u.body,
                &u.old_body,
                u.ordinal,
            ),
            MergeTargetAction::Delete(d) => self.recorder.push_delete(
                &d.key.to_string(),
                d.key.surrogate().as_u32(),
                &d.body,
                d.ordinal,
            ),
        }
    }

    pub(super) fn record_merge_target(
        &mut self,
        core: &mut CoreLoop,
        action: MergeTargetAction,
        raw_old_stored: &[u8],
    ) -> crate::Result<()> {
        if !self.stage_direct {
            return self.record_merge_target_expand(action);
        }
        let op = self.validate_merge_target_direct(core, action, raw_old_stored)?;
        self.direct_affected = self.direct_affected.saturating_add(1);
        let overlay = core.txn_overlay_mut(self.txn_id);
        apply_direct_op(overlay, &self.coll_key, op)?;
        self.flush_returning_if_full(core)
    }

    pub(super) fn buffer_merge_target(
        &mut self,
        core: &CoreLoop,
        action: MergeTargetAction,
        raw_old_stored: &[u8],
        buf: &mut DirectOverlayBuffer,
    ) -> crate::Result<()> {
        let op = self.validate_merge_target_direct(core, action, raw_old_stored)?;
        self.direct_affected = self.direct_affected.saturating_add(1);
        buf.push(op)?;
        self.flush_returning_if_full(core)
    }

    fn validate_merge_target_direct(
        &mut self,
        core: &CoreLoop,
        action: MergeTargetAction,
        raw_old_stored: &[u8],
    ) -> crate::Result<DirectOverlayOp> {
        let collection = self.coll_key.2.clone();
        match action {
            MergeTargetAction::Update(u) => {
                self.check_append_only_update(core, &collection)?;
                let valid = core.resolve_target_valid(
                    self.bitemporal,
                    self.database_id,
                    self.tid,
                    self.txn_id,
                    &collection,
                    u.key,
                )?;
                let stored_body = core.stage_encode_put_body_with_guards(
                    self.database_id,
                    self.tid,
                    &collection,
                    u.key.surrogate(),
                    &u.body,
                    valid,
                    GuardScope::Assigned(&u.assigned),
                )?;
                let identity = self.validate_stored_put(
                    core,
                    &collection,
                    u.key,
                    raw_old_stored,
                    &stored_body,
                )?;
                Ok(DirectOverlayOp::Put {
                    surrogate: u.key.surrogate().as_u32(),
                    identity,
                    body: stored_body,
                    valid,
                })
            }
            MergeTargetAction::Delete(d) => {
                self.check_append_only_delete(core, &collection)?;
                let identity = stored_row_identity(
                    raw_old_stored,
                    self.strict_schema.as_ref(),
                    self.declared_primary_key,
                    d.key,
                );
                core.stage_admit_write(
                    self.rls_write_check,
                    raw_old_stored,
                    &identity,
                    self.database_id,
                    self.tid,
                    &collection,
                )?;
                let surrogate = d.key.surrogate().as_u32();
                if self.track_unique {
                    self.written_surrogates.insert(surrogate);
                }
                if self.returning.is_some() {
                    self.returning_batch
                        .push((identity.clone(), raw_old_stored.to_vec()));
                }
                Ok(DirectOverlayOp::Tombstone {
                    surrogate,
                    identity,
                })
            }
        }
    }

    pub(super) fn record_merge_insert(&mut self, ins: MergeInsert) -> crate::Result<()> {
        self.recorder
            .push_insert(&ins.join_key, &ins.body, ins.ordinal)
    }

    fn check_append_only_update(&mut self, core: &CoreLoop, collection: &str) -> crate::Result<()> {
        if self.append_only_update_checked {
            return Ok(());
        }
        if let Some(cfg) = core.judged_doc_config(&self.coll_key) {
            append_only::check_point_update(collection, &cfg.enforcement)
                .map_err(crate::Error::DataPlane)?;
        }
        self.append_only_update_checked = true;
        Ok(())
    }

    fn check_append_only_delete(&mut self, core: &CoreLoop, collection: &str) -> crate::Result<()> {
        if self.append_only_delete_checked {
            return Ok(());
        }
        if let Some(cfg) = core.judged_doc_config(&self.coll_key) {
            append_only::check_point_delete(collection, &cfg.enforcement)
                .map_err(crate::Error::DataPlane)?;
        }
        self.append_only_delete_checked = true;
        Ok(())
    }

    fn flush_returning_if_full(&mut self, core: &CoreLoop) -> crate::Result<()> {
        if self.returning_batch.len() >= RETURNING_CHUNK_ROWS {
            self.flush_returning(core)?;
        }
        Ok(())
    }

    fn flush_returning(&mut self, core: &CoreLoop) -> crate::Result<()> {
        let Some(spec) = self.returning else {
            return Ok(());
        };
        if self.returning_batch.is_empty() {
            return Ok(());
        }
        let rows: Vec<StoredRow<'_>> = self
            .returning_batch
            .iter()
            .map(|(id, body)| (id, body.as_slice()))
            .collect();
        let payload = build_stored_rows_payload(
            spec,
            self.rls_filters,
            self.strict_schema.as_ref(),
            &self.identity_column,
            &rows,
            &core.crs_context(),
        )?;
        self.returning_batch.clear();
        self.recorder.push_direct_returning(&payload)
    }

    pub(super) fn finish(
        mut self,
        core: &CoreLoop,
        now: i64,
    ) -> crate::Result<(
        nodedb_physical::physical_plan::StagedClassifyPage,
        Option<ClassifyCursor>,
    )> {
        if self.stage_direct
            && self.track_unique
            && !self.written_surrogates.is_empty()
            && let Err(e) = core.stage_overlay_unique_post_state(
                &StagedStatement {
                    database_id: self.database_id,
                    tid: self.tid,
                    txn_id: self.txn_id,
                    coll_key: &self.coll_key,
                },
                &self.written_surrogates,
            )
        {
            self.recorder.cleanup_aborted();
            return Err(e);
        }
        if let Err(e) = self.flush_returning(core) {
            self.recorder.cleanup_aborted();
            return Err(e);
        }
        self.recorder.finish(self.direct_affected, now)
    }
}

/// Pre-flight checks shared by `stage_direct == true` `UpdateFromJoin` and `Merge`.
pub(super) fn preflight_stage_direct(
    core: &CoreLoop,
    coll_key: &(DatabaseId, TenantId, String),
    rls_write_check: &RlsWriteCheck,
    update_lists: &[&[(String, UpdateValue)]],
) -> crate::Result<()> {
    if matches!(
        rls_write_check.decision(),
        WriteGateDecision::DenyNotInjected
    ) {
        return Err(crate::Error::Internal {
            detail: format!(
                "write plan for '{}' reached DP ClassifyStagedWrite before RLS injection",
                coll_key.2
            ),
        });
    }
    if let Some(config) = core.judged_doc_config(coll_key) {
        for updates in update_lists {
            generated::check_generated_readonly(updates, &config.enforcement.generated_columns)
                .map_err(crate::Error::DataPlane)?;
        }
    }
    Ok(())
}
