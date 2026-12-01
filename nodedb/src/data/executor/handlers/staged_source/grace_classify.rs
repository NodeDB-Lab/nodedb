// SPDX-License-Identifier: BUSL-1.1

//! `MetaOp::ClassifyStagedWrite` entry point, paged cursor serving, and temp
//! spill cleanup.

use nodedb_physical::physical_plan::document::merge_types::MergeActionOp;
use nodedb_physical::physical_plan::{DocumentOp, StagedClassifyPage};
use nodedb_types::TenantId;

use crate::bridge::envelope::{ErrorCode, Response};
use crate::bridge::scan_filter::ScanFilter;
use crate::data::executor::core_loop::CoreLoop;
use crate::data::executor::handlers::spill::SpillLease;
use crate::data::executor::handlers::spill::cleanup::{SpillKind, remove_spill_dir};
use crate::data::executor::handlers::write_match_cut::write_match_cut;
use crate::data::executor::task::ExecutionTask;
use crate::types::TxnId;

use super::fast_classify::{StagedMergeCtx, StagedUfCtx};
use super::stage_direct::preflight_stage_direct;
use super::store::{FinishedSource, source_spill_dir};
use super::target_stream::target_spill_dir;

pub(in crate::data::executor) struct ClassifyWriteInput<'a> {
    pub txn_id: TxnId,
    pub stage_id: u64,
    pub op: &'a DocumentOp,
    pub part: u32,
    pub max_part_bytes: u64,
    pub stage_direct: bool,
}

/// Drop guard removing temporary source/target spill dirs created for `stage_id`.
struct StageSpillGuard {
    src_dir: std::path::PathBuf,
    tgt_dir: std::path::PathBuf,
    src_lease: Option<SpillLease>,
    tgt_lease: SpillLease,
}

impl Drop for StageSpillGuard {
    fn drop(&mut self) {
        let _ = remove_spill_dir(SpillKind::Txn, &self.src_dir);
        let _ = remove_spill_dir(SpillKind::Txn, &self.tgt_dir);
        if let Some(lease) = &mut self.src_lease {
            lease.release_all();
        }
        self.tgt_lease.release_all();
    }
}

impl CoreLoop {
    fn encode_classify_page(&self, task: &ExecutionTask, page: &StagedClassifyPage) -> Response {
        match zerompk::to_msgpack_vec(page) {
            Ok(payload) => self.response_with_payload(task, payload),
            Err(e) => self.response_error(
                task,
                ErrorCode::Internal {
                    detail: format!("encode StagedClassifyPage: {e}"),
                },
            ),
        }
    }

    /// Handle `MetaOp::ClassifyStagedWrite`: classify a previously staged
    /// source relation against the target collection and return one
    /// [`StagedClassifyPage`].
    pub(in crate::data::executor) fn execute_classify_staged_write(
        &mut self,
        task: &ExecutionTask,
        tid: u64,
        input: ClassifyWriteInput<'_>,
    ) -> Response {
        let now = self.hlc.next_ordinal();
        self.touch_overlay(input.txn_id);

        if input.part > 0 {
            return self.serve_classify_cursor_page(
                task,
                input.txn_id,
                input.stage_id,
                input.part,
                now,
            );
        }

        if let Some(old) = self
            .classify_cursors
            .remove(&(input.txn_id, input.stage_id))
        {
            let _ = old.remove_spill_file();
        }

        let src_dir = source_spill_dir(&self.data_dir, self.core_id, input.txn_id, input.stage_id);
        let tgt_dir = target_spill_dir(&self.data_dir, self.core_id, input.txn_id, input.stage_id);
        let mut cleanup_guard = StageSpillGuard {
            src_dir,
            tgt_dir: tgt_dir.clone(),
            src_lease: None,
            tgt_lease: self.spill_quota.lease(TenantId::new(tid), true),
        };

        let mut finished = match self.staged_sources.remove(&(input.txn_id, input.stage_id)) {
            Some(s) => match s.finish() {
                Ok(f) => Some(f),
                Err(e) => return self.response_error(task, ErrorCode::from(e)),
            },
            None => None,
        };
        cleanup_guard.src_lease = finished.as_mut().and_then(FinishedSource::take_lease);

        let max_part_bytes = usize::try_from(input.max_part_bytes).unwrap_or(usize::MAX);
        let res = match input.op {
            DocumentOp::UpdateFromJoin {
                target_collection,
                source_alias,
                target_join_col,
                updates,
                target_filters,
                returning,
                rls_filters,
                rls_write_check,
                declared_primary_key,
                target_system_time,
                ..
            } => {
                let target_cut = match write_match_cut(target_system_time, "UPDATE ... FROM") {
                    Ok(cut) => cut,
                    Err(e) => return self.response_error(task, e),
                };
                let coll_key = (
                    task.request.database_id,
                    TenantId::new(tid),
                    target_collection.to_string(),
                );
                if input.stage_direct
                    && let Err(e) =
                        preflight_stage_direct(self, &coll_key, rls_write_check, &[updates])
                {
                    return self.response_error(task, ErrorCode::from(e));
                }
                let filters: Vec<ScanFilter> = if target_filters.is_empty() {
                    Vec::new()
                } else {
                    match zerompk::from_msgpack(target_filters) {
                        Ok(f) => f,
                        Err(e) => {
                            return self.response_error(
                                task,
                                ErrorCode::Internal {
                                    detail: format!("deserialize target_filters: {e}"),
                                },
                            );
                        }
                    }
                };
                self.classify_staged_update_from_join(
                    task,
                    tid,
                    input.txn_id,
                    input.stage_id,
                    input.stage_direct,
                    max_part_bytes,
                    finished,
                    &tgt_dir,
                    &mut cleanup_guard.tgt_lease,
                    StagedUfCtx {
                        target_collection: target_collection.as_str(),
                        source_alias,
                        target_join_col,
                        updates,
                        filters: &filters,
                        returning: returning.as_ref(),
                        rls_filters,
                        rls_write_check,
                        declared_primary_key: declared_primary_key.as_deref(),
                        target_cut,
                    },
                    now,
                )
            }
            DocumentOp::Merge {
                target_collection,
                source,
                source_alias,
                target_join_col,
                source_join_col,
                clauses,
                returning,
                rls_filters,
                rls_write_check,
                declared_primary_key,
                target_system_time,
                ..
            } => {
                let target_cut = match write_match_cut(target_system_time, "MERGE") {
                    Ok(cut) => cut,
                    Err(e) => return self.response_error(task, e),
                };
                let coll_key = (
                    task.request.database_id,
                    TenantId::new(tid),
                    target_collection.to_string(),
                );
                if input.stage_direct {
                    let update_slices: Vec<
                        &[(String, nodedb_physical::physical_plan::UpdateValue)],
                    > = clauses
                        .iter()
                        .filter_map(|c| match &c.action {
                            MergeActionOp::Update { updates } => Some(updates.as_slice()),
                            _ => None,
                        })
                        .collect();
                    if let Err(e) =
                        preflight_stage_direct(self, &coll_key, rls_write_check, &update_slices)
                    {
                        return self.response_error(task, ErrorCode::from(e));
                    }
                }
                self.classify_staged_merge(
                    task,
                    tid,
                    input.txn_id,
                    input.stage_id,
                    input.stage_direct,
                    max_part_bytes,
                    finished,
                    &tgt_dir,
                    &mut cleanup_guard.tgt_lease,
                    StagedMergeCtx {
                        target_collection: target_collection.as_str(),
                        source_label: source.label().to_string(),
                        source_alias,
                        target_join_col,
                        source_join_col,
                        clauses,
                        returning: returning.as_ref(),
                        rls_filters,
                        rls_write_check,
                        declared_primary_key: declared_primary_key.as_deref(),
                        target_cut,
                    },
                    now,
                )
            }
            _ => {
                return self.response_error(
                    task,
                    ErrorCode::Internal {
                        detail: "ClassifyStagedWrite expects DocumentOp::UpdateFromJoin or Merge"
                            .into(),
                    },
                );
            }
        };

        let (page, cursor_opt) = match res {
            Ok(out) => out,
            Err(e) => return self.response_error(task, ErrorCode::from(e)),
        };
        if let Some(cursor) = cursor_opt {
            self.classify_cursors
                .insert((input.txn_id, input.stage_id), cursor);
        }
        self.encode_classify_page(task, &page)
    }

    fn serve_classify_cursor_page(
        &mut self,
        task: &ExecutionTask,
        txn_id: TxnId,
        stage_id: u64,
        part: u32,
        now: i64,
    ) -> Response {
        let Some(mut cursor) = self.classify_cursors.remove(&(txn_id, stage_id)) else {
            return self.response_error(
                task,
                ErrorCode::Internal {
                    detail: format!(
                        "ClassifyStagedWrite cursor missing for ({txn_id}, stage {stage_id}, part {part})"
                    ),
                },
            );
        };
        let (page, done) = match cursor.next_page(part, now) {
            Ok(res) => res,
            Err(e) => {
                let _ = cursor.remove_spill_file();
                return self.response_error(task, ErrorCode::from(e));
            }
        };
        if done {
            if let Err(e) = cursor.remove_spill_file() {
                return self.response_error(task, ErrorCode::from(e));
            }
        } else {
            self.classify_cursors.insert((txn_id, stage_id), cursor);
        }
        self.encode_classify_page(task, &page)
    }
}

#[cfg(test)]
#[path = "grace_classify_tests.rs"]
mod tests;
