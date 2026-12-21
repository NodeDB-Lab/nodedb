// SPDX-License-Identifier: BUSL-1.1

//! `TextOp::RebuildIndex`: make sure a full-text rebuild of one collection
//! over the given fields runs or ran on this core, and answer where it
//! stands.
//!
//! The rebuild itself is the REINDEX full-text rebuild: off the core, with
//! the core serving every request meanwhile, cut over atomically with every
//! write made during it kept. This handler only starts it or reads it.
//!
//! The core keeps one record per collection: the latest rebuild an op
//! started or attached to, and the fields it indexes.
//!
//! - Same fields, running: answer `Running` with its progress.
//! - Same fields, cut over, and the declared fields unchanged since:
//!   answer `Installed`. No rebuild starts. A step that two drivers run,
//!   or that a driver polls, rebuilds once per core.
//! - Same fields, failed: answer the error once and forget the record. The
//!   next op starts a new rebuild.
//! - Other fields: cancel the record's running rebuild, if any, and start
//!   one. A running REINDEX rebuild over the same fields is attached to.
//!
//! Every field-set change comes from a full-text index DDL step, and every
//! step sends this op with the fields it leaves declared. A record over
//! other fields is then replaced before its fields return, so an
//! `Installed` record always covers every write since its cutover.
//!
//! A core restart forgets every record. The next op then starts a rebuild.

use std::sync::Arc;
use std::sync::atomic::{AtomicU64, Ordering};

use nodedb_physical::physical_plan::TextRebuildProgress;

use crate::bridge::envelope::Response;
use crate::data::executor::core_loop::CoreLoop;
use crate::data::executor::handlers::control::reindex::RebuildTarget;
use crate::data::executor::handlers::control::reindex::pending::PendingBuild;
use crate::data::executor::handlers::fts_analyzer::TextAnalysis;
use crate::data::executor::task::ExecutionTask;
use crate::types::TenantId;

/// How a rebuild a record names ended.
#[derive(Debug, Clone, PartialEq, Eq)]
pub(in crate::data::executor) enum TextRebuildOutcome {
    Installed { replayed: u64 },
    Failed { detail: String },
}

/// Where the rebuild a record names stands.
enum RecordState {
    Running {
        token: u64,
        progress: Arc<AtomicU64>,
    },
    Ended(TextRebuildOutcome),
}

/// The latest `TextOp::RebuildIndex` rebuild of one collection on this
/// core.
pub(in crate::data::executor) struct TextRebuildRecord {
    target: RebuildTarget,
    text_fields: Vec<String>,
    state: RecordState,
}

impl CoreLoop {
    /// Handle `TextOp::RebuildIndex` for one collection on this core.
    pub(in crate::data::executor) fn execute_rebuild_text_index(
        &mut self,
        task: &ExecutionTask,
        tid: u64,
        collection: &str,
        text_fields: &[String],
        analysis: TextAnalysis<'_>,
    ) -> Response {
        let mut fields = text_fields.to_vec();
        fields.sort();
        fields.dedup();
        let target = RebuildTarget {
            database_id: task.request.database_id,
            tenant_id: TenantId::new(tid),
            collection: collection.to_string(),
        };
        if let Err(e) = self.install_rebuild_analysis(&target, analysis) {
            return self.response_error(task, e);
        }
        let answer = self
            .ensure_text_rebuild(&target, fields)
            .and_then(|progress| {
                zerompk::to_msgpack_vec(&progress).map_err(|e| crate::Error::Codec {
                    detail: format!("text rebuild progress encode: {e}"),
                })
            });
        match answer {
            Ok(payload) => self.response_with_payload(task, payload),
            Err(e) => self.response_error(task, e),
        }
    }

    /// Start, attach to, or read the rebuild of `target` over `fields`.
    pub(in crate::data::executor) fn ensure_text_rebuild(
        &mut self,
        target: &RebuildTarget,
        fields: Vec<String>,
    ) -> crate::Result<TextRebuildProgress> {
        if let Some(pos) = self.text_record_of(target) {
            let record = &self.maintenance.text_rebuilds[pos];
            if record.text_fields == fields {
                match &record.state {
                    RecordState::Running { progress, .. } => {
                        return Ok(TextRebuildProgress::Running {
                            replayed: progress.load(Ordering::Relaxed),
                        });
                    }
                    RecordState::Ended(TextRebuildOutcome::Installed { replayed })
                        if self.current_text_fields(target) == fields =>
                    {
                        return Ok(TextRebuildProgress::Installed {
                            replayed: *replayed,
                        });
                    }
                    RecordState::Ended(TextRebuildOutcome::Installed { .. }) => {}
                    RecordState::Ended(TextRebuildOutcome::Failed { detail }) => {
                        let err = rebuild_failed(target, detail);
                        self.maintenance.text_rebuilds.swap_remove(pos);
                        return Err(err);
                    }
                }
            }
            let replaced = self.maintenance.text_rebuilds.swap_remove(pos);
            if let RecordState::Running { token, .. } = replaced.state {
                self.cancel_fts_rebuild(token);
            }
        }

        let state = match self.attach_running_rebuild(target, &fields) {
            Some(state) => state,
            None => match self.start_fts_rebuild(target, fields.clone())? {
                Some(started) => RecordState::Running {
                    token: started.token,
                    progress: started.progress,
                },
                // Nothing to rebuild: the index already holds no text.
                None => RecordState::Ended(TextRebuildOutcome::Installed { replayed: 0 }),
            },
        };
        let progress = match &state {
            RecordState::Running { progress, .. } => TextRebuildProgress::Running {
                replayed: progress.load(Ordering::Relaxed),
            },
            RecordState::Ended(_) => TextRebuildProgress::Installed { replayed: 0 },
        };
        self.maintenance.text_rebuilds.push(TextRebuildRecord {
            target: target.clone(),
            text_fields: fields,
            state,
        });
        Ok(progress)
    }

    /// A REINDEX full-text rebuild of `target` that runs over `fields`, as
    /// a record state. A running rebuild over other fields is aborted.
    fn attach_running_rebuild(
        &mut self,
        target: &RebuildTarget,
        fields: &[String],
    ) -> Option<RecordState> {
        let mut attached = None;
        let mut aborted = Vec::new();
        for pending in self
            .maintenance
            .pending_reindex
            .iter()
            .filter(|p| p.target == *target)
        {
            if let PendingBuild::Fts {
                token,
                text_fields,
                progress,
                ..
            } = &pending.build
            {
                if !self.inverted.rebuild_is_open(*token) {
                    // Cancelled or purged: it never cuts over.
                    continue;
                }
                if text_fields == fields && attached.is_none() {
                    attached = Some(RecordState::Running {
                        token: *token,
                        progress: Arc::clone(progress),
                    });
                } else {
                    aborted.push(*token);
                }
            }
        }
        // A cancelled rebuild's thread stops, and its result is discarded.
        for token in aborted {
            self.cancel_fts_rebuild(token);
        }
        attached
    }

    /// Record how the rebuild `token` of `target` ended, when a record
    /// names it.
    pub(in crate::data::executor) fn note_text_rebuild_outcome(
        &mut self,
        target: &RebuildTarget,
        token: u64,
        outcome: TextRebuildOutcome,
    ) {
        if let Some(record) = self.maintenance.text_rebuilds.iter_mut().find(|r| {
            r.target == *target
                && matches!(r.state, RecordState::Running { token: t, .. } if t == token)
        }) {
            record.state = RecordState::Ended(outcome);
        }
    }

    /// Install `analysis` for `target` before a rebuild starts or answers.
    ///
    /// The registered config takes it too, so a clear that keeps the
    /// registration installs it again. A changed analyzer ends every rebuild
    /// of `target`: each copied the old analyzer into its scratch index, and
    /// its postings would not match a query under the new one.
    fn install_rebuild_analysis(
        &mut self,
        target: &RebuildTarget,
        analysis: TextAnalysis<'_>,
    ) -> crate::Result<()> {
        let changed = self.install_analysis(
            target.database_id,
            target.tenant_id,
            &target.collection,
            analysis,
        )?;
        let key = (
            target.database_id,
            target.tenant_id,
            target.collection.clone(),
        );
        if let Some(config) = self.doc_configs.get_mut(&key) {
            let set = std::mem::take(&mut config.text_fields);
            config.text_fields = set.with_analysis(
                analysis.analyzer.map(str::to_string),
                analysis.fuzzy_default,
            );
        }
        if changed {
            self.forget_text_rebuilds(target);
        }
        Ok(())
    }

    /// End every rebuild of `target`: the record's, and every REINDEX
    /// rebuild still open. Each one is cancelled and never cuts over.
    pub(in crate::data::executor) fn forget_text_rebuilds(&mut self, target: &RebuildTarget) {
        if let Some(pos) = self.text_record_of(target) {
            let record = self.maintenance.text_rebuilds.swap_remove(pos);
            if let RecordState::Running { token, .. } = record.state {
                self.cancel_fts_rebuild(token);
            }
        }
        let tokens: Vec<u64> = self
            .maintenance
            .pending_reindex
            .iter()
            .filter(|pending| pending.target == *target)
            .filter_map(|pending| match &pending.build {
                PendingBuild::Fts { token, .. } => Some(*token),
                PendingBuild::Csr { .. } => None,
            })
            .collect();
        for token in tokens {
            self.cancel_fts_rebuild(token);
        }
    }

    fn text_record_of(&self, target: &RebuildTarget) -> Option<usize> {
        self.maintenance
            .text_rebuilds
            .iter()
            .position(|r| r.target == *target)
    }
}

fn rebuild_failed(target: &RebuildTarget, detail: &str) -> crate::Error {
    crate::Error::ObjectNotInPrerequisiteState {
        object: format!("full-text index of collection \"{}\"", target.collection),
        detail: format!("its rebuild failed: {detail}"),
    }
}

#[cfg(test)]
#[path = "ensure_tests.rs"]
mod tests;
