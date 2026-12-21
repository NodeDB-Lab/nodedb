// SPDX-License-Identifier: BUSL-1.1

//! Resolve one restored vector row into the nodes its install writes.
//!
//! The resolve reads the destination's newest ordinal for the row at the
//! transaction's turn: the newest start of a live node or end of an ended
//! node bound to the row's surrogate. It keeps the nodes `restore_key_plan`
//! chooses, and names the ordinal the destination's live nodes of the row
//! end at: the first kept node's start, or the stamp a set-again state takes.
//!
//! A vector-primary row's sidecar versions plan as their own key against
//! the destination's sparse store: the destination's newest sidecar version
//! is the key's newest ordinal. A sidecar version spans from its `sys_from`
//! to the next version's. A row whose nodes the destination keeps can still
//! install sidecar versions, and the reverse.

use nodedb_types::{StorageKey, Surrogate};

use crate::data::executor::core_loop::CoreLoop;
use crate::wal::{RedoRowKind, RedoSubRecord, VectorRestoreRedo, VectorSidecarVersion};

use super::restore_changes::RestoreChanges;
use super::restore_key_plan::{BackedUpSpan, KeyRestore, plan_key};
use super::restore_reassert::RestoreScope;

/// The spans of `redo`'s nodes, ascending: every ended node, then the live
/// nodes.
fn spans(redo: &VectorRestoreRedo) -> Vec<BackedUpSpan> {
    redo.ended
        .iter()
        .map(|node| BackedUpSpan {
            sys_from: node.sys_from,
            sys_to: Some(node.sys_to),
        })
        .chain(redo.live.iter().map(|live| BackedUpSpan {
            sys_from: live.sys_from,
            sys_to: None,
        }))
        .collect()
}

/// The spans of the live sidecar versions of `versions`, ascending. Each
/// ends at the next version's `sys_from`, a tombstone's included.
fn sidecar_spans(versions: &[VectorSidecarVersion]) -> Vec<BackedUpSpan> {
    versions
        .iter()
        .enumerate()
        .filter(|(_, version)| version.body.is_some())
        .map(|(at, version)| BackedUpSpan {
            sys_from: version.sys_from,
            sys_to: versions.get(at + 1).map(|next| next.sys_from),
        })
        .collect()
}

/// The sidecar versions `plan` installs. `dest_newest` is the system time
/// of the destination's newest sidecar version.
fn plan_sidecar(
    mut versions: Vec<VectorSidecarVersion>,
    plan: KeyRestore,
    dest_newest: Option<i64>,
) -> Vec<VectorSidecarVersion> {
    match plan {
        KeyRestore::Keep => Vec::new(),
        KeyRestore::Versions { .. } => {
            versions.retain(|version| dest_newest.is_none_or(|dest| version.sys_from > dest));
            versions
        }
        KeyRestore::SetAgain { at } => versions
            .pop()
            .map(|mut newest| {
                newest.sys_from = at;
                newest
            })
            .into_iter()
            .collect(),
    }
}

/// `redo` with no node to install and no sidecar version.
fn without_nodes(redo: &VectorRestoreRedo) -> VectorRestoreRedo {
    VectorRestoreRedo {
        collection: redo.collection.clone(),
        field_name: redo.field_name.clone(),
        surrogate: redo.surrogate,
        dim: redo.dim,
        multi: redo.multi,
        ended: Vec::new(),
        live: None,
        end_live_at: None,
        vector_primary: redo.vector_primary,
        sidecar: Vec::new(),
        primary_index: redo.primary_index.clone(),
        clone_copy_at: redo.clone_copy_at,
    }
}

/// Rewrite `redo` to the nodes `plan` installs. `None` when nothing
/// installs.
pub(super) fn apply_plan(
    mut redo: VectorRestoreRedo,
    plan: KeyRestore,
) -> Option<VectorRestoreRedo> {
    match plan {
        KeyRestore::Keep => None,
        KeyRestore::Versions { from } => {
            let ended = redo.ended.len();
            redo.ended.drain(..from.min(ended));
            if from > ended {
                redo.live = None;
            }
            let first = redo
                .ended
                .first()
                .map(|node| node.sys_from)
                .or(redo.live.as_ref().map(|live| live.sys_from))?;
            redo.end_live_at = Some(first);
            Some(redo)
        }
        KeyRestore::SetAgain { at } => {
            redo.ended.clear();
            if let Some(live) = redo.live.as_mut() {
                live.sys_from = at;
            }
            redo.end_live_at = Some(at);
            Some(redo)
        }
    }
}

impl CoreLoop {
    /// The sidecar versions of row `surrogate` of `collection` that install:
    /// those the plan for the row's sparse-store key keeps.
    fn restored_sidecar(
        &self,
        scope: RestoreScope,
        collection: &str,
        surrogate: u32,
        versions: Vec<VectorSidecarVersion>,
    ) -> crate::Result<Vec<VectorSidecarVersion>> {
        if versions.is_empty() {
            return Ok(versions);
        }
        let database_id = scope.database_id.as_u64();
        let key = StorageKey::for_surrogate(Surrogate::new(surrogate));
        let dest_newest =
            self.sparse
                .versioned_latest_sys_from(database_id, scope.tid, collection, &key)?;
        let dest_live = self
            .sparse
            .versioned_get_current(database_id, scope.tid, collection, &key)?
            .is_some();
        let plan = plan_key(
            &sidecar_spans(&versions),
            dest_newest,
            dest_live,
            scope.applied,
            scope.cut,
        );
        Ok(plan_sidecar(versions, plan, dest_newest))
    }

    /// The sub-record that installs the restored vector row `redo`, or
    /// `None` when the destination keeps its own state.
    pub(super) fn resolve_restored_vector_row(
        &self,
        scope: RestoreScope,
        record_type: u32,
        mut redo: VectorRestoreRedo,
        changes: &mut RestoreChanges,
    ) -> crate::Result<Option<RedoSubRecord>> {
        let sidecar = self.restored_sidecar(
            scope,
            &redo.collection,
            redo.surrogate,
            std::mem::take(&mut redo.sidecar),
        )?;
        let index_key = CoreLoop::vector_index_key(
            scope.database_id.as_u64(),
            scope.tid,
            &redo.collection,
            &redo.field_name,
        );
        let (dest_newest, dest_live) = self
            .vector_collections
            .get(&index_key)
            .map_or((None, false), |coll| {
                coll.row_newest_ordinal(Surrogate::new(redo.surrogate))
            });
        let plan = plan_key(
            &spans(&redo),
            dest_newest,
            dest_live,
            scope.applied,
            scope.cut,
        );
        let shell = without_nodes(&redo);
        let (mut redo, live_after) = match apply_plan(redo, plan) {
            Some(kept) => {
                let live = kept.live.is_some();
                (kept, live)
            }
            None if sidecar.is_empty() => return Ok(None),
            // The destination keeps the row's nodes: only its sidecar
            // versions install.
            None => (shell, dest_live),
        };
        redo.sidecar = sidecar;
        // A vector-primary row publishes its change by its surrogate's
        // identity, as its live writes do.
        if redo.vector_primary {
            changes.note_row(
                &redo.collection,
                StorageKey::for_surrogate(Surrogate::new(redo.surrogate))
                    .to_identity()
                    .as_str()
                    .to_owned(),
                RedoRowKind::net(dest_live, live_after),
            );
        }
        Ok(Some(RedoSubRecord {
            record_type,
            payload: redo.encode()?,
        }))
    }
}

#[cfg(test)]
#[path = "restore_vector_tests.rs"]
mod tests;
