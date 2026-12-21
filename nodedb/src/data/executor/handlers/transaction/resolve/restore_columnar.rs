// SPDX-License-Identifier: BUSL-1.1

//! Resolve one restored columnar key into the versions its install writes.
//!
//! The resolve reads the destination's newest ordinal for the key's primary
//! key at the transaction's turn, and keeps the versions `restore_key_plan`
//! chooses. A key whose current state is set again keeps one version: the
//! backup's newest row at the stamp, open when the backup holds the key live
//! and `[at, at)` when it holds the key absent.

use crate::data::executor::core_loop::CoreLoop;
use crate::data::executor::wal_replay_columnar_restore::restored_row_values;
use crate::types::TenantId;
use crate::wal::{ColumnarRestoreRedo, ColumnarRestoreVersion, RedoRowKind, RedoSubRecord};

use super::restore_changes::RestoreChanges;
use super::restore_key_plan::{BackedUpSpan, KeyRestore, plan_key};
use super::restore_reassert::RestoreScope;

/// Rewrite `redo` to the versions `plan` installs. `None` when nothing
/// installs.
pub(super) fn apply_plan(
    mut redo: ColumnarRestoreRedo,
    plan: KeyRestore,
) -> Option<ColumnarRestoreRedo> {
    match plan {
        KeyRestore::Keep => None,
        KeyRestore::Versions { from } => {
            redo.versions.drain(..from.min(redo.versions.len()));
            (!redo.versions.is_empty()).then_some(redo)
        }
        KeyRestore::SetAgain { at } => {
            let newest = redo.versions.pop()?;
            redo.versions = vec![ColumnarRestoreVersion {
                row: newest.row,
                sys_from: at,
                sys_to: newest.sys_to.map(|_| at),
            }];
            Some(redo)
        }
    }
}

/// The spans of `redo`'s versions, in order.
fn spans(redo: &ColumnarRestoreRedo) -> Vec<BackedUpSpan> {
    redo.versions
        .iter()
        .map(|version| BackedUpSpan {
            sys_from: version.sys_from,
            sys_to: version.sys_to,
        })
        .collect()
}

impl CoreLoop {
    /// The sub-record that installs the restored columnar key `redo`, or
    /// `None` when the destination keeps its own state.
    ///
    /// `Err` when the key's newest row does not decode against the
    /// destination's schema.
    pub(super) fn resolve_restored_columnar_key(
        &self,
        scope: RestoreScope,
        record_type: u32,
        redo: ColumnarRestoreRedo,
        changes: &mut RestoreChanges,
    ) -> crate::Result<Option<RedoSubRecord>> {
        let key = (
            scope.database_id,
            TenantId::new(scope.tid),
            redo.collection.clone(),
        );
        let (dest_newest, dest_live) = match (self.columnar_engines.get(&key), redo.versions.last())
        {
            (Some(engine), Some(newest)) => {
                let values = restored_row_values(engine.schema(), &newest.row, &redo.collection)?;
                let pk = engine
                    .encode_pk_from_row(&values)
                    .map_err(crate::Error::from)?;
                engine.key_newest_ordinal(&pk)
            }
            _ => (None, false),
        };
        let plan = plan_key(
            &spans(&redo),
            dest_newest,
            dest_live,
            scope.applied,
            scope.cut,
        );
        let Some(redo) = apply_plan(redo, plan) else {
            return Ok(None);
        };
        let ends_live = redo
            .versions
            .last()
            .is_some_and(|version| version.sys_to.is_none());
        changes.note_grouped(&redo.collection, RedoRowKind::net(dest_live, ends_live));
        Ok(Some(RedoSubRecord {
            record_type,
            payload: redo.encode()?,
        }))
    }
}

#[cfg(test)]
#[path = "restore_columnar_tests.rs"]
mod tests;
