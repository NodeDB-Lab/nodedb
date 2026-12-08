// SPDX-License-Identifier: BUSL-1.1

//! Pre-dispatch hooks for the `dispatch_task_loop` autocommit write path:
//! DML classification for auto-analyze and truncate `restart_identity`
//! extraction. Clone CoW write interception runs once at
//! `routing::intercept_and_authorize_for_dispatch`.

use pgwire::error::PgWireResult;

use crate::control::server::response_shape::types::{DmlOutcome, StatementTag, TaskTagRole};
use crate::control::trigger::dml_hook::DmlWriteInfo;
use nodedb_physical::physical_task::PhysicalTask;

use super::super::super::types::dml_fold_error_to_pg;
use super::super::core::NodeDbPgHandler;

/// What a write task handled short of normal dispatch contributes to the
/// statement's one command tag.
pub(super) enum HandledWrite {
    /// A count-bearing outcome: folds into the statement tag.
    Dml(DmlOutcome),
    /// No count and no verb (a buffered write, an INSTEAD OF body that
    /// replaced an opaque plan): the statement renders `OK` unless a DML
    /// outcome is folded too.
    Opaque,
}

impl HandledWrite {
    /// Fold this contribution, made by a task whose role is `role`, into the
    /// statement's tag.
    pub(super) fn fold_into(
        self,
        statement_tag: &mut StatementTag,
        role: TaskTagRole,
    ) -> PgWireResult<()> {
        match self {
            HandledWrite::Dml(outcome) => statement_tag
                .fold(role, outcome)
                .map_err(|e| dml_fold_error_to_pg(&e)),
            HandledWrite::Opaque => {
                statement_tag.fold_opaque();
                Ok(())
            }
        }
    }
}

impl NodeDbPgHandler {
    /// Classify a write task for post-dispatch auto-analyze and extract any
    /// `TRUNCATE ... RESTART IDENTITY` target collection before dispatch moves `task`.
    pub(super) fn run_pre_dispatch_hooks(
        &self,
        task: &PhysicalTask,
    ) -> (Option<DmlWriteInfo>, Option<String>) {
        let dml_info = crate::control::trigger::dml_hook::classify_dml_write(&task.plan);
        let truncate_restart_collection = match task.plan.truncate_target() {
            Some((collection, true)) => Some(collection.to_string()),
            Some((_, false)) | None => None,
        };
        (dml_info, truncate_restart_collection)
    }
}
