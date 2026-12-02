// SPDX-License-Identifier: BUSL-1.1

//! The valid interval a staged document write gives its row.
//!
//! A staged write resolves its valid-time change over the row's interval as
//! this transaction sees it. The staged interval wins over the committed
//! one. A staged delete or a staged TRUNCATE leaves the row with no current
//! version, so a re-insert starts from all time. A row the overlay stages
//! nothing for keeps its committed interval.

use nodedb_physical::physical_plan::{ValidTimeBounds, ValidTimeChange};
use nodedb_types::StorageKey;

use super::context::StageCtx;
use crate::data::executor::core_loop::CoreLoop;
use crate::data::executor::handlers::transaction::overlay::StagedValidity;

impl CoreLoop {
    /// The interval `change` gives the row `ctx` names, resolved over the
    /// row's interval under BASE ∪ OVERLAY. A collection without valid time
    /// stores every row for all time.
    pub(in crate::data::executor) fn stage_resolve_valid(
        &self,
        ctx: &StageCtx<'_>,
        change: ValidTimeChange,
    ) -> crate::Result<ValidTimeBounds> {
        if !self.install_is_bitemporal(ctx.database_id, ctx.tid, ctx.collection)? {
            return Ok(ValidTimeBounds::ALL_TIME);
        }
        let prior = self.stage_current_valid(ctx)?;
        Ok(change.apply_to(prior)?)
    }

    /// The row's interval as this transaction sees it.
    fn stage_current_valid(&self, ctx: &StageCtx<'_>) -> crate::Result<ValidTimeBounds> {
        let staged = match self.txn_overlays.get(&ctx.txn_id) {
            Some(overlay) => overlay.staged_validity(&ctx.coll_key, ctx.surrogate.as_u32())?,
            None => StagedValidity::Unstaged,
        };
        match staged {
            StagedValidity::Interval(valid) => Ok(valid),
            StagedValidity::Deleted => Ok(ValidTimeBounds::ALL_TIME),
            StagedValidity::Unstaged => Ok(self
                .sparse
                .versioned_current_validity(
                    ctx.database_id,
                    ctx.tid,
                    ctx.collection,
                    &StorageKey::for_surrogate(ctx.surrogate),
                )?
                .map_or(ValidTimeBounds::ALL_TIME, ValidTimeBounds::from)),
        }
    }

    /// Stage the document put `body` for `ctx` with its valid interval.
    pub(in crate::data::executor) fn stage_put_valid(
        &mut self,
        ctx: &StageCtx<'_>,
        body: Vec<u8>,
        valid: ValidTimeBounds,
    ) -> crate::Result<()> {
        self.txn_overlay_mut(ctx.txn_id).insert_put_valid(
            ctx.coll_key.clone(),
            ctx.surrogate.as_u32(),
            &ctx.document_id,
            body,
            valid,
        )
    }
}
