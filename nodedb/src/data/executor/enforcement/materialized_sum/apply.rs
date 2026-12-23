// SPDX-License-Identifier: BUSL-1.1

//! Applying folded materialized-sum deltas to their target rows, for every
//! binding the plan did not defer onto a task of its own.
//!
//! The target write is a full document write, not a byte poke at the store. It
//! goes through [`CoreLoop::apply_point_put`] inside the CALLER'S transaction,
//! so the target row gets everything any other write of that row would get —
//! WAL-consistent transaction membership, inverted-index maintenance, secondary
//! and versioned index maintenance, column statistics, document-cache
//! population, aggregate-cache invalidation — and lands or rolls back together
//! with the source row that caused it. The read-modify-write itself lives in
//! [`super::rmw`], shared with the cross-shard handler so the two paths cannot
//! total differently.
//!
//! Writing with a bare `sparse.put` has none of those. A balance updated that
//! way leaves the target's FTS postings, secondary indexes, and column
//! statistics asserting the stale value, and puts the row's new bytes outside
//! the transaction the source row is landing in.
//!
//! # A DEFERRED target is not applied here
//!
//! This transaction belongs to the source collection's core, and a target that
//! homes to a different vShard has no rows on it — a write here would land the
//! balance in a store no reader of the target collection ever looks at. When the
//! Control Plane can settle such a binding's delta at plan time it appends an
//! [`ApplyBalanceDelta`](nodedb_physical::physical_plan::DocumentOp::ApplyBalanceDelta)
//! task homed on the target's vShard, dual-homed with the source write through
//! Calvin. Two things say so here, and between them the delta is applied
//! exactly once:
//!
//! * an INSERT-shaped write names the binding on the plan's deferral list, and
//!   a named binding is skipped;
//! * every other shape's balance is settled from row IMAGES, and the settlement
//!   REMOVES that binding's `(target collection, join value)` pair from the
//!   plan's resolution — so a cross-shard target with no resolved surrogate is
//!   one somebody else is applying.
//!
//! Neither is re-derived: a second derivation of "did the Control Plane defer
//! this?" is free to disagree with the first, and disagreement is a
//! double-counted or a dropped balance. Only the co-residency question is asked
//! on both planes, and it is asked through the one plane-neutral function
//! ([`sum_target_is_co_resident`](crate::query::sum_target_is_co_resident))
//! that exists so the two answers cannot differ.
//!
//! No write path hands this core a cross-shard target it must apply. Plain
//! writes and the in-transaction expanders take the same Control-Plane pass,
//! which ships every cross-shard balance on its own task. A `MERGE`,
//! `UPDATE ... FROM` or `INSERT ... SELECT` into a source that drives a
//! cross-shard target never reaches the autocommit orchestrators: every
//! protocol runs it through the expanders in an implicit transaction.
//!
//! # Identity comes from the plan, never from a store probe
//!
//! Rows are keyed by an 8-hex surrogate
//! ([`StorageKey`](crate::engine::document::store::StorageKey), rendered via
//! its `Display` impl), so a join-key VALUE is not a storage key. The
//! Control Plane resolves each
//! join value to its target row's surrogate at plan time and the resolution
//! arrives on
//! [`EnforcementCtx::resolved_targets`](crate::data::executor::enforcement::images::EnforcementCtx).
//! Deriving it here would mean a Data-Plane copy of the primary-key → surrogate
//! map, which is Control-Plane catalog state.
//!
//! A replica reaches this code too — replication ships the SOURCE row and every
//! node re-executes the plan, so every node folds its own delta — and it gets
//! the same resolution the same way: carried on the replicated record, decided
//! once by the node that accepted the statement. Nothing on this path resolves
//! anything, on a leader or anywhere else.

use redb::WriteTransaction;
use rust_decimal::Decimal;

use nodedb_physical::physical_plan::MaterializedSumBinding;
use nodedb_types::{RowIdentity, Surrogate};

use super::delta::fold_sum_deltas;
use super::rmw::BalanceRmw;
use crate::data::executor::core_loop::CoreLoop;
use crate::data::executor::enforcement::images::{EnforcementCtx, RowImages};
use crate::data::executor::handlers::point::apply_put::PointPutOutcome;
use crate::data::executor::handlers::transaction::undo::memory::abort_error;
use crate::types::DatabaseId;

/// A target row this write updated, captured so a transactional caller can
/// reverse it.
pub(in crate::data::executor) struct TargetWrite {
    /// Target collection name.
    pub collection: String,
    /// The target row's surrogate, so an undo entry addresses the same identity
    /// the forward write used.
    pub surrogate: Surrogate,
    /// The target row's client identity: its declared primary key when the
    /// target declares one, else its decimal surrogate. The redo entry and the
    /// target row's event both name the row by it.
    pub identity: RowIdentity,
    /// The prepared public post-image shared by live events and replay.
    pub event: crate::types::document_event::DocumentPutEvent,
    /// Everything the derived write mutated: the pre-image, the versioned and
    /// secondary index tuples, the vector and spatial inserts, the column-stats
    /// pre-images. A transactional caller reverses a target write with exactly
    /// the undo entries it uses for the source row — anything less leaves the
    /// target's indexes asserting a balance a rollback removed.
    pub outcome: PointPutOutcome,
}

impl CoreLoop {
    /// Apply every binding's folded deltas to their target rows.
    ///
    /// Each binding is folded (see
    /// [`fold_sum_deltas`](super::delta::fold_sum_deltas)) into signed deltas,
    /// the deltas for one target are summed so a single row is read and written
    /// once, and each surviving non-zero total is applied as a read-modify-write
    /// through `apply_point_put` inside `txn`.
    ///
    /// A `&mut CoreLoop` because the target write is a real document write.
    /// Bindings are passed in rather than read from `doc_configs` here for the
    /// same reason: the caller owns the immutable borrow of the config.
    pub(in crate::data::executor) fn apply_materialized_sums(
        &mut self,
        txn: &WriteTransaction,
        ctx: &EnforcementCtx<'_>,
        bindings: &[MaterializedSumBinding],
        images: &RowImages<'_>,
    ) -> crate::Result<Vec<TargetWrite>> {
        let crs = self.crs_context();
        let mut writes: Vec<TargetWrite> = Vec::new();
        // The source's canonical key, de-qualified from the plan's name once.
        let source = nodedb_types::CollectionKey::from_qualified_str(
            DatabaseId::new(ctx.database_id),
            ctx.collection,
        )?;
        for binding in bindings {
            // Whether one core owns both rows. The Control Plane asked the SAME
            // question, from the same plane-neutral function, when it decided
            // whether the balance could ride this transaction — so the two
            // cannot disagree about which bindings this core is responsible
            // for.
            let co_resident =
                crate::query::sum_target_is_co_resident(source, &binding.target_collection);
            // A binding the plan DEFERRED is applied by its own
            // `ApplyBalanceDelta` task on the target's core. Applying it here as
            // well would double-count it — and this transaction belongs to the
            // source's core, so the row it wrote would land in a store no reader
            // of the target collection consults.
            //
            // The deferral is read off the plan, never re-derived here, for the
            // same reason the target's identity is: the Control Plane decided it
            // when it appended the sibling task, and a second derivation is free
            // to disagree with the first.
            if ctx
                .deferred_sum_targets
                .contains(&binding.target_collection)
            {
                continue;
            }
            for (join_value, delta) in coalesce(fold_sum_deltas(binding, images, &crs)?)? {
                // A zero net delta leaves the stored total unchanged, so the
                // read-modify-write would rewrite the row byte-for-byte. An
                // UPDATE that touched no amount produces exactly this.
                if delta == Decimal::ZERO {
                    continue;
                }
                // A cross-shard target the plan carries NO resolution for was
                // settled at plan time and travels on its own
                // `ApplyBalanceDelta` task, homed where the target's rows
                // actually live. Applying it here would count it twice — and
                // this transaction belongs to the source's core, so the row it
                // wrote would land in a store no reader of the target
                // collection consults.
                //
                // The absence of the resolution IS the instruction; nothing is
                // re-derived.
                if !co_resident
                    && resolved_target(ctx, &binding.target_collection, &join_value).is_none()
                {
                    continue;
                }
                match self.apply_one_delta(txn, ctx, binding, &join_value, delta) {
                    Ok(write) => writes.push(write),
                    Err(e) => {
                        // The caller drops `txn`, which reverses every target
                        // row this pass already wrote — but not the read-through
                        // cache entries or the in-memory index entries those
                        // writes made. Left behind, they serve balances that no
                        // longer exist in storage.
                        let undone = self.abandon_target_writes(ctx.database_id, ctx.tid, writes);
                        return Err(abort_error(e, undone));
                    }
                }
            }
        }
        Ok(writes)
    }

    /// Resolve the target row and hand the balance move to the shared
    /// read-modify-write.
    ///
    /// Identity comes from the plan and only from the plan: the surrogate
    /// resolved on the Control Plane is the one thing that may address the
    /// target row.
    ///
    /// A join value the plan carries no entry for is
    /// [`MaterializedSumResolutionMissing`](crate::Error::MaterializedSumResolutionMissing),
    /// NOT `MaterializedSumTargetNotFound`. "The target row does not exist" is a
    /// verdict on the user's statement and it is reached on the Control Plane,
    /// where the resolution pass fails the statement before any row is written.
    /// Whatever reaches here has already passed that gate — including every
    /// write a replica re-executes, which the leader accepted and resolved — so
    /// an absent entry means the resolution and the fold disagree about which
    /// rows participate. On a replica there is additionally no user to report a
    /// user error to, and reporting one would blame the application for a row
    /// the leader found.
    fn apply_one_delta(
        &mut self,
        txn: &WriteTransaction,
        ctx: &EnforcementCtx<'_>,
        binding: &MaterializedSumBinding,
        join_value: &str,
        delta: Decimal,
    ) -> crate::Result<TargetWrite> {
        let surrogate =
            resolved_target(ctx, &binding.target_collection, join_value).ok_or_else(|| {
                crate::Error::MaterializedSumResolutionMissing {
                    target_collection: binding.target_collection.clone(),
                    join_column: binding.join_column.clone(),
                    join_value: join_value.to_string(),
                }
            })?;
        self.apply_balance_delta(
            txn,
            &BalanceRmw {
                target_unique: ctx.target_unique,
                database_id: ctx.database_id,
                tid: ctx.tid,
                target_collection: &binding.target_collection,
                target_column: &binding.target_column,
                surrogate,
                delta,
                join_column: &binding.join_column,
                join_value,
                wal_lsn: ctx.wal_lsn,
                target_declared_primary_key: binding.declared_primary_key.as_deref(),
            },
        )
    }
}

/// The surrogate the Control Plane resolved THIS BINDING's join value to.
///
/// The binding's target collection is half the lookup key. One source may drive
/// two bindings that read the same join column into different targets: keyed on
/// the value alone, the second binding would find the first binding's entry and
/// this pass would write its balance into a row of the wrong collection —
/// silently, since a resolution IS present.
fn resolved_target(
    ctx: &EnforcementCtx<'_>,
    target_collection: &str,
    join_value: &str,
) -> Option<Surrogate> {
    nodedb_physical::physical_plan::resolved_sum_surrogate(
        ctx.resolved_targets,
        target_collection,
        join_value,
    )
}

/// Sum the deltas that address the same target, preserving first-seen order.
///
/// Two deltas against one row would otherwise be two read-modify-writes, and
/// the second would have to observe the first — which is the whole reason the
/// plain read goes through the caller's transaction. Summing first makes the
/// question moot for deltas produced by a single fold.
pub(in crate::data::executor) fn coalesce(
    deltas: Vec<super::delta::SumDelta>,
) -> crate::Result<Vec<(String, Decimal)>> {
    let mut totals: Vec<(String, Decimal)> = Vec::with_capacity(deltas.len());
    for delta in deltas {
        match totals
            .iter()
            .position(|(join_value, _)| join_value.as_str() == delta.join_value.as_str())
        {
            Some(index) => {
                totals[index].1 = crate::query::checked_decimal_add(
                    totals[index].1,
                    delta.delta,
                    &delta.join_value,
                )?;
            }
            None => totals.push((delta.join_value, delta.delta)),
        }
    }
    Ok(totals)
}

#[cfg(test)]
#[path = "apply_tests.rs"]
mod tests;
