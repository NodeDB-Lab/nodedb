// SPDX-License-Identifier: BUSL-1.1

//! Enforcement for the durable-at-ack barrier in [`super::submit_write`].
//!
//! The barrier only has something to wait on when a durable LSN exists, and a
//! write-class plan reaching it with no LSN is NOT by itself a bug: most
//! engines have write ops whose durability is owned somewhere other than this
//! funnel's WAL append, and those arms are deliberate and documented. A naive
//! "write-class plan with no LSN" assertion will fire on every document
//! UPDATE that matched no row (it journals nothing) and be switched off within
//! a day, which is strictly worse than no check.
//!
//! What IS an invariant is narrower and checkable: for the engines below,
//! EVERY write-class op mints a WAL redo record on this path. If one of them
//! reaches the acknowledgement with nothing to wait on, a write op was filed
//! under a "no durable record" arm and the acknowledgement is a lie — exactly
//! the failure class that only shows up as data loss after a `kill -9`.
//!
//! The counter mirrors [`crate::bridge::admission_chokepoint`]: debug builds
//! trip loudly, release builds keep counting so a regression stays observable
//! after the assertion is compiled out.

#![deny(clippy::wildcard_enum_match_arm)]

use std::sync::atomic::{AtomicU64, Ordering};

use crate::bridge::envelope::PhysicalPlan;
use crate::control::server::shared::write_admission::plan_is_write;
use nodedb_physical::physical_plan::{GraphOp, KvOp, MetaOp};

/// Count of writes acknowledged with no durable redo record despite belonging
/// to an engine whose every write-class op mints one on this path.
///
/// Stays at zero by construction. A non-zero value names a write op that was
/// classified as needing no durable record and is acknowledged before it
/// is recoverable.
static WRITES_ACKED_WITHOUT_DURABILITY: AtomicU64 = AtomicU64::new(0);

/// Read the count of writes acknowledged with no durable redo record. Exposed
/// for the metrics exporter and tests.
pub fn writes_acked_without_durability() -> u64 {
    WRITES_ACKED_WITHOUT_DURABILITY.load(Ordering::Relaxed)
}

/// Whether this plan belongs to the set of writes the funnel's own WAL append
/// is required to have minted a redo record for, and under which engine name.
///
/// `None` means a missing LSN is legitimate here, for one of:
///
/// * the plan is not a base-state write at all — reads, control ops, and the
///   per-transaction overlay ops (`StageWrite`, savepoint mark / rollback),
///   all excluded by [`plan_is_write`];
/// * `Document` — a document write journals the rows its apply decides after
///   apply, from `Response::write_set`, and a write whose apply stores no row
///   (an update or delete that matched nothing) journals nothing at all;
/// * `Crdt` — constraint installs are Raft-log-replay durable and
///   `RestoreToVersion` only computes a forward delta that a follow-up
///   `Apply` logs;
/// * `Meta` — the procedural batch flush and the Calvin ops each own
///   durability on their own path and arrive with the LSN they minted (or
///   none, by design). `ApplyTransactionRedo` is the one `Meta` write this
///   funnel appends a record for, and it is held to the barrier;
/// * `ClusterArray` — a coordinator-side routing wrapper: each owning shard's
///   apply mints the redo for the cells it actually holds;
/// * an empty `EdgePutBatch` / `EdgeDeleteBatch`, which has no edge to make
///   durable and appends nothing on purpose;
/// * a KV `ResolvedWrite` with no mutation, such as a predicate UPDATE /
///   DELETE that matched no row. It appends one record per mutation, so none.
///
/// Exchange / gather plans never reach the barrier at all: they are resolved
/// into a merged response before `submit_write` is entered.
pub(super) fn funnel_minted_redo_engine(plan: &PhysicalPlan) -> Option<&'static str> {
    if !plan_is_write(plan) {
        return None;
    }
    // Exhaustive by engine (`wildcard_enum_match_arm` is denied) so a new
    // `PhysicalPlan` variant must be classified here by name rather than
    // silently inheriting "no durability expected".
    match plan {
        PhysicalPlan::Kv(KvOp::ResolvedWrite { mutations, .. }) if mutations.is_empty() => None,
        PhysicalPlan::Kv(_) => Some("kv"),
        PhysicalPlan::Vector(_) => Some("vector"),
        PhysicalPlan::Columnar(_) => Some("columnar"),
        PhysicalPlan::Timeseries(_) => Some("timeseries"),
        PhysicalPlan::Text(_) => Some("text"),
        PhysicalPlan::Spatial(_) => Some("spatial"),
        PhysicalPlan::Array(_) => Some("array"),
        // A zero-edge batch appends nothing deliberately; every other graph
        // write mints a record per edge or per label delta.
        PhysicalPlan::Graph(GraphOp::EdgePutBatch { edges }) if edges.is_empty() => None,
        PhysicalPlan::Graph(GraphOp::EdgeDeleteBatch { edges }) if edges.is_empty() => None,
        PhysicalPlan::Graph(_) => Some("graph"),
        // The committed-redo apply appends its `TransactionRedo` record here.
        PhysicalPlan::Meta(MetaOp::ApplyTransactionRedo { .. }) => Some("transaction"),
        PhysicalPlan::Document(_)
        | PhysicalPlan::Crdt(_)
        | PhysicalPlan::Meta(_)
        | PhysicalPlan::Query(_)
        | PhysicalPlan::ClusterArray(_)
        | PhysicalPlan::ClusterEvent(_) => None,
    }
}

/// Refuse a write whose redo record only the funnel's `AppendHere` route
/// mints, on a dispatch route that appends nothing.
///
/// The read route and the staged-write route supply no LSN and no minted
/// records. A write that reaches one of them applies with no WAL record, so
/// the refusal fires before the write is enqueued, never after it applied.
pub(super) fn refuse_unlogged_write(plan: &PhysicalPlan) -> crate::Result<()> {
    match funnel_minted_redo_engine(plan) {
        None => Ok(()),
        Some(engine) => Err(crate::Error::Internal {
            detail: format!(
                "a {engine} write reached a dispatch route that appends no WAL record; an \
                 autocommit write must dispatch through the durable write route"
            ),
        }),
    }
}

/// Called at the durable-at-ack barrier when there is no LSN to wait on.
///
/// `missing_redo_engine` is [`funnel_minted_redo_engine`]'s verdict for the
/// plan: `None` means the absent LSN is legitimate and this is a no-op. `Some`
/// means an acknowledged write has no durable record — counted, reported, and
/// tripped in debug builds so it cannot survive a test run unnoticed.
pub(super) fn assert_durable_before_ack(missing_redo_engine: Option<&'static str>) {
    if let Some(engine) = missing_redo_engine {
        WRITES_ACKED_WITHOUT_DURABILITY.fetch_add(1, Ordering::Relaxed);
        crate::diag::write_acked_without_durability(engine);
    }
    debug_assert!(
        missing_redo_engine.is_none(),
        "a {missing_redo_engine:?} write was acknowledged with no durable redo \
         record — the durable-at-ack barrier had nothing to wait on"
    );
}

#[cfg(test)]
#[path = "durability_barrier_tests.rs"]
mod tests;
