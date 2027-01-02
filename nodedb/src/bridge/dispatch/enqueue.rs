// SPDX-License-Identifier: BUSL-1.1

//! Admission, weighted-fair enqueue, and per-tenant in-flight accounting for
//! the bridge [`Dispatcher`].
//!
//! A capacity limit refuses with [`crate::Error::DispatchCapacity`] and hands
//! the request back. `nodedb_dispatch_capacity_busy_total` counts each such
//! refusal by scope. Every other refusal is terminal.

use tracing::warn;

use crate::DispatchCapacityScope;
use crate::bridge::admission_chokepoint::{assert_write_admitted, reject_uninjected_write};
use crate::bridge::envelope;
use crate::types::{Lsn, VShardId};

use super::capacity_metrics::DispatchCapacityMetrics;
use super::dispatcher::Dispatcher;
use super::journal::JournalGroup;
use super::refusal::DispatchRefusal;
use super::tenant_inflight::TenantAtCap;

impl Dispatcher {
    /// Dispatch a request to the correct Data Plane core.
    ///
    /// Enqueues into the per-core weighted-fair queue keyed by `DatabaseId`,
    /// then flushes WFQ → physical ring. A capacity limit refuses with
    /// [`crate::Error::DispatchCapacity`]. Every other refusal is terminal.
    pub fn dispatch(&mut self, request: envelope::Request) -> crate::Result<()> {
        self.try_dispatch(request).map_err(|refusal| refusal.error)
    }

    /// Dispatch like [`Self::dispatch`], handing the request back on refusal.
    ///
    /// A caller that must retry a capacity refusal re-sends the returned
    /// request. The dispatcher tracks nothing for a refused request.
    pub fn try_dispatch(&mut self, request: envelope::Request) -> Result<(), Box<DispatchRefusal>> {
        self.try_dispatch_journalled(request, None)
    }

    /// Dispatch like [`Self::try_dispatch`]. `journal` is the record group
    /// the write journals its write set into, which the push hands to the
    /// core with the request.
    pub fn try_dispatch_journalled(
        &mut self,
        request: envelope::Request,
        journal: Option<JournalGroup>,
    ) -> Result<(), Box<DispatchRefusal>> {
        if let Err(error) = reject_uninjected_write(&request) {
            return Err(DispatchRefusal::boxed(error, request));
        }
        assert_write_admitted(&request);
        if let Err(error) = self.reject_if_draining() {
            return Err(DispatchRefusal::boxed(error, request));
        }
        let tenant_id = request.tenant_id.as_u64();
        let req_id = request.request_id.as_u64();
        let database_id = request.database_id.as_u64();
        let wal_lsn = request.wal_lsn;

        // Per-tenant fairness: refuse while the tenant holds its in-flight cap.
        if let Some(TenantAtCap { inflight, cap }) = self.tenants.at_cap(tenant_id) {
            let scope = DispatchCapacityScope::TenantInflight {
                tenant_id: request.tenant_id,
                inflight,
                cap,
            };
            return Err(DispatchRefusal::boxed(
                capacity_refusal(&self.capacity_metrics, scope),
                request,
            ));
        }

        let Some(core_id) = self.router.resolve(request.vshard_id) else {
            let error = crate::Error::Dispatch {
                detail: format!("no core for vshard {}", request.vshard_id),
            };
            return Err(DispatchRefusal::boxed(error, request));
        };

        let channel = &mut self.cores[core_id];

        // Refresh priority for this DB in the WFQ.
        let cls = self.priority_resolver.priority_for(database_id);
        channel.wfq.set_priority(database_id, cls);

        // Check per-DB suspended state (≥95% of fair share).
        if channel.wfq.is_suspended_for(database_id) {
            let scope = DispatchCapacityScope::DatabaseSuspended {
                database_id: request.database_id,
                core_id,
            };
            return Err(DispatchRefusal::boxed(
                capacity_refusal(&self.capacity_metrics, scope),
                request,
            ));
        }

        let cancel_flag = if matches!(
            request.admission,
            envelope::Admission::Exempt(envelope::ExemptReason::AlreadyOrdered)
        ) {
            None
        } else {
            super::dispatcher::ACTIVE_CANCEL_FLAG
                .try_with(std::sync::Arc::clone)
                .ok()
        };

        // Enqueue into the WFQ. A full queue hands the request back.
        if let Err(request) = channel.wfq.try_enqueue(database_id, request) {
            let scope = DispatchCapacityScope::QueueFull {
                core_id,
                capacity: self.per_core_capacity,
            };
            return Err(DispatchRefusal::boxed(
                capacity_refusal(&self.capacity_metrics, scope),
                request,
            ));
        }
        if let Some(journal) = journal {
            channel.journals.insert(req_id, journal);
        }
        if let Some(flag) = cancel_flag {
            channel.cancel_flags.insert(req_id, flag);
        }

        self.commit_enqueued(core_id, database_id, tenant_id, req_id, wal_lsn);
        Ok(())
    }

    /// Note that the parts of the group at `origin`, a write of `vshard_id`,
    /// are durable. The next push to the write's core hands the note over.
    pub fn note_write_set_settled(&mut self, vshard_id: VShardId, origin: Lsn) {
        if let Some(core_id) = self.router.resolve(vshard_id)
            && let Some(channel) = self.cores.get_mut(core_id)
        {
            channel.settled_write_sets.push(origin);
        }
    }

    /// Dispatch a request directly to a specific core by index.
    ///
    /// Bypasses vShard routing. Used by the checkpoint manager to send
    /// checkpoint requests to every core regardless of vShard assignment.
    pub fn dispatch_to_core(
        &mut self,
        core_id: usize,
        request: envelope::Request,
    ) -> crate::Result<()> {
        reject_uninjected_write(&request)?;
        assert_write_admitted(&request);
        self.reject_if_draining()?;
        if core_id >= self.cores.len() {
            return Err(crate::Error::Dispatch {
                detail: format!("core {core_id} out of range (have {})", self.cores.len()),
            });
        }

        let tenant_id = request.tenant_id.as_u64();
        let req_id = request.request_id.as_u64();
        let database_id = request.database_id.as_u64();
        let wal_lsn = request.wal_lsn;
        let channel = &mut self.cores[core_id];

        let cls = self.priority_resolver.priority_for(database_id);
        channel.wfq.set_priority(database_id, cls);

        channel.wfq.try_enqueue(database_id, request).map_err(|_| {
            let scope = DispatchCapacityScope::QueueFull {
                core_id,
                capacity: self.per_core_capacity,
            };
            capacity_refusal(&self.capacity_metrics, scope)
        })?;

        self.commit_enqueued(core_id, database_id, tenant_id, req_id, wal_lsn);
        Ok(())
    }

    /// Bookkeeping once a request sits in `core_id`'s weighted-fair queue:
    /// hold the outcome floor below its WAL LSN, flush it toward the ring,
    /// record pressure, track it as outstanding and in flight for its tenant,
    /// and wake the core.
    fn commit_enqueued(
        &mut self,
        core_id: usize,
        database_id: u64,
        tenant_id: u64,
        req_id: u64,
        wal_lsn: Option<Lsn>,
    ) {
        // The hold starts before the flush below, so no push carries a floor
        // at or above this request's LSN while it is unanswered.
        if let Some(lsn) = wal_lsn {
            self.dispatched_lsns.track(&self.outcome_floor, req_id, lsn);
        }
        let outcome_floor = self.outcome_floor.floor();
        let channel = &mut self.cores[core_id];

        // Update per-DB pressure.
        channel.update_db_pressure(database_id);

        // Flush WFQ → physical ring.
        channel.flush_wfq(outcome_floor);

        // Update global backpressure based on ring utilization.
        let util = channel.request_tx.utilization();
        if let Some(new_state) = channel.backpressure.update(util) {
            warn!(
                core_id,
                utilization = util,
                state = ?new_state,
                "backpressure transition"
            );
        }

        // Track the request as outstanding on this core, so a later core death
        // can fail it instead of stranding the caller's waiter.
        channel.outstanding.insert(req_id);

        // Track per-tenant in-flight + request→tenant mapping for response routing.
        self.tenants.admit(tenant_id, req_id);

        // Wake the Data Plane core via eventfd.
        if let Some(ref notifier) = self.cores[core_id].wake_notifier {
            notifier.notify();
        }
    }
}

/// Build the refusal for `scope` and count it. Every capacity refusal is
/// built here, so the counter sees each one.
fn capacity_refusal(
    metrics: &DispatchCapacityMetrics,
    scope: DispatchCapacityScope,
) -> crate::Error {
    metrics.record(&scope);
    crate::Error::DispatchCapacity { scope }
}

#[cfg(test)]
#[path = "enqueue_tests.rs"]
mod tests;
