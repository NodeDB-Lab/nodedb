// SPDX-License-Identifier: BUSL-1.1

//! `TimeseriesOp::ReadAggregate`: the finalized rows of one continuous
//! aggregate, read on the core that owns its root source.
//!
//! The read answers from complete buckets: everything the aggregate owes is
//! folded first, the partitions an `OnFlush` / `OnSeal` aggregate lacks and
//! the partitions its pending refresh cuts name. A `Manual` or `Periodic`
//! aggregate answers from its last refresh cut.
//!
//! A read whose root owes nothing answers at once. Otherwise the core holds
//! the read, and every `tick()` folds the backlog under the per-tick budget
//! (`drive_cagg_waiters`), so the core keeps serving other requests. The
//! tick answers the read once nothing is owed, or with `DeadlineExceeded` at
//! its deadline.

use nodedb_physical::physical_plan::{PhysicalPlan, TimeseriesOp};

use crate::bridge::dispatch::BridgeResponse;
use crate::bridge::envelope::{ErrorCode, Response};
use crate::data::executor::core_loop::CoreLoop;
use crate::data::executor::handlers::columnar_read::convert::rmpv_time_cell;
use crate::data::executor::task::ExecutionTask;
use crate::engine::timeseries::columnar_memtable::TimeKind;
use crate::engine::timeseries::continuous_agg::{
    ColumnLayout, FoldScope, GroupCell, PartialAggregate,
};
use crate::types::{DatabaseId, TenantId};
use crate::util::rmpv_value::value_to_rmpv;
use nodedb_types::SystemTimeScope;

use super::cagg_fold::{CaggRoot, FoldFilter};

/// A continuous-aggregate read waiting for its root's backlog to fold.
pub struct CaggReadWaiter {
    task: ExecutionTask,
    root: String,
    aggregate: String,
    system_time: SystemTimeScope,
}

impl CoreLoop {
    /// Hold a continuous-aggregate read while its root owes folding.
    /// Returns the task unchanged when it is anything else, or when nothing
    /// is owed.
    pub(in crate::data::executor) fn hold_cagg_read(
        &mut self,
        task: ExecutionTask,
    ) -> Option<ExecutionTask> {
        let read = match task.plan() {
            PhysicalPlan::Timeseries(TimeseriesOp::ReadAggregate {
                collection,
                aggregate,
                system_time,
            }) => Some((
                collection.as_str().to_string(),
                aggregate.clone(),
                *system_time,
            )),
            _ => None,
        };
        let Some((root, aggregate, system_time)) = read else {
            return Some(task);
        };
        let db = task.request.database_id.as_u64();
        let tid = task.request.tenant_id.as_u64();
        if !self.cagg_root_owes(db, tid, &root) {
            return Some(task);
        }
        // The tick works this root until a pass finds nothing left.
        self.continuous_agg_mgr.mark_backfill(db, tid, &root);
        self.maintenance.cagg_read_waiters.push(CaggReadWaiter {
            task,
            root,
            aggregate,
            system_time,
        });
        None
    }

    /// Whether some aggregate rooted at `root` lacks a partition its `Tick`
    /// scope folds. Reads `root`'s image first, so the answer covers every
    /// registered tier.
    fn cagg_root_owes(&mut self, database_id: u64, tenant_id: u64, root: &str) -> bool {
        if !self.owns_cagg_root(database_id, root) {
            return false;
        }
        self.load_cagg_images(database_id, tenant_id, root);
        if self
            .ensure_ts_registry(TenantId::new(tenant_id), DatabaseId::new(database_id), root)
            .is_err()
        {
            // The read reports the registry error itself.
            return false;
        }
        let key = (
            DatabaseId::new(database_id),
            TenantId::new(tenant_id),
            root.to_string(),
        );
        let mgr = &self.continuous_agg_mgr;
        self.ts_registries.get(&key).is_some_and(|registry| {
            registry.current_partitions().any(|entry| {
                mgr.needs_fold(
                    database_id,
                    tenant_id,
                    root,
                    &entry.dir_name,
                    FoldScope::Tick,
                )
            })
        })
    }

    /// Answer every held read whose root owes nothing more, or whose
    /// deadline passed. Called from `tick()` and after each fold pass.
    pub fn answer_cagg_read_waiters(&mut self) {
        if self.maintenance.cagg_read_waiters.is_empty() {
            return;
        }
        let waiters = std::mem::take(&mut self.maintenance.cagg_read_waiters);
        for waiter in waiters {
            // no-determinism: the deadline bounds only when the answer is
            // sent; the fold does not depend on it.
            let response = if std::time::Instant::now() > waiter.task.request.deadline {
                self.response_error(&waiter.task, ErrorCode::DeadlineExceeded)
            } else if self.cagg_root_owes(
                waiter.task.request.database_id.as_u64(),
                waiter.task.request.tenant_id.as_u64(),
                &waiter.root,
            ) {
                self.maintenance.cagg_read_waiters.push(waiter);
                continue;
            } else {
                self.execute_ts_read_aggregate(
                    &waiter.task,
                    &waiter.root,
                    &waiter.aggregate,
                    waiter.system_time,
                )
            };
            if let Err(e) = self
                .response_tx
                .try_push(BridgeResponse { inner: response })
            {
                tracing::warn!(
                    core = self.core_id,
                    error = %e,
                    "failed to send a continuous aggregate read: response queue full"
                );
            }
        }
    }
    /// Finalized rows of continuous aggregate `aggregate` rooted at `root`:
    /// a msgpack array of maps, one per bucket and group, holding `bucket`,
    /// the GROUP BY columns and the output columns. A read at a cut returns
    /// the rows the aggregate held at the cut (`read_aggregate_at.rs`).
    pub(in crate::data::executor) fn execute_ts_read_aggregate(
        &mut self,
        task: &ExecutionTask,
        root: &str,
        aggregate: &str,
        system_time: SystemTimeScope,
    ) -> Response {
        let db = task.request.database_id.as_u64();
        let tid = task.request.tenant_id.as_u64();
        let now_ms = self.ingest_now_ms();
        let at = match system_time {
            SystemTimeScope::Current => None,
            SystemTimeScope::AsOf(ms) => Some(nodedb_types::ms_to_ordinal_upper(ms)),
            SystemTimeScope::Pinned { ordinal, .. }
            | SystemTimeScope::TxnSnapshot { ordinal, .. } => Some(ordinal),
            SystemTimeScope::AllVersions => {
                return self.response_error(
                    task,
                    crate::Error::BadRequest {
                        detail: format!(
                            "continuous aggregate '{aggregate}' keeps no version history: \
                             AS OF SYSTEM TIME NULL cannot read it"
                        ),
                    },
                );
            }
        };
        let read = super::read_aggregate_at::CaggReadAt {
            database_id: task.request.database_id,
            tid: task.request.tenant_id,
            root,
            aggregate,
            at: at.unwrap_or(i64::MAX),
        };
        match self
            .complete_cagg_root(db, tid, root, now_ms)
            .and_then(|()| self.encode_cagg_rows(read, at.is_some()))
        {
            Ok(payload) => self.response_with_payload(task, payload),
            Err(e) => self.response_error(task, e),
        }
    }

    /// Load `root`'s image and fold every partition its aggregates owe:
    /// the backfill of the flush tiers and the pending refresh cuts. A root
    /// whose partitions cannot be read is quarantined.
    pub(in crate::data::executor) fn complete_cagg_root(
        &mut self,
        database_id: u64,
        tenant_id: u64,
        root: &str,
        now_ms: i64,
    ) -> crate::Result<()> {
        self.load_cagg_images(database_id, tenant_id, root);
        let pass = self.fold_cagg_root(
            CaggRoot {
                database_id,
                tenant_id,
                root,
            },
            FoldScope::Tick,
            FoldFilter::Every,
            usize::MAX,
            now_ms,
        );
        match pass {
            Ok(pass) => {
                if pass.complete {
                    self.continuous_agg_mgr
                        .finish_tick(database_id, tenant_id, root);
                }
                Ok(())
            }
            Err(e) => {
                self.quarantine_cagg_root(database_id, tenant_id, root, &e);
                Err(e)
            }
        }
    }

    /// Encode the rows of `read.aggregate`: its current buckets, or the
    /// buckets it held at `read.at` when `at_cut`.
    fn encode_cagg_rows(
        &self,
        read: super::read_aggregate_at::CaggReadAt<'_>,
        at_cut: bool,
    ) -> crate::Result<Vec<u8>> {
        let database_id = read.database_id.as_u64();
        let tenant_id = read.tid.as_u64();
        let aggregate = read.aggregate;
        let mgr = &self.continuous_agg_mgr;
        let Some(def) = mgr.get_definition(database_id, tenant_id, aggregate) else {
            return Err(crate::Error::UndefinedObject {
                kind: "continuous aggregate",
                name: aggregate.to_string(),
            });
        };
        if def.stale {
            return Err(crate::Error::ObjectNotInPrerequisiteState {
                object: format!("continuous aggregate '{aggregate}'"),
                detail: "it is stale: its state or a source partition could not be read; \
                         drop and re-create it"
                    .into(),
            });
        }
        let layout = ColumnLayout::of(def);
        let kind = mgr
            .time_kind(database_id, tenant_id, aggregate)
            .unwrap_or(TimeKind::Millis);
        let at_snapshot = if at_cut {
            Some(self.cagg_buckets_at(read)?)
        } else {
            None
        };
        let buckets: Vec<&PartialAggregate> = match &at_snapshot {
            Some(held) => {
                let mut sorted: Vec<&PartialAggregate> = held.values().collect();
                sorted
                    .sort_by(|a, b| (a.bucket_ts, &a.group_key).cmp(&(b.bucket_ts, &b.group_key)));
                sorted
            }
            None => mgr
                .get_materialized(database_id, tenant_id, aggregate)
                .unwrap_or_default(),
        };
        let mut rows = Vec::with_capacity(buckets.len());
        for bucket in buckets {
            let mut fields = Vec::with_capacity(1 + def.group_by.len() + def.aggregates.len());
            fields.push((
                rmpv::Value::from("bucket"),
                rmpv_time_cell(kind, bucket.bucket_ts)?,
            ));
            for (column, cell) in def.group_by.iter().zip(&bucket.group_key) {
                fields.push((rmpv::Value::from(column.as_str()), group_cell_value(cell)));
            }
            for expr in &def.aggregates {
                let value = bucket.finalize(expr, &layout)?;
                fields.push((
                    rmpv::Value::from(expr.output_column.as_str()),
                    value_to_rmpv(&value),
                ));
            }
            rows.push(rmpv::Value::Map(fields));
        }
        let mut payload = Vec::new();
        rmpv::encode::write_value(&mut payload, &rmpv::Value::Array(rows)).map_err(|e| {
            crate::Error::Codec {
                detail: format!("encode rows of continuous aggregate '{aggregate}': {e}"),
            }
        })?;
        Ok(payload)
    }
}

/// The value a GROUP BY key cell renders as.
fn group_cell_value(cell: &GroupCell) -> rmpv::Value {
    match cell {
        GroupCell::Null => rmpv::Value::Nil,
        GroupCell::Int(i) => rmpv::Value::Integer((*i).into()),
        GroupCell::Float(bits) => rmpv::Value::F64(f64::from_bits(*bits)),
        GroupCell::Text(s) => rmpv::Value::String(s.as_str().into()),
        GroupCell::Decimal(_) | GroupCell::Uuid(_) | GroupCell::Bool(_) => {
            crate::util::rmpv_value::value_to_rmpv(&cell.to_value())
        }
    }
}

#[cfg(test)]
#[path = "read_aggregate_tests.rs"]
mod tests;
