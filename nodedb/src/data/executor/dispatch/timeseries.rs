// SPDX-License-Identifier: BUSL-1.1

//! Dispatch for TimeseriesOp variants (scan, ingest).

use crate::bridge::envelope::Response;
use nodedb_physical::physical_plan::TimeseriesOp;

use crate::data::executor::core_loop::CoreLoop;
use crate::data::executor::handlers::timeseries::{TimeseriesIngestExec, TimeseriesScanParams};
use crate::data::executor::task::ExecutionTask;

impl CoreLoop {
    pub(super) fn dispatch_timeseries(
        &mut self,
        task: &ExecutionTask,
        op: &TimeseriesOp,
    ) -> Response {
        match op {
            // `projection` is not destructured: the raw scan emits every
            // stored column and the aggregate branch derives its own column
            // set from GROUP BY, the aggregates, and the predicates.
            TimeseriesOp::Scan {
                collection,
                time_range,
                projection: _,
                limit,
                filters,
                sort_keys,
                bucket_interval_ms,
                group_by,
                aggregates,
                gap_fill,
                computed_columns,
                rls_filters,
                system_time,
                valid_at_ms,
                having,
                tiering,
                output_columns,
            } => self.execute_timeseries_scan(TimeseriesScanParams {
                task,
                tid: task.request.tenant_id,
                collection: collection.as_str(),
                time_range: *time_range,
                limit: *limit,
                filters,
                rls_filters,
                sort_keys,
                bucket_interval_ms: *bucket_interval_ms,
                group_by,
                aggregates,
                gap_fill,
                computed_columns,
                system_time: *system_time,
                valid_at_ms: *valid_at_ms,
                having,
                tiering: tiering.as_ref(),
                output_columns,
            }),

            TimeseriesOp::Ingest {
                collection,
                payload,
                format,
                wal_lsn,
                surrogates: _,
                provenance,
                rls_write_check,
                returning,
                rls_filters,
            } => self.execute_timeseries_ingest(TimeseriesIngestExec {
                task,
                tid: task.request.tenant_id,
                collection: collection.as_str(),
                payload,
                format,
                // The envelope LSN wins: SQL/ILP planners leave the plan's copy
                // `None`, and a stamp of 0 there would defeat replay's dedup gate.
                wal_lsn: task.wal_lsn().map(|lsn| lsn.as_u64()).or(*wal_lsn),
                provenance: provenance.as_ref(),
                mode: crate::data::executor::handlers::timeseries::TimeseriesApplyMode::Immediate,
                rls_write_check,
                returning: returning.as_ref(),
                rls_filters,
            }),

            TimeseriesOp::ResolveIngest(inner) => {
                self.execute_timeseries_resolve_ingest(task, inner)
            }

            TimeseriesOp::Truncate {
                collection,
                restart_identity: _,
            } => self.execute_timeseries_truncate(task, collection.as_str(), None),

            TimeseriesOp::RefreshAggregate { collection, cut } => {
                self.execute_cagg_refresh_cut(task, collection.as_str(), cut)
            }

            TimeseriesOp::Partitions { collection, action } => {
                self.execute_ts_partitions(task, collection.as_str(), *action)
            }

            TimeseriesOp::ReadAggregate {
                collection,
                aggregate,
                system_time,
            } => self.execute_ts_read_aggregate(task, collection.as_str(), aggregate, *system_time),
        }
    }
}

#[cfg(test)]
#[path = "timeseries_tests.rs"]
mod tests;
