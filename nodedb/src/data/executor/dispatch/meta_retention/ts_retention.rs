// SPDX-License-Identifier: BUSL-1.1

//! `MetaOp::EnforceTimeseriesRetention`: drop a timeseries collection's
//! expired partitions.

use std::collections::HashSet;

use nodedb_physical::physical_plan::AggregateIncarnation;

use crate::bridge::envelope::Response;
use crate::data::executor::core_loop::CoreLoop;
use crate::data::executor::handlers::timeseries::TimeseriesApplyMode;
use crate::data::executor::task::ExecutionTask;

/// Whether a partition's rows all lie before `cutoff`, on any replica.
///
/// A flush splits one interval's rows at a local moment. So a partition with an
/// interval expires once the whole interval ended, whatever its own rows reach.
fn event_time_expired(min_ts: i64, max_ts: i64, interval_ms: u64, cutoff: i64) -> bool {
    match i64::try_from(interval_ms) {
        Ok(interval) if interval > 0 => {
            min_ts
                .div_euclid(interval)
                .saturating_add(1)
                .saturating_mul(interval)
                <= cutoff
        }
        Ok(_) | Err(_) => max_ts < cutoff,
    }
}

impl CoreLoop {
    /// `MetaOp::EnforceTimeseriesRetention`: drop partitions older than
    /// `decided_ms - max_age_ms`, the cutoff every replica applies at this log
    /// position.
    ///
    /// The memtable flushes first, so a row past the cutoff never stays on one
    /// replica after it left another.
    ///
    /// A bitemporal collection expires on `max_system_ts`, a partition's newest
    /// write. A replica's flush moments decide which rows share a partition. So a
    /// row past the cutoff can leave one replica while another holds it beside a
    /// newer row. Every row newer than the cutoff stays on every replica, and the
    /// held row leaves at the first pass whose cutoff passes its partition's
    /// newest write.
    ///
    /// `aggregates` lists the continuous aggregates the catalog roots at
    /// `collection`. An expiring partition folds into each of them before it
    /// is removed, so the pass is refused, and nothing removed, while one of
    /// them is not registered on this core yet. The entry's re-delivery retries.
    pub(in crate::data::executor::dispatch) fn meta_enforce_timeseries_retention(
        &mut self,
        task: &ExecutionTask,
        collection: &str,
        max_age_ms: i64,
        decided_ms: i64,
        aggregates: &[AggregateIncarnation],
    ) -> Response {
        let unregistered = aggregates.iter().find(|agg| {
            !self.continuous_agg_mgr.is_registered_at(
                task.request.database_id.as_u64(),
                task.request.tenant_id.as_u64(),
                &agg.name,
                agg.incarnation,
            )
        });
        if let Some(agg) = unregistered {
            return self.response_error(
                task,
                crate::Error::ObjectNotInPrerequisiteState {
                    object: format!("continuous aggregate '{}'", agg.name),
                    detail: format!(
                        "retention of '{collection}' waits until continuous aggregate '{}' \
                         registers on this core; the next pass retries",
                        agg.name
                    ),
                },
            );
        }
        // A committed merge finishes first: until it does, its sources are
        // still on disk beside the merged partition.
        let merge_key = (
            task.request.database_id,
            task.request.tenant_id,
            collection.to_string(),
        );
        if let Err(e) = self.roll_forward_ts_merge(&merge_key) {
            return self.response_error(task, e);
        }
        if let Err(e) = self.flush_ts_collection(
            task.request.tenant_id,
            task.request.database_id,
            collection,
            decided_ms,
        ) {
            return self.response_error(task, e);
        }
        let now_ms = decided_ms;
        let cutoff = now_ms.saturating_sub(max_age_ms);
        let mut deleted = 0usize;
        let ts_base = crate::data::executor::handlers::timeseries::paths::ts_collection_dir(
            &self.data_dir,
            task.request.database_id.as_u64(),
            task.request.tenant_id.as_u64(),
            collection,
        );

        let bitemporal = self.is_bitemporal(
            task.request.database_id.as_u64(),
            task.request.tenant_id.as_u64(),
            collection,
        );

        let ts_key = (
            task.request.database_id,
            task.request.tenant_id,
            collection.to_string(),
        );
        let expired: Vec<(
            crate::engine::timeseries::partition_registry::PartitionKey,
            String,
            i64,
        )> = self
            .ts_registries
            .get(&ts_key)
            .map(|registry| {
                registry
                    .iter()
                    .filter(|(_, e)| {
                        let expired = if bitemporal && e.meta.max_system_ts > 0 {
                            nodedb_types::ordinal_to_ms(e.meta.max_system_ts) < cutoff
                        } else {
                            event_time_expired(
                                e.meta.min_ts,
                                e.meta.max_ts,
                                e.meta.interval_ms,
                                cutoff,
                            )
                        };
                        expired && e.meta.state != nodedb_types::timeseries::PartitionState::Deleted
                    })
                    .map(|(key, e)| (key.clone(), e.dir_name.clone(), e.meta.max_ts))
                    .collect()
            })
            .unwrap_or_default();
        // The collection directory's stamp must name every record of the
        // partitions removed below, or replay re-appends the ones the WAL
        // still holds. Nothing is removed until it does.
        if !expired.is_empty()
            && let Err(e) = self.persist_ts_collection_stamp(&ts_key)
        {
            return self.response_error(task, e);
        }
        // Every continuous aggregate rooted here holds the expiring
        // partitions, and its image says so on disk, before any is removed.
        // The image is then the only copy of those rows, so nothing is
        // removed until it is written.
        let database_id = task.request.database_id.as_u64();
        let tenant_id = task.request.tenant_id.as_u64();
        if !expired.is_empty() {
            let expiring: HashSet<String> = expired.iter().map(|(_, dir, _)| dir.clone()).collect();
            let dropped_through = expired
                .iter()
                .map(|(_, _, max_ts)| *max_ts)
                .max()
                .unwrap_or(i64::MIN);
            if let Err(e) = self.fold_expiring_partitions(
                database_id,
                tenant_id,
                collection,
                &expiring,
                dropped_through,
                now_ms,
            ) {
                return self.response_error(task, e);
            }
        }
        let mut removed: Vec<String> = Vec::new();
        if let Some(registry) = self.ts_registries.get_mut(&ts_key) {
            for (partition_key, dir_name, _) in expired {
                let partition_path = ts_base.join(&dir_name);
                if partition_path.exists()
                    && let Err(e) = std::fs::remove_dir_all(&partition_path)
                {
                    tracing::warn!(
                        path = %partition_path.display(),
                        error = %e,
                        "failed to delete expired partition"
                    );
                    continue;
                }
                registry.mark_deleted(&partition_key);
                removed.push(dir_name);
                deleted += 1;
            }

            if deleted > 0 {
                tracing::info!(
                    collection,
                    deleted,
                    max_age_ms,
                    "retention enforcement complete"
                );
            }
        }

        if !removed.is_empty() {
            self.release_ts_partitions(
                task.request.database_id,
                task.request.tenant_id,
                collection,
                &removed,
            );
            self.continuous_agg_mgr
                .forget_partitions(database_id, tenant_id, collection, &removed);
            self.persist_dirty_cagg_images();
        }

        // A last-value read below this ordinal finds the evicted series gone
        // and refuses rather than answer without them. The ordinal comes from
        // the leader's clock read, so every replica records one eviction.
        let evict_ordinal = self.ts_batch_ordinal(TimeseriesApplyMode::Replay, now_ms);
        if let Some(lvc) = self.ts_last_value_caches.get_mut(&ts_key) {
            let evicted = lvc.evict_older_than(cutoff, evict_ordinal);
            if !evicted.is_empty() {
                tracing::debug!(
                    collection,
                    evicted = evicted.len(),
                    "evicted stale LVC entries"
                );
                // The catalog keeps the evicted series. A key's id depends on
                // every key the catalog holds, and a replica's own flush moment
                // decides which series this pass evicts. Forgetting one would
                // give a later key different ids on two replicas. Only a
                // replicated drop or purge removes a catalog.
            }
        }

        let payload = (deleted as u64).to_le_bytes().to_vec();
        self.response_with_payload(task, payload)
    }
}

#[cfg(test)]
#[path = "ts_retention_tests.rs"]
mod tests;
