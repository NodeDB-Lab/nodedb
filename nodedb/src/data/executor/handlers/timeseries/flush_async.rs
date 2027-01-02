// SPDX-License-Identifier: BUSL-1.1

//! Non-blocking offloaded multi-partition timeseries flush hooks (#790).

use crate::data::executor::core_loop::CoreLoop;
use crate::data::executor::core_loop::ts_flush_worker::{TsFlushDone, TsFlushJob};
use crate::data::executor::timeseries_checkpoint::schema::write_ts_schema;
use crate::data::executor::timeseries_checkpoint::stamp::TsCollectionKey;
use crate::engine::timeseries::interval_split::{gather_bucket, split_by_interval};
use crate::types::{DatabaseId, TenantId};

use super::flush::TsPartitionFold;

/// Minimum bucket count before offloading staging to the background worker.
pub(super) const ASYNC_BUCKET_THRESHOLD: usize = 4;

impl CoreLoop {
    /// Offload a large multi-interval flush of `collection` to this core's
    /// background `std::thread` staging worker.
    ///
    /// Returns `Ok(true)` if the flush was offloaded (the caller must NOT
    /// run a synchronous flush for it now). Returns `Ok(false)` when the
    /// collection is empty, already has a flush in flight, has fewer than
    /// `ASYNC_BUCKET_THRESHOLD` buckets, or the worker queue is full.
    pub(in crate::data::executor) fn try_offload_ts_flush(
        &mut self,
        tid: TenantId,
        database_id: DatabaseId,
        collection: &str,
        now_ms: i64,
    ) -> crate::Result<bool> {
        let key = (database_id, tid, collection.to_string());
        if self.ts_replay.flush_worker.has_pending(&key) {
            return Ok(true);
        }
        let segment_dir = super::paths::ts_collection_dir(
            &self.data_dir,
            database_id.as_u64(),
            tid.as_u64(),
            collection,
        );
        if super::flush_commit::has_uninstalled_flush(&segment_dir)? {
            self.roll_forward_ts_flush(&key, now_ms)?;
        }
        let Some(mt) = self.columnar_memtables.get(&key) else {
            return Ok(false);
        };
        if mt.is_empty() {
            return Ok(false);
        }
        let interval = self.ts_partition_interval(&key)?;
        let view = mt.flush_view();
        let buckets = split_by_interval(&view, &interval);
        if buckets.len() < ASYNC_BUCKET_THRESHOLD {
            return Ok(false);
        }
        let stamp = self.ts_flush_stamp(&key)?;
        let flush_wal_lsn = stamp.rows.highest();
        std::fs::create_dir_all(&segment_dir).map_err(|e| crate::Error::Storage {
            engine: "timeseries".into(),
            detail: format!("create collection dir {}: {e}", segment_dir.display()),
        })?;
        write_ts_schema(&segment_dir, mt.schema())?;
        self.persist_ts_series_catalog(&key)?;

        let mut owned = Vec::with_capacity(buckets.len());
        for bucket in &buckets {
            owned.push((bucket.interval_ms(), gather_bucket(&view, bucket)?));
        }
        let job = TsFlushJob {
            key: key.clone(),
            segment_dir,
            now_ms,
            fold: TsPartitionFold::Now,
            flush_wal_lsn,
            stamp,
            kek: self.segment_keks.ts_segment_kek.clone(),
            buckets: owned,
        };
        match self.ts_replay.flush_worker.try_submit(job) {
            Ok(()) => {
                tracing::debug!(
                    core = self.core_id,
                    collection,
                    buckets = buckets.len(),
                    "offloaded multi-partition timeseries flush"
                );
                Ok(true)
            }
            Err(_) => Ok(false),
        }
    }

    /// Install any completed offloaded flushes without blocking `tick()`.
    pub(in crate::data::executor) fn poll_ts_flush_completions(&mut self) {
        while let Some(done) = self.ts_replay.flush_worker.try_pop_done() {
            if let Err(e) = self.finish_offloaded_ts_flush(done) {
                // Restart the idle cooldown so maintenance retries without
                // requiring a new INSERT (#795).
                self.last_ts_ingest = Some(std::time::Instant::now());
                tracing::error!(
                    core = self.core_id,
                    error = %e,
                    "offloaded timeseries flush failed; memtable retained for retry"
                );
            }
        }
    }

    /// Wait for any in-flight offloaded flush of `key` and install it.
    pub(in crate::data::executor) fn drain_pending_ts_flush(
        &mut self,
        key: &TsCollectionKey,
    ) -> crate::Result<()> {
        let Some(done) = self.ts_replay.flush_worker.wait_for(key) else {
            return Ok(());
        };
        self.finish_offloaded_ts_flush(done)
    }

    /// Wait for any in-flight offloaded flush of `key` and discard its
    /// completion so a dropped/cleared collection cannot revive in-memory
    /// state or race with directory removal. Any parked refresh cut is
    /// answered with `CollectionNotFound` and fenced tasks are re-queued.
    pub(in crate::data::executor) fn discard_pending_ts_flush(&mut self, key: &TsCollectionKey) {
        let _ = self.ts_replay.flush_worker.wait_for(key);
        let (parked_cut, fenced) = self.ts_replay.flush_worker.release_cut(key);
        if let Some(cut_waiter) = parked_cut {
            let err = crate::Error::CollectionNotFound {
                tenant_id: key.1,
                collection: cut_waiter.root,
            };
            let resp = self.response_error(&cut_waiter.task, err);
            self.complete_run(cut_waiter.task, false, resp);
        }
        for task in fenced {
            self.task_queue.push(task);
        }
    }

    fn finish_offloaded_ts_flush(&mut self, done: TsFlushDone) -> crate::Result<()> {
        let key = done.key;
        let result = match done.result {
            Ok(committed) => {
                // Filesystem renames, directory fsyncs, and manifest unlink
                // already completed on the worker thread (#790).
                self.apply_installed_flush(&key, committed, done.now_ms, done.fold);
                Ok(())
            }
            Err(e) => Err(e),
        };
        let (parked_cut, fenced) = self.ts_replay.flush_worker.release_cut(&key);
        if let Some(cut_waiter) = parked_cut {
            let cut_result = result
                .as_ref()
                .map_err(|e| crate::Error::Storage {
                    engine: "timeseries".into(),
                    detail: e.to_string(),
                })
                .and_then(|()| {
                    self.finish_cagg_refresh_cut(
                        key.0,
                        key.1,
                        &cut_waiter.root,
                        &cut_waiter.cut,
                        cut_waiter.now_ms,
                    )
                });
            let resp = match cut_result {
                Ok(()) => self.response_ok(&cut_waiter.task),
                Err(e) => self.response_error(&cut_waiter.task, e),
            };
            self.complete_run(cut_waiter.task, false, resp);
        }
        for task in fenced {
            self.task_queue.push(task);
        }
        result
    }
}

#[cfg(test)]
#[path = "flush_async_tests.rs"]
mod tests;
