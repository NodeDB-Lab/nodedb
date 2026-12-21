// SPDX-License-Identifier: BUSL-1.1

//! `TimeseriesOp::Truncate`: end every row of a timeseries collection.
//!
//! A TRUNCATE at ordinal `C` is a versioned end, not an erase:
//!
//! 1. The memtable flushes, so every row written before the truncate sits in
//!    a partition.
//! 2. Every current partition ends at `C` (`truncate_end`). A read at
//!    `S < C` still sees its rows. A current read, and a read at `S >= C`,
//!    does not. The memtable then holds only rows written after the
//!    truncate, so no read filters it.
//! 3. The collection's replay stamp names the truncate.
//! 4. The continuous aggregates over the collection reset, and their image
//!    is rewritten empty. They hold current state only, and every partition
//!    they folded ended. The image keeps its retention watermark.
//!
//! Every partition keeps its rows on disk. A purge removes a partition once
//! its end is at or below the purge horizon (`purge_timeseries_truncated_below`).
//!
//! ## The stamp a truncate leaves
//!
//! The collection stamp names this truncate. Restart replay then never
//! re-applies it: a record below its LSN that applied after it, and so sits
//! in the memtable as a current row, would be ended by a second apply. The
//! stamp is written after the partitions end. A crash between the two leaves
//! no stamp naming the truncate, so replay re-applies it, and ends the same
//! partitions: no later write applied in between, because this core ran
//! nothing else.
//!
//! A truncate that is one op of a committed record flushes the record's ops
//! before it into partitions it then ends. The record is not noted applied
//! yet, so the flush's stamp names those ops as a partial record, and the
//! collection stamp names them and the truncate itself the same way, by op
//! index, not by LSN. Restart replay skips them, and applies the ops after
//! it, a second truncate of the record included: the ops before it stay
//! ended, as they were.
//!
//! ## Inside a transaction batch
//!
//! The undo entry carries what the truncate changed: the partitions it
//! ended, the stamps and the aggregate image before it, the last-value cache
//! and the series catalog. A rollback reverses each one. The flush of step
//! 1 records its own entry before it (`TimeseriesFlushUndo`), so the
//! rollback then removes the partitions the flush filed and puts the
//! memtable and its reservation back.

use tracing::debug;

use crate::bridge::envelope::Response;
use crate::data::executor::core_loop::CoreLoop;
use crate::data::executor::handlers::transaction::undo::{TimeseriesTruncateUndo, UndoEntry};
use crate::data::executor::task::ExecutionTask;
use crate::data::executor::timeseries_checkpoint::stamp::{
    TsCollectionKey, TsReplayStamp, read_ts_stamp, write_ts_stamp,
};
use crate::engine::timeseries::last_value_cache::LastValueCache;
use crate::types::partial_record::PartialRecord;
use crate::types::replay_stamp::ReplayStamp;

use super::TimeseriesApplyMode;
use super::flush::TsFlushStamp;

/// Remove `dir` and everything below it. A missing directory is already
/// removed.
pub(in crate::data::executor) fn remove_dir_tree(dir: &std::path::Path) -> crate::Result<()> {
    match std::fs::remove_dir_all(dir) {
        Ok(()) => Ok(()),
        Err(e) if e.kind() == std::io::ErrorKind::NotFound => Ok(()),
        Err(e) => Err(crate::Error::Storage {
            engine: "timeseries".into(),
            detail: format!("remove partition directory {}: {e}", dir.display()),
        }),
    }
}

impl CoreLoop {
    /// Handle `TimeseriesOp::Truncate`. Reports the number of rows it ended.
    ///
    /// The truncate's ordinal is the one its write carries: the Calvin
    /// transaction's, else the replicated or replayed record's, else a fresh
    /// one (`ts_batch_ordinal`), as an ingest stamps its rows.
    pub(in crate::data::executor) fn execute_timeseries_truncate(
        &mut self,
        task: &ExecutionTask,
        collection: &str,
        undo_log: Option<&mut Vec<UndoEntry>>,
    ) -> Response {
        self.execute_timeseries_truncate_in_record(task, collection, undo_log, None)
    }

    /// [`Self::execute_timeseries_truncate`] for a truncate that is an op
    /// of a committed record. `before` names the record's ops before it:
    /// the flush's stamp and the truncate's stamp name them in part.
    pub(in crate::data::executor) fn execute_timeseries_truncate_in_record(
        &mut self,
        task: &ExecutionTask,
        collection: &str,
        mut undo_log: Option<&mut Vec<UndoEntry>>,
        before: Option<PartialRecord>,
    ) -> Response {
        debug!(core = self.core_id, %collection, "timeseries truncate");
        let db = task.request.database_id;
        let tid = task.request.tenant_id;
        let key = (db, tid, collection.to_string());

        // The registry is loaded lazily; load it here so the truncate ends
        // partitions written before this process started.
        if let Err(e) = self.ensure_ts_registry(tid, db, collection) {
            return self.response_error(task, e);
        }
        let now_ms = self.ingest_now_ms();
        let ordinal = self.ts_batch_ordinal(TimeseriesApplyMode::Immediate, now_ms);

        // 1. Every row written before the truncate lands in a partition.
        // Inside a transaction batch the flush records its own undo first,
        // whatever its outcome, so a rollback takes the partitions it filed
        // out and puts the memtable back.
        let flush_undo = if undo_log.is_some() {
            match self.capture_ts_flush_undo(&key) {
                Ok(undo) => Some(undo),
                Err(e) => return self.response_error(task, e),
            }
        } else {
            None
        };
        let stamped = before.map_or(TsFlushStamp::Applied, TsFlushStamp::InstallPartial);
        let flushed = self.flush_ts_collection_stamped(tid, db, collection, now_ms, stamped);
        if let (Some(log), Some(mut undo)) = (undo_log.as_deref_mut(), flush_undo) {
            self.note_ts_flush_created(&mut undo);
            log.push(UndoEntry::TimeseriesTruncateFlush(Box::new(undo)));
        }
        if let Err(e) = flushed {
            return self.response_error(task, e);
        }
        if self
            .columnar_memtables
            .get(&key)
            .is_some_and(|memtable| !memtable.is_empty())
        {
            return self.response_error(
                task,
                crate::Error::Internal {
                    detail: format!(
                        "timeseries truncate of '{collection}': the memtable still holds rows \
                         after its flush"
                    ),
                },
            );
        }

        // 2. The aggregate image leaves, so the aggregates start empty.
        let cagg_image = match self.take_cagg_image(db.as_u64(), tid.as_u64(), collection) {
            Ok(image) => image,
            Err(e) => return self.response_error(task, e),
        };

        // 3. Every current partition ends at the truncate's ordinal.
        let (ended, truncated) = match self.end_ts_partitions(&key, ordinal) {
            Ok(ended) => ended,
            Err(e) => {
                let e = self.put_back_after_failed_truncate(&key, &[], cagg_image.as_deref(), e);
                return self.response_error(task, e);
            }
        };

        // 4. The collection stamp names the truncate.
        let stamps = match self.write_truncate_stamp(&key, task.wal_lsn(), before) {
            Ok(stamps) => stamps,
            Err(e) => {
                let e = self.put_back_after_failed_truncate(&key, &ended, cagg_image.as_deref(), e);
                return self.response_error(task, e);
            }
        };

        self.continuous_agg_mgr
            .reset_for_source(db.as_u64(), tid.as_u64(), collection);
        // The reset image lands at once: it keeps the retention watermark
        // the removed image held (`raw_dropped_through`).
        if let Err(e) = self.persist_reset_cagg_image(db.as_u64(), tid.as_u64(), collection) {
            let e = match self.restore_truncate_stamps(&key, stamps) {
                Ok(()) => {
                    self.put_back_after_failed_truncate(&key, &ended, cagg_image.as_deref(), e)
                }
                Err(stamp_error) => stamp_error,
            };
            self.continuous_agg_mgr
                .reset_for_source(db.as_u64(), tid.as_u64(), collection);
            return self.response_error(task, e);
        }
        // A read below the truncate can no longer use the aggregates.
        let newest_truncate = self.ts_newest_truncate.get(&key).copied();
        self.ts_newest_truncate.insert(
            key.clone(),
            newest_truncate.map_or(ordinal, |n| n.max(ordinal)),
        );
        // The cache held the ended rows' values. An enabled cache starts
        // empty: the rows ingested from here on fill it.
        let last_value_cache = self.ts_last_value_caches.remove(&key);
        if last_value_cache.is_some() || self.last_value_cache_enabled(&key) {
            self.ts_last_value_caches
                .insert(key.clone(), LastValueCache::new());
        }
        // The catalog stays: the ended rows keep the ids it gave them, and a
        // key ingested again takes the same id. The durable copy needs no
        // rewrite.
        let series_catalog = self.ts_series_catalogs.get(&key).cloned();

        if let Some(log) = undo_log {
            log.push(UndoEntry::TimeseriesTruncate(Box::new(
                TimeseriesTruncateUndo {
                    collection_key: key,
                    ended,
                    replay_stamp: stamps.memory,
                    stamp_file: stamps.file,
                    cagg_image,
                    newest_truncate,
                    last_value_cache,
                    series_catalog,
                },
            )));
        }

        self.checkpoint_coordinator.mark_dirty(
            "timeseries",
            usize::try_from(truncated).unwrap_or(usize::MAX),
        );
        // No wipe: timeseries reads record only `Predicate` keys, which the
        // collection version bounds.
        if let Err(e) = self.note_collection_write(task, collection) {
            return self.response_error(task, e);
        }
        self.invalidate_aggregate_cache_for_collection(db.as_u64(), tid.as_u64(), collection);

        debug!(core = self.core_id, %collection, truncated, ordinal, "timeseries truncate complete");
        self.truncate_response(task, usize::try_from(truncated).unwrap_or(usize::MAX))
    }

    /// Write the collection stamp naming the truncate at `lsn`: every record
    /// this core applied, all of whose rows a partition now holds, and the
    /// truncate. Returns the stamps it replaced.
    ///
    /// A truncate that is op `k` of a committed record (`before` names the
    /// ops below `k`) is named by op, as a partial record through `k + 1`:
    /// a record can truncate a collection twice, and a name by LSN would
    /// skip the second truncate on restart once the first took effect. A
    /// standalone truncate is named by its LSN in `truncates`.
    fn write_truncate_stamp(
        &mut self,
        key: &TsCollectionKey,
        lsn: Option<crate::types::Lsn>,
        before: Option<PartialRecord>,
    ) -> crate::Result<PriorStamps> {
        let dir = self.ts_dir_of(key);
        let prior = PriorStamps {
            memory: self.ts_replay.stamps.get(key).cloned(),
            file: read_ts_stamp(&dir)?,
        };
        let stamp = match (before, lsn) {
            (Some(before), _) => {
                let through_truncate = PartialRecord {
                    lsn: before.lsn,
                    ops_through: before.ops_through.saturating_add(1),
                };
                self.ts_partial_flush_stamp(key, through_truncate)?
            }
            (None, Some(lsn)) => {
                let mut stamp = self.ts_flush_stamp(key)?;
                stamp.truncates = stamp.truncates.union(&ReplayStamp::naming(lsn.as_u64()));
                stamp
            }
            (None, None) => self.ts_flush_stamp(key)?,
        };
        std::fs::create_dir_all(&dir).map_err(|e| crate::Error::Storage {
            engine: "timeseries".into(),
            detail: format!("create collection directory {}: {e}", dir.display()),
        })?;
        write_ts_stamp(&dir, &stamp)?;
        self.ts_replay.stamps.insert(key.clone(), stamp);
        Ok(prior)
    }

    /// Put back the stamps a truncate replaced: the collection stamp file
    /// and the in-memory collection stamp.
    pub(in crate::data::executor) fn restore_truncate_stamps(
        &mut self,
        key: &TsCollectionKey,
        prior: PriorStamps,
    ) -> crate::Result<()> {
        let dir = self.ts_dir_of(key);
        match &prior.file {
            Some(stamp) => write_ts_stamp(&dir, stamp)?,
            None => match std::fs::remove_file(
                dir.join(crate::data::executor::timeseries_checkpoint::stamp::TS_STAMP_FILE),
            ) {
                Ok(()) => {}
                Err(e) if e.kind() == std::io::ErrorKind::NotFound => {}
                Err(e) => {
                    return Err(crate::Error::Storage {
                        engine: "timeseries".into(),
                        detail: format!("remove the truncate stamp in {}: {e}", dir.display()),
                    });
                }
            },
        }
        match prior.memory {
            Some(stamp) => {
                self.ts_replay.stamps.insert(key.clone(), stamp);
            }
            None => {
                self.ts_replay.stamps.remove(key);
            }
        }
        Ok(())
    }

    /// Put back what a failed truncate changed: the partitions it ended and
    /// the aggregate image it removed. Returns the error it reports.
    fn put_back_after_failed_truncate(
        &mut self,
        key: &TsCollectionKey,
        ended: &[super::truncate_end::EndedPartition],
        cagg_image: Option<&[u8]>,
        cause: crate::Error,
    ) -> crate::Error {
        let (database_id, tenant_id, collection) = key;
        let reopened = self.reopen_ts_partitions(key, ended);
        let image = match cagg_image {
            Some(bytes) => self.put_back_cagg_image(
                database_id.as_u64(),
                tenant_id.as_u64(),
                collection,
                bytes,
            ),
            None => Ok(()),
        };
        match (reopened, image) {
            (Ok(()), Ok(())) => cause,
            (reopened, image) => {
                let failures: Vec<String> = [reopened.err(), image.err()]
                    .into_iter()
                    .flatten()
                    .map(|e| e.to_string())
                    .collect();
                tracing::error!(
                    core = self.core_id,
                    %collection,
                    error = %cause,
                    put_back = ?failures,
                    "timeseries truncate failed and could not put back its changes; a restart \
                     replays the truncate"
                );
                crate::Error::Storage {
                    engine: "timeseries".into(),
                    detail: format!(
                        "truncate of '{collection}' failed ({cause}) and putting back its \
                         changes failed ({}); a restart replays the truncate",
                        failures.join("; ")
                    ),
                }
            }
        }
    }

    /// Write the image of `root` right after a truncate reset its
    /// aggregates. A quarantined root keeps no image write, as everywhere.
    fn persist_reset_cagg_image(
        &mut self,
        database_id: u64,
        tenant_id: u64,
        root: &str,
    ) -> crate::Result<()> {
        if self
            .continuous_agg_mgr
            .is_quarantined(database_id, tenant_id, root)
        {
            return Ok(());
        }
        self.persist_cagg_image(database_id, tenant_id, root)
    }

    /// The newest TRUNCATE ordinal of `key`: the one this process applied,
    /// or the newest end a partition carries. `None` for a collection never
    /// truncated.
    pub(in crate::data::executor) fn ts_newest_truncate_of(
        &self,
        key: &TsCollectionKey,
    ) -> Option<i64> {
        let ended = self.ts_registries.get(key).and_then(|registry| {
            registry
                .iter()
                .filter_map(|(_, entry)| entry.meta.ended_at)
                .max()
        });
        self.ts_newest_truncate.get(key).copied().max(ended)
    }

    /// The directory of the collection `key`.
    pub(in crate::data::executor) fn ts_dir_of(&self, key: &TsCollectionKey) -> std::path::PathBuf {
        super::paths::ts_collection_dir(&self.data_dir, key.0.as_u64(), key.1.as_u64(), &key.2)
    }
}

/// The stamps a truncate replaced, which its undo puts back.
#[derive(Debug, Clone, Default)]
pub(in crate::data::executor) struct PriorStamps {
    /// The in-memory collection stamp.
    pub memory: Option<TsReplayStamp>,
    /// The collection directory's own stamp file.
    pub file: Option<TsReplayStamp>,
}

#[cfg(test)]
#[path = "truncate_tests.rs"]
mod tests;
