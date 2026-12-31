// SPDX-License-Identifier: BUSL-1.1

//! Per-core background thread for multi-partition timeseries flush staging and
//! filesystem installation (#790).
//!
//! Strictly `std::thread` + bounded `std::sync::mpsc` (zero tokio in Data Plane).
//! Heavy `encode -> write -> sync_data -> flush.commit -> install_flush` work
//! runs off the Data Plane reactor so unrelated collections continue serving
//! SPSC requests uninterrupted while a multi-interval flush stages and renames.

use std::collections::{HashMap, HashSet, VecDeque};
use std::path::PathBuf;
use std::sync::mpsc::{self, Receiver, SyncSender, TryRecvError, TrySendError};
use std::thread::JoinHandle;

use nodedb_physical::physical_plan::RefreshCut;
use nodedb_wal::crypto::WalEncryptionKey;

use crate::data::executor::handlers::timeseries::flush::TsPartitionFold;
use crate::data::executor::handlers::timeseries::flush_commit::install_flush;
use crate::data::executor::handlers::timeseries::{CommittedFlush, stage_and_commit_owned};
use crate::data::executor::task::ExecutionTask;
use crate::data::executor::timeseries_checkpoint::stamp::{TsCollectionKey, TsReplayStamp};
use crate::engine::timeseries::columnar_memtable::ColumnarDrainResult;

/// Bounded queue depth per Data Plane core.
pub(in crate::data::executor) const TS_FLUSH_QUEUE_CAPACITY: usize = 16;

/// Owned snapshot of a multi-bucket flush dispatched to the worker thread.
pub(in crate::data::executor) struct TsFlushJob {
    pub key: TsCollectionKey,
    pub segment_dir: PathBuf,
    pub now_ms: i64,
    pub fold: TsPartitionFold,
    pub flush_wal_lsn: u64,
    pub stamp: TsReplayStamp,
    pub kek: Option<WalEncryptionKey>,
    pub buckets: Vec<(u64, ColumnarDrainResult)>,
}

/// Completed staging + filesystem install result returned to the owning core.
pub(in crate::data::executor) struct TsFlushDone {
    pub key: TsCollectionKey,
    pub now_ms: i64,
    pub fold: TsPartitionFold,
    pub result: crate::Result<CommittedFlush>,
}

/// A `TimeseriesOp::RefreshAggregate` task waiting for its offloaded flush.
pub(in crate::data::executor) struct PendingTsCaggCut {
    pub task: ExecutionTask,
    pub root: String,
    pub cut: RefreshCut,
    pub now_ms: i64,
}

/// Per-core bounded worker handle for offloaded multi-bucket timeseries flushes.
#[derive(Default)]
pub(in crate::data::executor) struct TsFlushWorker {
    tx: Option<SyncSender<TsFlushJob>>,
    rx: Option<Receiver<TsFlushDone>>,
    handle: Option<JoinHandle<()>>,
    /// Collections currently executing on the worker thread.
    in_flight: HashSet<TsCollectionKey>,
    /// Completions received while draining a different collection.
    ready: VecDeque<TsFlushDone>,
    /// Parked refresh-cut tasks waiting for their collection's offloaded flush.
    pending_cuts: HashMap<TsCollectionKey, PendingTsCaggCut>,
    /// Per-collection queues of tasks fenced while that collection's cut flushes.
    fenced_tasks: HashMap<TsCollectionKey, Vec<ExecutionTask>>,
}

impl TsFlushWorker {
    /// Whether `key` has an offloaded flush currently running or awaiting install.
    pub(in crate::data::executor) fn has_pending(&self, key: &TsCollectionKey) -> bool {
        self.in_flight.contains(key) || self.ready.iter().any(|d| &d.key == key)
    }

    /// Park a `RefreshAggregate` cut task and fence only its collection `key`.
    pub(in crate::data::executor) fn park_cut(
        &mut self,
        key: TsCollectionKey,
        cut: PendingTsCaggCut,
    ) {
        self.fenced_tasks.entry(key.clone()).or_default();
        self.pending_cuts.insert(key, cut);
    }

    /// Whether `key` is currently fenced behind an offloaded refresh cut.
    pub(in crate::data::executor) fn is_fenced(&self, key: &TsCollectionKey) -> bool {
        self.fenced_tasks.contains_key(key)
    }

    /// Queue `task` behind `key`'s active refresh-cut fence.
    pub(in crate::data::executor) fn push_fenced(
        &mut self,
        key: &TsCollectionKey,
        task: ExecutionTask,
    ) {
        if let Some(queue) = self.fenced_tasks.get_mut(key) {
            queue.push(task);
        }
    }

    /// Remove and return the parked cut and any fenced tasks for `key`.
    pub(in crate::data::executor) fn release_cut(
        &mut self,
        key: &TsCollectionKey,
    ) -> (Option<PendingTsCaggCut>, Vec<ExecutionTask>) {
        let cut = self.pending_cuts.remove(key);
        let fenced = self.fenced_tasks.remove(key).unwrap_or_default();
        (cut, fenced)
    }

    /// Ensure the background thread is spawned, returning `false` if spawn failed.
    fn ensure_spawned(&mut self) -> bool {
        if self.tx.is_some() && self.rx.is_some() {
            return true;
        }
        let (job_tx, job_rx) = mpsc::sync_channel::<TsFlushJob>(TS_FLUSH_QUEUE_CAPACITY);
        let (done_tx, done_rx) = mpsc::channel::<TsFlushDone>();
        let spawn = std::thread::Builder::new()
            .name("nodedb-ts-flush".to_owned())
            .spawn(move || {
                while let Ok(job) = job_rx.recv() {
                    let result = stage_and_commit_owned(
                        &job.segment_dir,
                        job.buckets,
                        &job.stamp,
                        job.flush_wal_lsn,
                        job.kek.as_ref(),
                    )
                    .and_then(|committed| {
                        // Perform all filesystem renames, directory fsyncs, and
                        // manifest unlink on the worker thread so the Data Plane
                        // core only runs the fast in-memory install step (#790).
                        install_flush(&job.segment_dir, &committed.manifest)?;
                        Ok(committed)
                    });
                    let done = TsFlushDone {
                        key: job.key,
                        now_ms: job.now_ms,
                        fold: job.fold,
                        result,
                    };
                    if done_tx.send(done).is_err() {
                        break;
                    }
                }
            });
        match spawn {
            Ok(handle) => {
                self.tx = Some(job_tx);
                self.rx = Some(done_rx);
                self.handle = Some(handle);
                true
            }
            Err(e) => {
                tracing::warn!(error = %e, "ts flush worker spawn failed; falling back to sync flush");
                false
            }
        }
    }

    /// Try to enqueue `job` without blocking.
    pub(in crate::data::executor) fn try_submit(
        &mut self,
        job: TsFlushJob,
    ) -> Result<(), Box<TsFlushJob>> {
        if self.has_pending(&job.key) || !self.ensure_spawned() {
            return Err(Box::new(job));
        }
        let key = job.key.clone();
        let Some(tx) = self.tx.as_ref() else {
            return Err(Box::new(job));
        };
        match tx.try_send(job) {
            Ok(()) => {
                self.in_flight.insert(key);
                Ok(())
            }
            Err(TrySendError::Full(job)) | Err(TrySendError::Disconnected(job)) => {
                Err(Box::new(job))
            }
        }
    }

    /// Pop one finished job without blocking.
    pub(in crate::data::executor) fn try_pop_done(&mut self) -> Option<TsFlushDone> {
        if let Some(done) = self.ready.pop_front() {
            self.in_flight.remove(&done.key);
            return Some(done);
        }
        let rx = self.rx.as_ref()?;
        match rx.try_recv() {
            Ok(done) => {
                self.in_flight.remove(&done.key);
                Some(done)
            }
            Err(TryRecvError::Empty) | Err(TryRecvError::Disconnected) => None,
        }
    }

    /// Block until `target`'s pending flush finishes and return its completion.
    pub(in crate::data::executor) fn wait_for(
        &mut self,
        target: &TsCollectionKey,
    ) -> Option<TsFlushDone> {
        if let Some(pos) = self.ready.iter().position(|d| &d.key == target) {
            let done = self.ready.remove(pos)?;
            self.in_flight.remove(&done.key);
            return Some(done);
        }
        while self.in_flight.contains(target) {
            let rx = self.rx.as_ref()?;
            let Ok(done) = rx.recv() else {
                self.in_flight.remove(target);
                return None;
            };
            if &done.key == target {
                self.in_flight.remove(&done.key);
                return Some(done);
            }
            self.in_flight.remove(&done.key);
            self.ready.push_back(done);
        }
        None
    }
}

impl Drop for TsFlushWorker {
    fn drop(&mut self) {
        self.tx.take();
        if let Some(handle) = self.handle.take() {
            let _ = handle.join();
        }
    }
}
