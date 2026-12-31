// SPDX-License-Identifier: BUSL-1.1

//! Stage and commit the partitions of one flush whose rows span several
//! intervals.
//!
//! Uses `ColumnarSegmentWriter::write_partition_staged` (`sync_parent_dir: false`)
//! to collapse per-file `fsync_directory` barriers and stages buckets in
//! parallel across a bounded `std::thread::scope` pool when a flush spans
//! multiple intervals (#790).

use std::path::Path;

use nodedb_types::timeseries::PartitionMeta;
use nodedb_wal::crypto::WalEncryptionKey;

use crate::data::executor::timeseries_checkpoint::stamp::{
    TS_STAMP_FILE, TsReplayStamp, encode_ts_stamp,
};
use crate::engine::timeseries::columnar_memtable::{ColumnarDrainResult, ColumnarFlushView};
use crate::engine::timeseries::columnar_segment::{ColumnarSegmentWriter, StagedPartitionOptions};
use crate::engine::timeseries::interval_split::{IntervalBucket, gather_bucket};

use super::flush_commit::{FlushManifest, FlushMove, commit_flush, pending_name, remove_staged};
use super::flush_rollforward::{CommittedFlush, CommittedPartition};

/// Parallel staging threads capped per multi-bucket flush.
const MAX_STAGE_WORKERS: usize = 4;
/// Minimum bucket count before spawning scoped staging threads.
const PARALLEL_STAGE_THRESHOLD: usize = 4;

/// The flush and the collection directory it writes into.
pub(in crate::data::executor) struct BucketFlush<'a> {
    pub segment_dir: &'a Path,
    pub view: &'a ColumnarFlushView<'a>,
    pub buckets: &'a [IntervalBucket],
    pub stamp: &'a TsReplayStamp,
    pub flush_wal_lsn: u64,
    pub kek: Option<&'a WalEncryptionKey>,
}

/// Stage every bucket and commit the flush. Returns the committed flush,
/// not yet installed.
pub(in crate::data::executor) fn stage_and_commit(
    flush: BucketFlush<'_>,
) -> crate::Result<CommittedFlush> {
    let BucketFlush {
        segment_dir,
        view,
        buckets,
        stamp,
        flush_wal_lsn,
        kek,
    } = flush;
    let mut owned = Vec::with_capacity(buckets.len());
    for bucket in buckets {
        let rows = gather_bucket(view, bucket)?;
        owned.push((bucket.interval_ms(), rows));
    }
    stage_and_commit_owned(segment_dir, owned, stamp, flush_wal_lsn, kek)
}

/// Stage pre-gathered owned buckets (callable from the background flush worker
/// without borrowing `CoreLoop` or `ColumnarMemtable`) and commit `flush.commit`.
pub(in crate::data::executor) fn stage_and_commit_owned(
    segment_dir: &Path,
    buckets: Vec<(u64, ColumnarDrainResult)>,
    stamp: &TsReplayStamp,
    flush_wal_lsn: u64,
    kek: Option<&WalEncryptionKey>,
) -> crate::Result<CommittedFlush> {
    remove_staged(segment_dir)?;
    let flush_id = format!("{flush_wal_lsn:016x}");
    let stamp_bytes = encode_ts_stamp(segment_dir, stamp)?;
    let writer = ColumnarSegmentWriter::new(segment_dir);

    let ctx = StageCtx {
        writer: &writer,
        segment_dir,
        flush_id: &flush_id,
        stamp_bytes: &stamp_bytes,
        flush_wal_lsn,
        kek,
    };
    let staged_metas = stage_buckets_bounded(&ctx, &buckets)?;
    // Ensure every staged `pending-*` directory entry is durable in
    // `segment_dir` before `flush.commit` references it.
    nodedb_wal::segment::fsync_directory(segment_dir).map_err(|e| crate::Error::Storage {
        engine: "timeseries".into(),
        detail: format!("fsync segment dir {}: {e}", segment_dir.display()),
    })?;

    let mut moves = Vec::with_capacity(buckets.len());
    let mut partitions = Vec::with_capacity(buckets.len());
    for ((index, (_, rows)), meta) in buckets.into_iter().enumerate().zip(staged_metas) {
        let pending = pending_name(&flush_id, index);
        let installed = super::flush::unique_partition_name(
            segment_dir,
            rows.min_ts,
            rows.max_ts,
            flush_wal_lsn,
        )?;
        moves.push(FlushMove {
            pending,
            installed: installed.clone(),
        });
        partitions.push(CommittedPartition {
            name: installed,
            meta,
            rows,
        });
    }

    let manifest = FlushManifest { moves };
    commit_flush(segment_dir, &manifest)?;
    Ok(CommittedFlush {
        manifest,
        partitions,
        stamp: stamp.clone(),
    })
}

struct StageCtx<'a> {
    writer: &'a ColumnarSegmentWriter,
    segment_dir: &'a Path,
    flush_id: &'a str,
    stamp_bytes: &'a [u8],
    flush_wal_lsn: u64,
    kek: Option<&'a WalEncryptionKey>,
}

fn stage_one_bucket(
    ctx: &StageCtx<'_>,
    index: usize,
    interval_ms: u64,
    rows: &ColumnarDrainResult,
) -> crate::Result<PartitionMeta> {
    let pending = pending_name(ctx.flush_id, index);
    let pending_dir = ctx.segment_dir.join(&pending);
    ctx.writer
        .write_partition_staged(
            &pending,
            &rows.view(),
            interval_ms,
            ctx.flush_wal_lsn,
            ctx.kek,
            StagedPartitionOptions {
                extra_file: Some((TS_STAMP_FILE, ctx.stamp_bytes)),
                sync_parent_dir: false,
            },
        )
        .map_err(|e| crate::Error::Storage {
            engine: "timeseries".into(),
            detail: format!("stage partition {}: {e}", pending_dir.display()),
        })
}

fn stage_buckets_bounded(
    ctx: &StageCtx<'_>,
    buckets: &[(u64, ColumnarDrainResult)],
) -> crate::Result<Vec<PartitionMeta>> {
    if buckets.len() < PARALLEL_STAGE_THRESHOLD {
        let mut metas = Vec::with_capacity(buckets.len());
        for (index, (interval_ms, rows)) in buckets.iter().enumerate() {
            metas.push(stage_one_bucket(ctx, index, *interval_ms, rows)?);
        }
        return Ok(metas);
    }

    let workers = MAX_STAGE_WORKERS.min(buckets.len());
    let chunk_size = buckets.len().div_ceil(workers);
    let indexed: Vec<(usize, &(u64, ColumnarDrainResult))> = buckets.iter().enumerate().collect();

    let chunk_results: Vec<crate::Result<Vec<PartitionMeta>>> = std::thread::scope(|scope| {
        let handles: Vec<_> = indexed
            .chunks(chunk_size)
            .map(|chunk| {
                scope.spawn(move || {
                    let mut local = Vec::with_capacity(chunk.len());
                    for &(index, (interval_ms, rows)) in chunk {
                        local.push(stage_one_bucket(ctx, index, *interval_ms, rows)?);
                    }
                    Ok(local)
                })
            })
            .collect();

        handles
            .into_iter()
            .map(|h| match h.join() {
                Ok(res) => res,
                Err(_) => Err(crate::Error::Internal {
                    detail: "timeseries bucket staging worker panicked".to_owned(),
                }),
            })
            .collect()
    });

    let mut metas = Vec::with_capacity(buckets.len());
    for chunk in chunk_results {
        metas.extend(chunk?);
    }
    Ok(metas)
}
