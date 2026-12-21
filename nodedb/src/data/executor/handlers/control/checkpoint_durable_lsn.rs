// SPDX-License-Identifier: BUSL-1.1

//! Per-engine durable-LSN contributors for the coordinated checkpoint.
//!
//! One method per engine whose state is memory-only with the WAL as its ONLY
//! other durable copy. Each flushes its engine and answers the single question
//! `execute_checkpoint` folds into the LSN it reports:
//!
//! > what is the highest LSN whose effects on this engine are recoverable
//! > WITHOUT the WAL?
//!
//! They share one shape, and it is the shape the data-loss bug came from
//! violating. On success the engine's `*_durable_lsn` advances to the flushed
//! point and that point is returned. On FAILURE the error is surfaced — logged
//! at `warn` naming the clamp it caused, never swallowed — and the LAST-KNOWN
//! durable LSN is returned instead of the checkpoint floor. The reported LSN authorises
//! `WalManager::truncate_before` to unlink segments below it, so a flush that
//! failed must never widen that authority over the very state it failed to
//! write. Clamping costs WAL growth until the next cycle succeeds; not clamping
//! costs the data.
//!
//! Every engine whose flush can fail now has a contributor here. The one engine
//! with state on this core and NO contributor is full-text search, and it needs
//! none: `InvertedIndex` is not flushed at all, because it is not memory-only.
//! Both of its write paths (`index_document`, `index_document_in_txn`) write
//! POSTINGS / DOC_LENGTHS / DOC_TERMS / STATS straight into the same redb `Database` the
//! `sparse` engine commits to — bypassing the LSM memtable precisely so the
//! index is atomic with the document write. redb commits durably, so an FTS
//! write at or below the floor is already on stable storage in a store that
//! is not the WAL. There is nothing to flush and therefore nothing to clamp.

use tracing::warn;

use crate::data::executor::core_loop::CoreLoop;
use crate::types::Lsn;

impl CoreLoop {
    /// Flush the KV engine and return the LSN it is durable through.
    ///
    /// `KvEngine` is pure in-memory state with no redb store behind it, so
    /// before its checkpoint existed the WAL held the only copy of every KV row
    /// and truncation destroyed it outright.
    pub(super) fn checkpoint_kv_durable_lsn(&mut self) -> Lsn {
        match self.checkpoint_kv_engines() {
            Ok(lsn) => {
                self.floors.kv_durable_lsn = lsn;
                lsn
            }
            Err(e) => {
                warn!(
                    core = self.core_id,
                    error = %e,
                    clamped_to = self.floors.kv_durable_lsn.as_u64(),
                    watermark = self.watermark.as_u64(),
                    "KV checkpoint flush failed; clamping this core's checkpoint LSN to the \
                     last LSN KV is durable through so WAL truncation cannot delete the only \
                     copy of unflushed KV state"
                );
                self.floors.kv_durable_lsn
            }
        }
    }

    /// Flush the sparse-vector indexes and return the LSN they are durable
    /// through.
    ///
    /// Same shape as KV — in-memory indexes whose only durable copy is the
    /// `SparseVectorPut` / `SparseVectorDelete` records. Clamping here keeps the
    /// segments holding the records this flush failed to write out.
    pub(super) fn checkpoint_sparse_vector_durable_lsn(&mut self) -> Lsn {
        match self.checkpoint_sparse_vector_indexes() {
            Ok(lsn) => {
                self.floors.sparse_vector_durable_lsn = lsn;
                lsn
            }
            Err(e) => {
                warn!(
                    core = self.core_id,
                    error = %e,
                    clamped_to = self.floors.sparse_vector_durable_lsn.as_u64(),
                    watermark = self.watermark.as_u64(),
                    "sparse vector checkpoint flush failed; clamping this core's checkpoint \
                     LSN to the last LSN the sparse-vector indexes are durable through so \
                     WAL truncation cannot delete the only copy of unflushed sparse-vector \
                     state"
                );
                self.floors.sparse_vector_durable_lsn
            }
        }
    }

    /// Flush the sync idempotency gate and return the LSN it is durable through.
    ///
    /// Guards a different failure from the other two: the gate's only other
    /// durable copy is the `SyncSeqAdvance` records, and deleting those does not
    /// lose a row — it resets every high-watermark to zero, after which frames a
    /// producer has already had applied and acknowledged are admitted and
    /// applied AGAIN.
    pub(super) fn checkpoint_sync_hwm_durable_lsn(&mut self) -> Lsn {
        match self.checkpoint_sync_hwm() {
            Ok(lsn) => {
                self.floors.sync_hwm_durable_lsn = lsn;
                lsn
            }
            Err(e) => {
                warn!(
                    core = self.core_id,
                    error = %e,
                    clamped_to = self.floors.sync_hwm_durable_lsn.as_u64(),
                    watermark = self.watermark.as_u64(),
                    "sync HWM checkpoint flush failed; clamping this core's checkpoint LSN \
                     to the last LSN the idempotency gate is durable through so WAL \
                     truncation cannot delete the SyncSeqAdvance records that are its only \
                     other copy — losing them re-applies already-acknowledged sync frames"
                );
                self.floors.sync_hwm_durable_lsn
            }
        }
    }

    /// Flush the columnar engines and return the LSN they are durable through.
    ///
    /// Columnar is memory-only on BOTH halves: `columnar_engines` holds the live
    /// memtable, PK index and delete bitmaps, and `columnar_flushed_segments`
    /// holds the encoded bytes of every flushed segment in a `HashMap` that was
    /// never written to disk. Neither has a store behind it, so before this
    /// checkpoint the WAL was the only copy of every columnar row while columnar
    /// writes advanced the watermark that authorised deleting it.
    ///
    /// Clamping matters more here than for the engines above, because columnar
    /// replay is not idempotent: `ColumnarOp::Update` is delete-old-PK +
    /// insert-new-row, so a record whose WAL copy is gone cannot be rebuilt
    /// from any other source. Which records replay is the generation's replay
    /// stamp, not this LSN.
    pub(super) fn checkpoint_columnar_durable_lsn(&mut self) -> Lsn {
        match self.checkpoint_columnar_engines() {
            Ok(lsn) => {
                self.floors.columnar_durable_lsn = lsn;
                lsn
            }
            Err(e) => {
                warn!(
                    core = self.core_id,
                    error = %e,
                    clamped_to = self.floors.columnar_durable_lsn.as_u64(),
                    watermark = self.watermark.as_u64(),
                    "columnar checkpoint flush failed; clamping this core's checkpoint LSN \
                     to the last LSN the columnar engines are durable through so WAL \
                     truncation cannot delete the only copy of unflushed columnar rows — \
                     both the live memtables and the flushed segment bytes held only in \
                     memory"
                );
                self.floors.columnar_durable_lsn
            }
        }
    }

    /// Flush the CSR graph node labels and return the LSN they are durable
    /// through.
    ///
    /// Narrower than the engines above: graph EDGES are durable without this,
    /// committed to the redb `EdgeStore` at apply time and rebuilt into the CSR
    /// from it in `CoreLoop::open`. The node-label bitset is the part with no
    /// store behind it, so a `GraphNodeLabelSet` record is its only durable
    /// copy while a label write advances the watermark that authorised deleting
    /// it. Its failure is quiet: the node and its edges come back, only the
    /// label is gone, so `MATCH (a:Person)` silently stops matching a node it
    /// matched before the restart.
    pub(super) fn checkpoint_graph_label_durable_lsn(&mut self) -> Lsn {
        match self.checkpoint_graph_labels() {
            Ok(lsn) => {
                self.floors.graph_label_durable_lsn = lsn;
                lsn
            }
            Err(e) => {
                warn!(
                    core = self.core_id,
                    error = %e,
                    clamped_to = self.floors.graph_label_durable_lsn.as_u64(),
                    watermark = self.watermark.as_u64(),
                    "graph node-label checkpoint flush failed; clamping this core's \
                     checkpoint LSN to the last LSN the labels are durable through so WAL \
                     truncation cannot delete the GraphNodeLabelSet records that are \
                     their only other copy"
                );
                self.floors.graph_label_durable_lsn
            }
        }
    }

    /// Flush the array engine and return the LSN it is durable through.
    ///
    /// Unlike the engines above this writes no checkpoint file of its own: the
    /// array engine's durable form IS its on-disk segments, and
    /// `checkpoint_array_engines` calls the same `ArrayEngine::flush` an
    /// `ARRAY_FLUSH` does. The bug it closes is that the flush was reachable
    /// ONLY by that explicit command, so every cell written since the last one a
    /// user happened to run sat in a memory-only memtable while its `ArrayPut`
    /// records were truncated out from under it.
    pub(super) fn checkpoint_array_durable_lsn(&mut self) -> Lsn {
        match self.checkpoint_array_engines() {
            Ok(lsn) => {
                self.floors.array_durable_lsn = lsn;
                lsn
            }
            Err(e) => {
                warn!(
                    core = self.core_id,
                    error = %e,
                    clamped_to = self.floors.array_durable_lsn.as_u64(),
                    watermark = self.watermark.as_u64(),
                    "array checkpoint flush failed; clamping this core's checkpoint LSN \
                     to the last LSN the array engine is durable through so WAL \
                     truncation cannot delete the only copy of cells still held in a \
                     memory-only memtable"
                );
                self.floors.array_durable_lsn
            }
        }
    }

    /// Flush the timeseries memtables and return the LSN they are durable
    /// through.
    ///
    /// Writes no checkpoint file either: like the array engine, timeseries
    /// already has a durable form — the L1 partitions `flush_ts_collection`
    /// encodes — and a boot path that reads them back (`load_ts_registries`).
    /// The bug it closes is that the only things that ever called that flush
    /// were the ingest path's 64 MiB threshold and a 5-second idle timer, so a
    /// collection ingesting steadily below the threshold kept every row of the
    /// last idle window in a memory-only memtable while the checkpoint deleted
    /// the `TimeseriesBatch` records that were their only copy.
    pub(super) fn checkpoint_ts_durable_lsn(&mut self) -> Lsn {
        let lsn = self.checkpoint_ts_memtables_durable_lsn();
        // Continuous-aggregate images are not part of the reported LSN: the
        // partitions are their source, and retention writes an image before
        // it removes one. Writing them here bounds the refold work after a
        // restart. A failed write keeps its root dirty and files a report.
        self.persist_dirty_cagg_images();
        lsn
    }

    fn checkpoint_ts_memtables_durable_lsn(&mut self) -> Lsn {
        match self.checkpoint_timeseries_memtables() {
            Ok(lsn) => {
                self.floors.ts_durable_lsn = lsn;
                lsn
            }
            Err(e) => {
                warn!(
                    core = self.core_id,
                    error = %e,
                    clamped_to = self.floors.ts_durable_lsn.as_u64(),
                    watermark = self.watermark.as_u64(),
                    "timeseries checkpoint flush failed; clamping this core's checkpoint LSN \
                     to the last LSN the timeseries engine is durable through so WAL \
                     truncation cannot delete the only copy of rows still held in a \
                     memory-only memtable"
                );
                self.floors.ts_durable_lsn
            }
        }
    }

    /// Flush the vector indexes and return the LSN they are durable through.
    ///
    /// Narrower than KV, and narrower than it looks. Most of the HNSW has a
    /// genuine rebuild behind it: `rebuild_vector_indexes_from_store` re-indexes
    /// every document of every `CREATE VECTOR INDEX` collection from the durable
    /// redb `sparse` store at boot, so a vector that arrived inside a document
    /// comes back with or without this checkpoint.
    ///
    /// What that rebuild cannot see is a vector that never was a document.
    /// `VectorOp::Insert` carries `(vector, dim, field, surrogate, pk_bytes)`
    /// and writes only into `vector_collections`; no row lands in `sparse`, so
    /// the boot scan finds nothing to re-index. For those vectors the checkpoint
    /// file and the `VectorOp::Insert` records are the only two copies, which is
    /// exactly the KV situation and takes the KV answer.
    ///
    /// The coordinator's dirty-page counter is settled here rather than by the
    /// caller because only this arm knows the flush actually landed: a failed
    /// flush wrote nothing and must leave the pages dirty so the next
    /// maintenance tick retries them.
    pub(super) fn checkpoint_vector_durable_lsn(&mut self) -> Lsn {
        match self.checkpoint_vector_indexes() {
            Ok(outcome) => {
                self.checkpoint_coordinator
                    .record_flush("vector", outcome.files_written);
                self.floors.vector_durable_lsn = outcome.durable_lsn;
                outcome.durable_lsn
            }
            Err(e) => {
                warn!(
                    core = self.core_id,
                    error = %e,
                    clamped_to = self.floors.vector_durable_lsn.as_u64(),
                    watermark = self.watermark.as_u64(),
                    "vector checkpoint flush failed; clamping this core's checkpoint LSN to \
                     the last LSN the vector indexes are durable through so WAL truncation \
                     cannot delete the VectorOp::Insert records that are the only other copy \
                     of every vector written without a document behind it"
                );
                self.floors.vector_durable_lsn
            }
        }
    }

    /// Flush the CRDT tenant engines and return the LSN they are durable
    /// through.
    ///
    /// The purest form of the KV shape: `TenantCrdtEngine` is in-memory
    /// `LoroDoc`s with no store of any kind behind them, restored at boot ONLY
    /// by `load_crdt_checkpoints` plus the WAL deltas above it. Its failure is
    /// quiet in the way the graph labels' is — nothing errors at read time. The
    /// documents come back at the version of the last checkpoint that actually
    /// landed, and every edit made since it is simply not there.
    pub(super) fn checkpoint_crdt_durable_lsn(&mut self) -> Lsn {
        match self.checkpoint_crdt_engines() {
            Ok(outcome) => {
                self.checkpoint_coordinator
                    .record_flush("crdt", outcome.files_written);
                self.floors.crdt_durable_lsn = outcome.durable_lsn;
                outcome.durable_lsn
            }
            Err(e) => {
                warn!(
                    core = self.core_id,
                    error = %e,
                    clamped_to = self.floors.crdt_durable_lsn.as_u64(),
                    watermark = self.watermark.as_u64(),
                    "CRDT checkpoint flush failed; clamping this core's checkpoint LSN to the \
                     last LSN the CRDT engines are durable through so WAL truncation cannot \
                     delete the delta records that are the only other copy of the Loro state \
                     this flush failed to write"
                );
                self.floors.crdt_durable_lsn
            }
        }
    }

    /// Flush the spatial R-trees and return the LSN they are durable through.
    ///
    /// Scoped, like the graph labels, to the half with no rebuild independent of
    /// this file. `spatial_indexes` is fed by two paths:
    /// `index_columnar_geometry_columns` for a columnar-family (`engine='spatial'`)
    /// collection, whose entries `restore_columnar_geometry_indexes` re-derives
    /// from the rows the columnar checkpoint restored; and `apply_point_put_spatial`
    /// for a DOCUMENT collection's geometry field.
    ///
    /// A document collection's entries ARE rebuilt at boot — the same
    /// `apply_point_put_spatial` side-effect runs on the WAL redo path, so every
    /// document `Put` still in the WAL re-indexes into the R-tree. But nothing
    /// re-derives them from the redb `sparse` store, so once the WAL is truncated
    /// below a row's `Put` this checkpoint is that row's only surviving R-tree
    /// copy. The reported LSN gates that truncation, so for the document half this
    /// checkpoint and the un-truncated `Put` records are the only two copies and
    /// the reported LSN must respect that.
    ///
    /// No dirty-page accounting here, unlike the vector and CRDT arms: no write
    /// handler marks a "spatial" engine dirty, so the coordinator does not track
    /// one and has no counter for a flush to work off. Reporting a flush against
    /// an engine nothing ever marks dirty would be bookkeeping with no reader.
    pub(super) fn checkpoint_spatial_durable_lsn(&mut self) -> Lsn {
        match self.checkpoint_spatial_indexes() {
            Ok(outcome) => {
                self.floors.spatial_durable_lsn = outcome.durable_lsn;
                outcome.durable_lsn
            }
            Err(e) => {
                warn!(
                    core = self.core_id,
                    error = %e,
                    clamped_to = self.floors.spatial_durable_lsn.as_u64(),
                    watermark = self.watermark.as_u64(),
                    "spatial checkpoint flush failed; clamping this core's checkpoint LSN to \
                     the last LSN the R-trees are durable through so WAL truncation cannot \
                     delete the only other copy of the geometry entries this flush failed to \
                     write — losing them stops spatial predicates matching rows a full scan \
                     still returns"
                );
                self.floors.spatial_durable_lsn
            }
        }
    }
}

#[cfg(test)]
#[path = "checkpoint_durable_lsn_tests.rs"]
mod tests;
