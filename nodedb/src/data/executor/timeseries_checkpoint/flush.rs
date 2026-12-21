// SPDX-License-Identifier: BUSL-1.1

//! The coordinated checkpoint's timeseries contributor.

use tracing::{info, warn};

use crate::data::executor::core_loop::CoreLoop;
use crate::types::{DatabaseId, Lsn, TenantId};

impl CoreLoop {
    /// Flush every timeseries memtable on this core to an L1 partition and
    /// return the LSN the timeseries engine is now durable through.
    ///
    /// Returns `Ok(floor)` only once every collection's partition — columns,
    /// symbol dictionaries, sparse index, and the `partition.meta` that commits
    /// them — has landed. Any failure returns `Err`; the caller must then clamp
    /// the reported checkpoint LSN to the last LSN timeseries was known durable
    /// through, so a failed flush costs WAL growth instead of the rows it could
    /// not write.
    ///
    /// One collection's failure does not abandon the others: every collection is
    /// flushed and the first error is reported at the end. The reported LSN is
    /// clamped either way, so stopping early would buy nothing and cost the
    /// healthy collections their durability — and, with a persistently broken
    /// collection, cost it on every cycle from then on.
    ///
    /// Collections with no memtable on this core are not skipped state: a core
    /// only ever ingested rows into memtables it created, so a collection absent
    /// from `columnar_memtables` has nothing here to lose. Its partitions are on
    /// disk and its registry is rebuilt at boot by `load_ts_registries`.
    pub(in crate::data::executor) fn checkpoint_timeseries_memtables(
        &mut self,
    ) -> crate::Result<Lsn> {
        let durable_through = self.checkpoint_floor();

        // Collected first: `flush_ts_collection` takes `&mut self`, so the
        // memtable-map iterator cannot stay borrowed across the loop. Empty
        // memtables are filtered out here rather than flushed as no-ops so the
        // `flushed` count reports what actually reached disk.
        let pending: Vec<(DatabaseId, TenantId, String)> = self
            .columnar_memtables
            .iter()
            .filter(|(_, mt)| !mt.is_empty())
            .map(|(k, _)| k.clone())
            .collect();
        if pending.is_empty() {
            return Ok(durable_through);
        }

        // The continuous-aggregate hook the flush fires needs a wall-clock
        // watermark. The checkpoint is not a Calvin epoch, so there is no
        // deterministic timestamp to take — and none is needed: `on_flush` uses
        // it only to timestamp the aggregate's refresh watermark, never as row
        // data.
        // no-determinism: aggregate refresh timing, not replicated row state
        let now_ms = std::time::SystemTime::now()
            .duration_since(std::time::UNIX_EPOCH)
            .map(|d| d.as_millis() as i64)
            .unwrap_or(0);

        let mut flushed = 0usize;
        let mut first_error: Option<crate::Error> = None;
        for (db, tid, collection) in &pending {
            match self.flush_ts_collection(*tid, *db, collection, now_ms) {
                Ok(()) => flushed += 1,
                Err(e) => {
                    // Every failure is logged where it happened; only the first
                    // is returned, since one clamp is all the caller can apply.
                    warn!(
                        core = self.core_id,
                        collection = %collection,
                        error = %e,
                        "timeseries checkpoint flush failed for one collection; continuing \
                         with the rest and clamping this core's checkpoint LSN"
                    );
                    if first_error.is_none() {
                        first_error = Some(e);
                    }
                }
            }
        }
        if let Some(e) = first_error {
            return Err(e);
        }

        info!(
            core = self.core_id,
            collections = pending.len(),
            flushed,
            durable_through_lsn = durable_through.as_u64(),
            "timeseries checkpoint flushed"
        );
        Ok(durable_through)
    }
}

#[cfg(test)]
#[path = "flush_tests.rs"]
mod tests;
