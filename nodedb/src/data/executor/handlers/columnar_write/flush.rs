// SPDX-License-Identifier: BUSL-1.1

//! Post-insert memtable flush: encodes the columnar memtable to a segment
//! once the flush threshold is reached, retains the segment bytes and their
//! surrogate sidecar in memory, then drains the memtable.
//!
//! The segment encodes from the memtable in place. The memtable drains only
//! after the segment bytes are retained. An encode error leaves every row in
//! the memtable, so the rows stay readable and the next flush retries them.

use nodedb_columnar::memtable::DICT_ENCODE_MAX_CARDINALITY;
use nodedb_columnar::{ColumnarError, MutationEngine, SegmentWriter};
use nodedb_types::Surrogate;
use nodedb_wal::crypto::WalEncryptionKey;

use crate::bridge::envelope::{ErrorCode, Response};
use crate::data::executor::core_loop::CoreLoop;
use crate::data::executor::task::ExecutionTask;

/// What one memtable flush moved to a segment.
#[derive(Debug, PartialEq, Eq)]
pub(in crate::data::executor) struct FlushedMemtable {
    /// The segment id the memtable rows now live under.
    pub segment_id: u64,
    /// The number of rows the segment holds. `0` when the memtable was empty
    /// and no segment was written.
    pub row_count: usize,
}

/// Encode `engine`'s memtable to a segment, hand the segment bytes and the
/// index-aligned row surrogates to `retain`, then drain the memtable and
/// remap its rows to the new segment id.
///
/// An encode error returns before `retain` runs and before the drain, so the
/// memtable keeps every row. An empty memtable writes no segment.
pub(in crate::data::executor) fn flush_memtable_to_segment(
    engine: &mut MutationEngine,
    writer: &SegmentWriter,
    kek: Option<&WalEncryptionKey>,
    retain: impl FnOnce(Vec<u8>, Vec<Option<Surrogate>>),
) -> Result<FlushedMemtable, ColumnarError> {
    let segment_id = engine.next_segment_id();
    let row_count = engine.memtable().row_count();
    if row_count > 0 {
        // Dictionary encoding rewrites low-cardinality string columns in
        // place. The memtable reads a dictionary column like a plain one, so
        // the rows stay readable if the encode below fails.
        engine
            .memtable_mut()
            .try_dict_encode_columns(DICT_ENCODE_MAX_CARDINALITY);
        let memtable = engine.memtable();
        let bytes = writer.write_segment(memtable.schema(), memtable.columns(), row_count, kek)?;
        // The surrogates are index-aligned with the memtable rows the segment
        // holds. `on_memtable_flushed` below clears them.
        retain(bytes, engine.memtable_surrogates().to_vec());
        engine.memtable_mut().drain();
    }
    engine.on_memtable_flushed(segment_id)?;
    Ok(FlushedMemtable {
        segment_id,
        row_count,
    })
}

impl CoreLoop {
    /// Flush the columnar memtable at `engine_key` to a segment if the
    /// flush threshold has been reached. No-op otherwise.
    ///
    /// An encode error fails the write with the memtable rows intact. The
    /// write's rows are applied and logged, so the error is `Internal`, which
    /// the write funnel treats as a write that can have landed.
    pub(in crate::data::executor) fn flush_columnar_memtable_if_needed(
        &mut self,
        task: &ExecutionTask,
        engine_key: &(nodedb_types::DatabaseId, crate::types::TenantId, String),
        collection: &str,
    ) -> Result<(), Response> {
        let Some(engine) = self.columnar_engines.get_mut(engine_key) else {
            return Err(self.response_error(
                task,
                ErrorCode::Internal {
                    detail: "columnar engine missing after insert loop".into(),
                },
            ));
        };
        if !engine.should_flush() {
            return Ok(());
        }

        let writer = SegmentWriter::new(
            nodedb_columnar::writer::PROFILE_PLAIN,
            nodedb_mem::ScopedMemory::new(
                self.governor.clone(),
                engine_key.0,
                engine_key.1,
                nodedb_mem::EngineId::Columnar,
            ),
        );
        let kek = self.segment_keks.columnar_segment_kek.as_ref();
        let flushed_segments = &mut self.columnar_flushed_segments;
        let flushed_surrogates = &mut self.columnar_flushed_surrogates;
        // Lockstep invariant: `retain` pushes to BOTH maps for the same key in
        // the same order, so the segment-bytes Vec and the surrogate sidecar
        // stay equal-length and index-aligned (outer index == segment index,
        // segment_id == index + 1). An encode error pushes to neither.
        let outcome = flush_memtable_to_segment(engine, &writer, kek, |bytes, surrogates| {
            flushed_segments
                .entry(engine_key.clone())
                .or_default()
                .push(bytes);
            flushed_surrogates
                .entry(engine_key.clone())
                .or_default()
                .push(surrogates);
        });

        match outcome {
            Ok(flushed) => {
                tracing::debug!(
                    core = self.core_id,
                    %collection,
                    new_segment_id = flushed.segment_id,
                    row_count = flushed.row_count,
                    "columnar memtable flushed and segment bytes retained in memory"
                );
                Ok(())
            }
            Err(e) => {
                tracing::error!(
                    core = self.core_id,
                    %collection,
                    error = %e,
                    "columnar memtable flush failed; the rows stay in the memtable"
                );
                Err(self.response_error(
                    task,
                    ErrorCode::Internal {
                        detail: format!(
                            "columnar memtable flush of '{collection}' failed, \
                             the rows stay in the memtable: {e}"
                        ),
                    },
                ))
            }
        }
    }
}

#[cfg(test)]
#[path = "flush_tests.rs"]
mod tests;
