// SPDX-License-Identifier: BUSL-1.1

//! The committed-redo step every vector replay arm runs before its write.
//!
//! In the validate pass the arm refuses a write whose vectors do not fit the
//! existing index, claims the sub-record, and writes nothing. In the install
//! pass it records the write's undo (`capture_vector_write_undo`) and the
//! sync high-water mark its provenance advances, then writes. Restart replay
//! writes with neither.

use nodedb_physical::physical_plan::VectorWriteTargets;
use nodedb_types::Surrogate;
use nodedb_types::sync::wire::SyncProvenance;

use super::core_loop::CoreLoop;
use super::handlers::transaction::undo::vector_write::VectorWriteTarget;
use super::handlers::vector_direct_row::VectorIndexKey;

/// One vector write a replayed record carries.
pub(in crate::data::executor) struct RedoVectorWrite<'a> {
    pub index_key: &'a VectorIndexKey,
    pub tid: u64,
    pub collection: &'a str,
    /// The dimension of the write's vectors, `0` when it carries none.
    pub dim: usize,
    pub surrogates: &'a [Surrogate],
    pub ids: &'a [u32],
    /// Whether the write stores sidecar rows (a vector-primary write).
    pub sidecars: bool,
}

impl CoreLoop {
    /// Run the committed-redo step before a vector write. Returns whether the
    /// arm writes: `false` in the validate pass, and when the install could
    /// not read the write's pre-image (the error is kept on the apply).
    pub(in crate::data::executor) fn redo_vector_prelude(
        &mut self,
        write: RedoVectorWrite<'_>,
        provenance: Option<&SyncProvenance>,
        record_lsn: u64,
    ) -> bool {
        self.prepare_vector_redo_prelude(write.index_key, write.collection, write.dim, record_lsn)
            && self.capture_vector_redo_undo(write, provenance)
    }

    /// Validate `dim` against any existing index at `index_key` and claim the
    /// sub-record during the validate pass. Returns `false` when the caller
    /// must not write.
    pub(in crate::data::executor) fn prepare_vector_redo_prelude(
        &mut self,
        index_key: &VectorIndexKey,
        collection: &str,
        dim: usize,
        record_lsn: u64,
    ) -> bool {
        if !self.applying_committed_redo() {
            return true;
        }
        if dim != 0
            && let Some(existing) = self.vector_collections.get(index_key)
            && existing.dim() != dim
        {
            let index_dim = existing.dim();
            self.replay_record_unapplied(
                "vector",
                "dim",
                record_lsn,
                &format!("record for '{collection}' has dim {dim}, the index has dim {index_dim}"),
            );
            return false;
        }
        !self.claim_for_validation()
    }

    /// Record the pre-image undo of `write` during a committed-redo install
    /// pass. Returns `false` when capturing the pre-image failed.
    pub(in crate::data::executor) fn capture_vector_redo_undo(
        &mut self,
        write: RedoVectorWrite<'_>,
        provenance: Option<&SyncProvenance>,
    ) -> bool {
        if !self.recording_redo_undo() {
            return true;
        }
        let captured = self
            .capture_vector_write_undo(VectorWriteTarget {
                index_key: write.index_key,
                tid: write.tid,
                collection: write.collection,
                surrogates: write.surrogates,
                ids: write.ids,
                sidecars: write.sidecars,
            })
            .map(|undo| std::iter::once(undo).chain(self.capture_sync_hwm_undo(provenance)));
        self.record_redo_capture(captured)
    }

    /// [`Self::redo_vector_prelude`] for a vector-primary write that names
    /// its rows by `targets`. The rows are resolved the way the handler
    /// resolves them. A resolution error is kept on the apply.
    pub(in crate::data::executor) fn redo_vector_targets_prelude(
        &mut self,
        write: RedoVectorTargets<'_>,
        record_lsn: u64,
    ) -> bool {
        if !self.applying_committed_redo() {
            return true;
        }
        let surrogates = match self.resolve_vector_direct_targets(
            write.index_key.0.as_u64(),
            write.tid,
            write.collection,
            write.targets,
        ) {
            Ok(surrogates) => surrogates,
            Err(error) => {
                self.replay_record_unapplied(
                    "vector",
                    "resolve_targets",
                    record_lsn,
                    &format!("rows of '{}' do not resolve: {error:?}", write.collection),
                );
                return false;
            }
        };
        self.redo_vector_prelude(
            RedoVectorWrite {
                index_key: write.index_key,
                tid: write.tid,
                collection: write.collection,
                dim: write.dim,
                surrogates: &surrogates,
                ids: &[],
                sidecars: true,
            },
            None,
            record_lsn,
        )
    }
}

/// A vector-primary write that names its rows by [`VectorWriteTargets`].
pub(in crate::data::executor) struct RedoVectorTargets<'a> {
    pub index_key: &'a VectorIndexKey,
    pub tid: u64,
    pub collection: &'a str,
    /// The dimension of the write's vector, `0` when it carries none.
    pub dim: usize,
    pub targets: &'a VectorWriteTargets,
}
