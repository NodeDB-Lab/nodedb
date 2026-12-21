// SPDX-License-Identifier: BUSL-1.1

//! Compaction trigger for `ArrayEngine`.

use nodedb_array::types::ArrayId;

use super::compaction::{CompactionMerger, CompactionPicker};
use super::engine::{ArrayEngine, ArrayEngineResult};

impl ArrayEngine {
    /// Run compaction on the array if the picker chooses one. Returns
    /// `true` if a merge happened.
    ///
    /// `retention_horizon` is the system-time ordinal the array's audit
    /// retention keeps history back to. A merge with a horizon collapses
    /// every version its inputs supersede at or below it and keeps the
    /// version visible at it. `None` keeps every tile version.
    pub fn maybe_compact(
        &mut self,
        id: &ArrayId,
        retention_horizon: Option<i64>,
    ) -> ArrayEngineResult<bool> {
        let plan = match CompactionPicker::pick(self.store(id)?) {
            Some(p) => p,
            None => return Ok(false),
        };
        // Take the output name from the store's monotonic allocator, the same
        // one the flush path draws from, so a later flush can never be handed
        // the compacted segment's name and rename over a live file. A merge
        // that then fails only burns the number; a gap in the sequence costs
        // nothing, a reused number costs the segment.
        let output_id = self.store_mut(id)?.allocate_segment_id();
        let store = self.store(id)?;
        let out = CompactionMerger::run(
            store,
            &plan.inputs,
            output_id,
            plan.output_level,
            retention_horizon,
        )?;
        let store = self.store_mut(id)?;
        let removed = out.removed.clone();
        store.replace_segments(&removed, vec![out.segment_ref])?;
        store.persist_manifest()?;
        for old in removed {
            // Best-effort unlink — the manifest is already authoritative.
            let _ = store.unlink_segment(&old);
        }
        Ok(true)
    }
}

#[cfg(test)]
#[path = "compact_tests.rs"]
mod tests;
