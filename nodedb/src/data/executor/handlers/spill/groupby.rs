// SPDX-License-Identifier: BUSL-1.1

//! Spill-to-disk manager for the schemaless GROUP BY aggregation path.
//!
//! Uses `String`-keyed `GroupState` accumulators, spilling to temp files when
//! the in-memory group count exceeds `cap` or the memory governor signals
//! pressure. All spill runs are k-way merged at `finalize()` time via
//! [`super::core::SpillCore`].
//!
//! # Composite sub-group keys
//!
//! When the caller has an outer + sub-group structure it flattens the keys
//! using ASCII Unit Separator (U+001F, byte 0x1F) as a delimiter:
//! `format!("{outer}\x1F{sub}")`.  U+001F cannot appear in JSON-encoded
//! string values, so the composite key is unambiguous.  `finalize()` returns
//! the flat map; the caller is responsible for splitting on `\x1F` to
//! reconstruct the outer/sub structure.

use std::collections::HashMap;
use std::mem;
use std::path::PathBuf;

use nodedb_mem::ScopedMemory;

use super::core::SpillCore;
use crate::data::executor::handlers::accum::GroupState;
use nodedb_physical::physical_plan::AggregateSpec;

/// Spill-to-disk manager for the schemaless GROUP BY path.
pub(in crate::data::executor::handlers) struct GroupBySpiller {
    core: SpillCore<String, GroupState>,
    in_mem: HashMap<String, GroupState>,
    cap: usize,
    memory: Option<ScopedMemory>,
    /// One token per charged increment, all held for the run's lifetime. A
    /// single token would cover only the newest slice, leaving the rest of
    /// the map allocated but invisible to every budget layer.
    reservations: Vec<nodedb_mem::ReservationToken>,
    /// Bytes the tokens above hold, kept level with `bytes_estimate`.
    reserved_bytes: usize,
    /// Resident footprint of `in_mem`: one `GroupState` plus its key per group.
    bytes_estimate: usize,
    feed_counter: u64,
}

impl GroupBySpiller {
    pub(in crate::data::executor::handlers) fn new(
        spill_dir: PathBuf,
        cap: usize,
        memory: Option<ScopedMemory>,
    ) -> crate::Result<Self> {
        Ok(Self {
            core: SpillCore::new(spill_dir)?,
            in_mem: HashMap::new(),
            cap: cap.max(1),
            memory,
            reservations: Vec::new(),
            reserved_bytes: 0,
            bytes_estimate: 0,
            feed_counter: 0,
        })
    }

    #[cfg(test)]
    pub(in crate::data::executor::handlers) fn spilled_runs(&self) -> u64 {
        self.core.spilled_runs
    }

    /// [`Self::feed_keyed`] with no representative key values.
    #[cfg(test)]
    pub(in crate::data::executor::handlers) fn feed(
        &mut self,
        key: String,
        aggregates: &[AggregateSpec],
        doc: &[u8],
        crs: &nodedb_crs::CrsContext<'_>,
    ) -> crate::Result<()> {
        self.feed_keyed(key, Vec::new(), aggregates, doc, crs)
    }

    /// Feed one document into the accumulator for the given group key.
    /// `key_values` are the row's typed key values. A group a row opens keeps
    /// them as its representative, stamped with the feed order, so the
    /// earliest row in input order wins across spilled runs.
    ///
    /// Triggers a disk spill when the in-memory map is full or governor
    /// pressure is detected (checked every 10 000 feeds).
    pub(in crate::data::executor::handlers) fn feed_keyed(
        &mut self,
        key: String,
        key_values: Vec<nodedb_types::Value>,
        aggregates: &[AggregateSpec],
        doc: &[u8],
        crs: &nodedb_crs::CrsContext<'_>,
    ) -> crate::Result<()> {
        self.feed_counter += 1;

        if self.feed_counter.is_multiple_of(10_000) {
            self.charge_map_growth()?;
        }

        if let Some(state) = self.in_mem.get_mut(&key) {
            state.feed(aggregates, doc, crs)?;
        } else {
            if self.in_mem.len() >= self.cap {
                self.spill_current_run()?;
            }
            let key_len = key.len();
            let mut state = GroupState::with_key(aggregates, self.feed_counter, key_values)?;
            state.feed(aggregates, doc, crs)?;
            self.in_mem.insert(key, state);
            self.bytes_estimate = self
                .bytes_estimate
                .saturating_add(mem::size_of::<GroupState>() + key_len);
        }

        Ok(())
    }

    /// Charge the bytes `in_mem` gained since the last charge.
    ///
    /// A denial means the budget is exhausted, so the run spills to disk and
    /// the released tokens hand the bytes back.
    fn charge_map_growth(&mut self) -> crate::Result<()> {
        let shortfall = self.bytes_estimate.saturating_sub(self.reserved_bytes);
        if shortfall == 0 {
            return Ok(());
        }
        let Some(mem_scope) = self.memory.clone() else {
            return Ok(());
        };
        match mem_scope.reserve(shortfall) {
            Ok(token) => {
                self.reservations.push(token);
                self.reserved_bytes = self.reserved_bytes.saturating_add(shortfall);
                Ok(())
            }
            Err(_) => self.spill_current_run(),
        }
    }

    fn spill_current_run(&mut self) -> crate::Result<()> {
        if self.in_mem.is_empty() {
            return Ok(());
        }
        self.core.flush_run(self.in_mem.drain())?;
        self.bytes_estimate = 0;
        self.reserved_bytes = 0;
        self.reservations.clear();
        Ok(())
    }

    /// Merge all spill runs and remaining in-memory groups into a consolidated
    /// `HashMap<String, GroupState>`.
    pub(in crate::data::executor::handlers) fn finalize(
        mut self,
    ) -> crate::Result<HashMap<String, GroupState>> {
        self.core
            .merge(&mut self.in_mem, self.cap, |dst, src| dst.merge_from(src))
    }
}

#[cfg(test)]
#[path = "groupby_tests.rs"]
mod tests;
