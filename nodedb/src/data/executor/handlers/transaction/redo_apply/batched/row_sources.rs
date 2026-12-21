// SPDX-License-Identifier: BUSL-1.1

//! A record's row-source groups, held in tiered maps that spill.
//!
//! The lookup answers as `crate::wal::RowSourceIndex` answers: a row's own
//! group, else its collection's whole-collection group. A later group of
//! the same row or collection replaces an earlier one.

use crate::data::executor::handlers::spill::run::BlockReader;
use crate::data::executor::handlers::spill::tiered::{SpillSpace, TieredMap};
use crate::event::EventSource;
use crate::wal::RedoRowSource;

/// The row-source groups of one record.
#[derive(Default)]
pub(in crate::data::executor::handlers::transaction::redo_apply) struct HeldRowSources {
    /// `(collection, row)` to the row's source, as its WAL code.
    rows: TieredMap<(String, String), u8>,
    /// Collection to the source of every row of it, as its WAL code.
    collections: TieredMap<String, u8>,
    /// The position the next group row takes.
    seq: u64,
}

impl HeldRowSources {
    /// Index `group`. A group whose code names no source is skipped: its
    /// rows keep the record's source.
    pub(in crate::data::executor::handlers::transaction::redo_apply) fn add(
        &mut self,
        group: RedoRowSource,
    ) {
        if EventSource::from_wal_code(group.event_source).is_none() {
            return;
        }
        if group.rows.is_empty() {
            let seq = self.next_seq();
            self.collections
                .insert(group.collection, group.event_source, seq);
            return;
        }
        for row in group.rows {
            let seq = self.next_seq();
            self.rows
                .insert((group.collection.clone(), row), group.event_source, seq);
        }
    }

    fn next_seq(&mut self) -> u64 {
        let seq = self.seq;
        self.seq += 1;
        seq
    }

    /// The source listed for `row` of `collection`: the row's own group,
    /// else its collection's whole-collection group.
    pub(in crate::data::executor::handlers::transaction::redo_apply) fn source_of(
        &self,
        collection: &str,
        row: &str,
        reader: &BlockReader,
    ) -> crate::Result<Option<EventSource>> {
        if !self.rows.is_empty() {
            let key = (collection.to_owned(), row.to_owned());
            if let Some(code) = self.rows.get(&key, reader)? {
                return Ok(EventSource::from_wal_code(*code));
            }
        }
        if self.collections.is_empty() {
            return Ok(None);
        }
        let key = collection.to_owned();
        Ok(self
            .collections
            .get(&key, reader)?
            .and_then(|code| EventSource::from_wal_code(*code)))
    }

    pub(super) fn hot_bytes(&self) -> usize {
        self.rows.hot_bytes() + self.collections.hot_bytes()
    }

    pub(super) fn spill(&mut self, space: &mut SpillSpace) -> crate::Result<()> {
        self.rows.spill(space, "row-sources")?;
        self.collections.spill(space, "collection-sources")
    }
}

#[cfg(test)]
#[path = "row_sources_tests.rs"]
mod tests;
