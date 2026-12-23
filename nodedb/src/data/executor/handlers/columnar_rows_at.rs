// SPDX-License-Identifier: BUSL-1.1

//! Every row of a columnar collection visible at one system-time ordinal.
//!
//! The cut-aware sibling of [`CoreLoop::for_each_current_columnar_row`]. A
//! predicate write inside a transaction block matches the rows its block's
//! snapshot sees. Visibility is the version stamps the engine keeps for every
//! collection: a row is visible at `S` when it was created at or below `S`
//! and no write ended it at or below `S`. A bitemporal row also passes its
//! `_ts_system` column against `S`, as the scan does.

use nodedb_columnar::VersionCut;
use nodedb_columnar::pk_index::RowLocation;
use nodedb_columnar::predicate::ScanPredicate;

use crate::data::executor::core_loop::CoreLoop;
use crate::data::executor::handlers::columnar_mutation_apply::{
    ColumnarEngineKey, flushed_row_surrogate,
};
use crate::data::executor::handlers::columnar_read::bitemporal::bitemporal_row_visible;
use crate::data::executor::handlers::columnar_read::flushed_segment::SegmentBlocks;
use crate::data::executor::handlers::columnar_resolve::CurrentColumnarRow;
use crate::data::executor::handlers::columnar_write::search_remove::engine_location_surrogate;

impl CoreLoop {
    /// Visit every row of the collection at `key` visible at
    /// `system_as_of`: each flushed segment in segment order, then the
    /// memtable. `None` visits the current rows
    /// ([`Self::for_each_current_columnar_row`]).
    ///
    /// A segment or a memtable block every row of which was created after
    /// the cut is never decoded. `Err` when a segment or a memtable cell
    /// does not read, or when `visit` fails. `site` names the read path in
    /// a corruption report.
    pub(in crate::data::executor) fn for_each_columnar_row_at(
        &self,
        key: &ColumnarEngineKey,
        system_as_of: Option<i64>,
        predicates: &[ScanPredicate],
        site: &'static str,
        mut visit: impl FnMut(CurrentColumnarRow) -> crate::Result<()>,
    ) -> crate::Result<()> {
        let Some(at) = system_as_of else {
            return self.for_each_current_columnar_row(key, predicates, site, visit);
        };
        let Some(engine) = self.columnar_engines.get(key) else {
            return Ok(());
        };
        let cut = VersionCut::At(at);
        let schema = engine.schema();
        let collection = key.2.as_str();
        let ts_system_idx = schema.ts_system_idx();
        let visible_at = |values: &[nodedb_types::Value]| {
            bitemporal_row_visible(values, ts_system_idx, None, None, Some(at), None)
        };

        let segments = self
            .columnar_flushed_segments
            .get(key)
            .map(Vec::as_slice)
            .unwrap_or_default();
        for (seg_idx, seg_bytes) in segments.iter().enumerate() {
            // Segment ids are 1-based. Id 0 names the memtable.
            let segment_id = seg_idx as u64 + 1;
            if engine.segment_skippable(segment_id, cut) {
                continue;
            }
            let segment = self.decode_flushed_segment(
                key,
                segment_id,
                seg_bytes,
                schema,
                SegmentBlocks::Visible {
                    engine,
                    cut,
                    predicates,
                },
                site,
            )?;
            for row_idx in 0..segment.row_count() {
                if !segment.holds_row(row_idx) {
                    continue;
                }
                let row_index = u32::try_from(row_idx).map_err(|_| crate::Error::Internal {
                    detail: format!(
                        "columnar '{collection}': row {row_idx} of segment {segment_id} is \
                         past the u32 row index range"
                    ),
                })?;
                if !engine.row_visible(segment_id, row_index, cut) {
                    continue;
                }
                let values = segment.row(schema, row_idx)?;
                if !visible_at(values.as_slice()) {
                    continue;
                }
                let surrogate = flushed_row_surrogate(
                    &self.columnar_flushed_surrogates,
                    key,
                    RowLocation {
                        segment_id,
                        row_index,
                    },
                );
                visit(CurrentColumnarRow { surrogate, values })?;
            }
        }

        for scanned in engine.scan_memtable_versions(cut) {
            let (_, surrogate, values) = scanned.map_err(crate::Error::from)?;
            if !visible_at(values.as_slice()) {
                continue;
            }
            visit(CurrentColumnarRow { surrogate, values })?;
        }
        Ok(())
    }

    /// The row bound to encoded primary key `pk` visible at `system_as_of`,
    /// with its surrogate. `None` reads the current row. The row is the one
    /// [`Self::for_each_columnar_row_at`] visits for the key, found through
    /// the key's index binding and version chain, so one row is decoded.
    ///
    /// `Ok(None)` when the read sees no version of the key. `Err` when the
    /// located row does not read.
    pub(in crate::data::executor) fn read_columnar_row_at(
        &self,
        key: &ColumnarEngineKey,
        pk: &[u8],
        system_as_of: Option<i64>,
    ) -> crate::Result<Option<CurrentColumnarRow>> {
        let Some(engine) = self.columnar_engines.get(key) else {
            return Ok(None);
        };
        let cut = system_as_of.map_or(VersionCut::Current, VersionCut::At);
        let Some(location) = engine.version_at(pk, cut) else {
            return Ok(None);
        };
        let Some(values) = self.read_columnar_version_by_pk(key, pk, cut)? else {
            return Ok(None);
        };
        let ts_system_idx = engine.schema().ts_system_idx();
        if !bitemporal_row_visible(&values, ts_system_idx, None, None, system_as_of, None) {
            return Ok(None);
        }
        let surrogate =
            engine_location_surrogate(engine, &self.columnar_flushed_surrogates, key, location);
        Ok(Some(CurrentColumnarRow { surrogate, values }))
    }
}

#[cfg(test)]
#[path = "columnar_rows_at_tests.rs"]
mod tests;
