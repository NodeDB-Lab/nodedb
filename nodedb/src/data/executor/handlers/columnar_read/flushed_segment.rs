// SPDX-License-Identifier: BUSL-1.1

//! The one reader every flushed columnar segment read goes through.
//!
//! A segment that does not open, a column that does not decode, and a cell
//! that does not hold its declared type are all corruption. Each one returns
//! a typed error and files one corruption report here, where it is detected.
//! No caller skips a segment or a row it cannot read: a skipped row reads as
//! an absent row, which is a wrong answer, not a degraded one.
//!
//! A read decodes only the 1024-row blocks that can hold a row it returns
//! ([`SegmentBlocks`]). A block outside the selection is never decompressed,
//! and its rows are not read.

use nodedb_columnar::predicate::ScanPredicate;
use nodedb_columnar::reader::DecodedColumn;
use nodedb_columnar::{BlockSelection, MutationEngine, VersionCut};
use nodedb_types::columnar::{ColumnType, ColumnarSchema};
use nodedb_types::value::Value;

use crate::data::executor::core_loop::CoreLoop;
use crate::data::executor::handlers::columnar_mutation_apply::ColumnarEngineKey;
use crate::data::executor::scan_normalize::decoded_col_to_value;
use crate::storage::quarantine::CollectionScope;

/// Which blocks of a flushed segment a read decodes.
pub(in crate::data::executor) enum SegmentBlocks<'a> {
    /// The blocks that hold a row a read at `cut` sees (`visible_blocks`)
    /// and whose statistics can match every one of `predicates`.
    Visible {
        engine: &'a MutationEngine,
        cut: VersionCut,
        predicates: &'a [ScanPredicate],
    },
    /// The one block that holds row `row`.
    Row(usize),
}

/// One flushed segment with every schema column decoded in the selected
/// blocks.
pub(in crate::data::executor) struct DecodedFlushedSegment<'a> {
    collection: &'a str,
    segment_id: u64,
    site: &'static str,
    row_count: usize,
    selection: BlockSelection,
    columns: Vec<DecodedColumn>,
}

impl CoreLoop {
    /// Open flushed segment `segment_id` of collection `key` and decode every
    /// column of `schema` in the blocks `blocks` selects.
    ///
    /// `schema` is the engine's current schema. A column `ALTER ... ADD
    /// COLUMN` added after the segment was written reads its backfill, or
    /// NULL, in every row, and a predicate on it is decided against that one
    /// value.
    ///
    /// The open goes through the quarantine registry when one is wired, so a
    /// repeated CRC failure quarantines the segment. The quarantine record is
    /// scoped to the database and tenant in `key`. `site` names the read path
    /// in the corruption report.
    pub(in crate::data::executor) fn decode_flushed_segment<'a>(
        &self,
        key: &'a ColumnarEngineKey,
        segment_id: u64,
        seg_bytes: &[u8],
        schema: &ColumnarSchema,
        blocks: SegmentBlocks<'_>,
        site: &'static str,
    ) -> crate::Result<DecodedFlushedSegment<'a>> {
        let collection = key.2.as_str();
        let report = |err: crate::Error, stage: &'static str| {
            crate::diag::columnar_segment_corrupt(&err, collection, segment_id, stage, site);
            err
        };
        let opened = match &self.quarantine_registry {
            Some(reg) => crate::storage::quarantine::engines::open_segment_with_quarantine(
                reg,
                seg_bytes,
                &CollectionScope::new(key.0.as_u64(), key.1.as_u64(), collection),
                segment_id,
            )
            .map_err(crate::Error::from),
            None => nodedb_columnar::SegmentReader::open(seg_bytes).map_err(crate::Error::from),
        };
        let reader =
            opened.map_err(|e| report(segment_error(collection, segment_id, e), "open"))?;
        let row_count = usize::try_from(reader.row_count()).map_err(|_| {
            report(
                crate::Error::SegmentCorrupted {
                    detail: format!(
                        "columnar segment {segment_id} of '{collection}' reports {} rows, \
                         more than this machine can address",
                        reader.row_count()
                    ),
                },
                "open",
            )
        })?;
        let block_count = reader.block_count();
        let selection = match blocks {
            SegmentBlocks::Visible {
                engine,
                cut,
                predicates,
            } => {
                let matching = reader
                    .select_schema_blocks(schema, predicates)
                    .map_err(|e| {
                        report(
                            segment_error(collection, segment_id, crate::Error::from(e)),
                            "column",
                        )
                    })?;
                engine
                    .visible_blocks(segment_id, row_count, cut)
                    .intersect(&matching)
            }
            SegmentBlocks::Row(row) => BlockSelection::only_row(block_count, row),
        };
        let col_indices: Vec<usize> = (0..schema.columns.len()).collect();
        let columns = reader
            .read_schema_columns_selected(schema, &col_indices, &selection)
            .map_err(|e| {
                report(
                    segment_error(collection, segment_id, crate::Error::from(e)),
                    "column",
                )
            })?;
        Ok(DecodedFlushedSegment {
            collection,
            segment_id,
            site,
            row_count,
            selection,
            columns,
        })
    }
}

impl DecodedFlushedSegment<'_> {
    /// Rows the segment holds, tombstoned ones included.
    pub(in crate::data::executor) fn row_count(&self) -> usize {
        self.row_count
    }

    /// Whether the read decoded the block that holds row `row_idx`. A row
    /// outside the decoded blocks is one the read never returns.
    pub(in crate::data::executor) fn holds_row(&self, row_idx: usize) -> bool {
        self.selection.holds_row(row_idx)
    }

    /// Row `row_idx`, each cell typed by its declared column. `Internal`
    /// when the read did not decode the row's block.
    pub(in crate::data::executor) fn row(
        &self,
        schema: &ColumnarSchema,
        row_idx: usize,
    ) -> crate::Result<Vec<Value>> {
        if !self.holds_row(row_idx) {
            return Err(crate::Error::Internal {
                detail: format!(
                    "columnar segment {} of '{}': row {row_idx} is read outside the \
                     decoded blocks ({})",
                    self.segment_id, self.collection, self.site
                ),
            });
        }
        self.columns
            .iter()
            .zip(&schema.columns)
            .map(|(col, def)| self.decode_cell(col, row_idx, &def.column_type))
            .collect()
    }

    fn decode_cell(
        &self,
        col: &DecodedColumn,
        row_idx: usize,
        declared: &ColumnType,
    ) -> crate::Result<Value> {
        decoded_col_to_value(col, row_idx, declared).map_err(|e| {
            let err = segment_error(self.collection, self.segment_id, e);
            crate::diag::columnar_segment_corrupt(
                &err,
                self.collection,
                self.segment_id,
                "cell",
                self.site,
            );
            err
        })
    }
}

/// `err` with the segment and collection named in its detail when it is a
/// corruption error, so the refusal says which segment is damaged.
fn segment_error(collection: &str, segment_id: u64, err: crate::Error) -> crate::Error {
    match err {
        crate::Error::SegmentCorrupted { detail } => crate::Error::SegmentCorrupted {
            detail: format!("columnar segment {segment_id} of '{collection}': {detail}"),
        },
        other => other,
    }
}

#[cfg(test)]
#[path = "flushed_segment_tests.rs"]
mod tests;
