// SPDX-License-Identifier: Apache-2.0

//! Segment reads against the collection's current schema.
//!
//! A column index names a column of the schema the reader passes. A segment
//! written before `ALTER ... ADD COLUMN` holds only the leading columns of
//! that schema. A column past them reads its backfill in every row, and a
//! predicate on it is decided against that one value.

use nodedb_types::columnar::{ColumnDef, ColumnarSchema};

use crate::delete_bitmap::DeleteBitmap;
use crate::error::ColumnarError;
use crate::predicate::ScanPredicate;

use super::absent::{absent_column, backfill_rules_out};
use super::block_select::BlockSelection;
use super::segment_reader::SegmentReader;
use super::types::DecodedColumn;

impl SegmentReader<'_> {
    /// Whether column `col_idx` of the schema is one this segment holds.
    pub fn holds_column(&self, col_idx: usize) -> bool {
        col_idx < self.footer.columns.len()
    }

    /// The blocks whose statistics can match every predicate, where each
    /// predicate's `col_idx` names a column of `schema`.
    ///
    /// A predicate on a column the segment holds prunes by block statistics.
    /// A predicate on a column the segment does not hold is decided against
    /// the column's backfill: when that value fails it, no block is selected.
    pub fn select_schema_blocks(
        &self,
        schema: &ColumnarSchema,
        predicates: &[ScanPredicate],
    ) -> Result<BlockSelection, ColumnarError> {
        for predicate in predicates {
            if self.holds_column(predicate.col_idx) {
                continue;
            }
            if backfill_rules_out(schema_column(schema, predicate.col_idx)?, predicate)? {
                return Ok(BlockSelection::from_fn(self.block_count(), |_| false));
            }
        }
        Ok(self.select_blocks(predicates))
    }

    /// Read column `col_idx` of `schema` in every block. A column the
    /// segment does not hold reads its backfill in every row.
    pub fn read_schema_column(
        &self,
        schema: &ColumnarSchema,
        col_idx: usize,
    ) -> Result<DecodedColumn, ColumnarError> {
        let def = schema_column(schema, col_idx)?;
        if !self.holds_column(col_idx) {
            return self.absent(def);
        }
        self.read_column_impl(col_idx, &[], &DeleteBitmap::new(), None)
    }

    /// Read `col_indices` of `schema`, decoding only the blocks `selection`
    /// selects. An unselected block reads as null rows. A column the segment
    /// does not hold reads its backfill in every row.
    pub fn read_schema_columns_selected(
        &self,
        schema: &ColumnarSchema,
        col_indices: &[usize],
        selection: &BlockSelection,
    ) -> Result<Vec<DecodedColumn>, ColumnarError> {
        let no_deletes = DeleteBitmap::new();
        col_indices
            .iter()
            .map(|&idx| {
                let def = schema_column(schema, idx)?;
                if self.holds_column(idx) {
                    self.read_column_impl(idx, &[], &no_deletes, Some(selection))
                } else {
                    self.absent(def)
                }
            })
            .collect()
    }

    fn absent(&self, def: &ColumnDef) -> Result<DecodedColumn, ColumnarError> {
        let rows = usize::try_from(self.row_count()).map_err(|_| ColumnarError::Corruption {
            segment_id: None,
            reason: format!(
                "segment row count {} does not fit this machine's address space",
                self.row_count()
            ),
            offset: None,
        })?;
        absent_column(def, rows)
    }
}

/// Column `col_idx` of `schema`.
fn schema_column(schema: &ColumnarSchema, col_idx: usize) -> Result<&ColumnDef, ColumnarError> {
    schema
        .columns
        .get(col_idx)
        .ok_or(ColumnarError::ColumnOutOfRange {
            index: col_idx,
            count: schema.columns.len(),
        })
}

#[cfg(test)]
mod tests {
    use nodedb_types::columnar::{ColumnBackfill, ColumnDef, ColumnType, ColumnarSchema};
    use nodedb_types::value::Value;

    use crate::memtable::ColumnarMemtable;
    use crate::predicate::ScanPredicate;
    use crate::reader::{SegmentReader, decoded_cell_value};
    use crate::test_support::test_memory;
    use crate::writer::{PROFILE_PLAIN, SegmentWriter};

    /// The schema a segment of `(id, v)` was written with.
    fn old_schema() -> ColumnarSchema {
        ColumnarSchema::new(vec![
            ColumnDef::required("id", ColumnType::Int64).with_primary_key(),
            ColumnDef::nullable("v", ColumnType::Int64),
        ])
        .expect("valid")
    }

    /// `old_schema` with `region TEXT` added at version 2, backfilled with
    /// `backfill` when it is `Some`.
    fn widened(backfill: Option<Value>) -> ColumnarSchema {
        let mut region = ColumnDef::nullable("region", ColumnType::String);
        region.added_at_version = 2;
        region.backfill = backfill.map(|v| ColumnBackfill::from_value(&v).expect("encodes"));
        old_schema().with_added_columns(&[region]).expect("widens")
    }

    /// `rows` rows of `(id, v = id)`, written under `old_schema`.
    fn old_segment(rows: usize) -> Vec<u8> {
        let schema = old_schema();
        let mut mt = ColumnarMemtable::new(&schema);
        for i in 0..rows {
            let i = i64::try_from(i).expect("fits");
            mt.append_row(&[Value::Integer(i), Value::Integer(i)])
                .expect("append");
        }
        let (schema, columns, row_count) = mt.drain();
        SegmentWriter::new(PROFILE_PLAIN, test_memory())
            .write_segment(&schema, &columns, row_count, None)
            .expect("write")
    }

    #[test]
    fn an_absent_column_reads_its_backfill_in_every_row() {
        let segment = old_segment(1500);
        let reader = SegmentReader::open(&segment).expect("open");
        let schema = widened(Some(Value::String("north".into())));
        assert!(!reader.holds_column(2));

        let all = reader.select_schema_blocks(&schema, &[]).expect("select");
        let columns = reader
            .read_schema_columns_selected(&schema, &[0, 2], &all)
            .expect("read");
        for row in [0, 1023, 1024, 1499] {
            assert_eq!(
                decoded_cell_value(&columns[1], row, &ColumnType::String).expect("cell"),
                Value::String("north".into()),
                "row {row}"
            );
        }
        let whole = reader.read_schema_column(&schema, 2).expect("whole");
        assert_eq!(
            decoded_cell_value(&whole, 7, &ColumnType::String).expect("cell"),
            Value::String("north".into())
        );
    }

    #[test]
    fn an_absent_column_without_a_backfill_reads_null() {
        let segment = old_segment(10);
        let reader = SegmentReader::open(&segment).expect("open");
        let schema = widened(None);
        let column = reader.read_schema_column(&schema, 2).expect("read");
        for row in 0..10 {
            assert_eq!(
                decoded_cell_value(&column, row, &ColumnType::String).expect("cell"),
                Value::Null
            );
        }
    }

    #[test]
    fn a_column_past_the_schema_is_out_of_range() {
        let segment = old_segment(4);
        let reader = SegmentReader::open(&segment).expect("open");
        assert!(reader.read_schema_column(&widened(None), 3).is_err());
    }

    /// A predicate on an absent column prunes as if every row held the
    /// backfill: a value the backfill fails rules out every block, and a
    /// value it meets rules out none.
    #[test]
    fn a_predicate_on_an_absent_column_prunes_by_its_backfill() {
        let segment = old_segment(2500);
        let reader = SegmentReader::open(&segment).expect("open");
        let north = widened(Some(Value::String("north".into())));

        let miss = reader
            .select_schema_blocks(&north, &[ScanPredicate::str_eq(2, "south")])
            .expect("select");
        assert_eq!(miss.selected_count(), 0);

        let hit = reader
            .select_schema_blocks(&north, &[ScanPredicate::str_eq(2, "north")])
            .expect("select");
        assert_eq!(hit.selected_count(), reader.block_count());

        // A predicate on a held column still prunes by the block stats.
        let mixed = reader
            .select_schema_blocks(
                &north,
                &[
                    ScanPredicate::str_eq(2, "north"),
                    ScanPredicate::gte_i64(1, 2100),
                ],
            )
            .expect("select");
        assert_eq!(mixed.selected_count(), 1);

        // A NULL backfill satisfies no comparison.
        let null = widened(None);
        let none = reader
            .select_schema_blocks(&null, &[ScanPredicate::str_eq(2, "north")])
            .expect("select");
        assert_eq!(none.selected_count(), 0);
    }

    /// An integer backfill prunes through the integer statistics.
    #[test]
    fn an_integer_backfill_prunes_a_range_predicate() {
        let segment = old_segment(100);
        let reader = SegmentReader::open(&segment).expect("open");
        let mut level = ColumnDef::nullable("level", ColumnType::Int64);
        level.added_at_version = 2;
        level.backfill = Some(ColumnBackfill::from_value(&Value::Integer(5)).expect("encodes"));
        let schema = old_schema().with_added_columns(&[level]).expect("widens");

        let above = reader
            .select_schema_blocks(&schema, &[ScanPredicate::gte_i64(2, 6)])
            .expect("select");
        assert_eq!(above.selected_count(), 0);
        let at = reader
            .select_schema_blocks(&schema, &[ScanPredicate::gte_i64(2, 5)])
            .expect("select");
        assert_eq!(at.selected_count(), reader.block_count());
    }
}
