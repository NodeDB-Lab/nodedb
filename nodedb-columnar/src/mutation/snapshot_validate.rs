// SPDX-License-Identifier: Apache-2.0

//! Structural validation for [`ColumnarEngineSnapshot`] prior to reconstruction.

use std::collections::{HashMap, HashSet};

use nodedb_types::columnar::ColumnType;
use nodedb_types::surrogate::Surrogate;

use crate::delete_bitmap::DeleteBitmap;
use crate::error::ColumnarError;
use crate::pk_index::PkIndex;

use super::snapshot::ColumnarEngineSnapshot;
use super::snapshot_validate_columns::validate_column;

pub(super) fn corrupt(collection: &str, reason: impl Into<String>) -> ColumnarError {
    ColumnarError::Corruption {
        segment_id: None,
        reason: format!("snapshot of '{collection}': {}", reason.into()),
        offset: None,
    }
}

/// Validate header, schema, row counts, columns, and lockstep tables before
/// decoding secondary indexes or building a `MutationEngine`.
pub(super) fn validate_snapshot_structure(
    snap: &ColumnarEngineSnapshot,
) -> Result<usize, ColumnarError> {
    let collection = &snap.collection;
    if snap.schema.columns.is_empty() {
        return Err(corrupt(collection, "schema has zero columns"));
    }

    let mut seen_cols: HashSet<&str> = HashSet::new();
    for col in &snap.schema.columns {
        if !seen_cols.insert(col.name.as_str()) {
            return Err(corrupt(
                collection,
                format!("duplicate column '{}' in schema", col.name),
            ));
        }
        if col.primary_key && col.nullable {
            return Err(corrupt(
                collection,
                format!("primary key column '{}' cannot be nullable", col.name),
            ));
        }
        if let ColumnType::Vector(0) = col.column_type {
            return Err(corrupt(
                collection,
                format!("vector column '{}' has dimension 0", col.name),
            ));
        }
    }

    let col_count = snap.schema.columns.len();
    if snap.memtable_columns.len() != col_count {
        return Err(ColumnarError::SchemaMismatch {
            expected: col_count,
            got: snap.memtable_columns.len(),
        });
    }

    if snap.flushed_surrogates.len() != snap.flushed_segments.len() {
        return Err(ColumnarError::Corruption {
            segment_id: None,
            reason: format!(
                "snapshot of '{}' carries {} surrogate tables for {} flushed segments",
                snap.collection,
                snap.flushed_surrogates.len(),
                snap.flushed_segments.len()
            ),
            offset: None,
        });
    }

    if !snap.flushed_segments.is_empty()
        && (1..=snap.flushed_segments.len() as u64).contains(&snap.memtable_segment_id)
    {
        return Err(corrupt(
            collection,
            format!(
                "memtable_segment_id {} collides with flushed segment IDs 1..={}",
                snap.memtable_segment_id,
                snap.flushed_segments.len()
            ),
        ));
    }

    let row_count = usize::try_from(snap.memtable_row_counter)
        .map_err(|_| corrupt(collection, "memtable_row_counter exceeds usize"))?;
    if isize::try_from(row_count).is_err() {
        return Err(corrupt(collection, "memtable_row_counter exceeds isize"));
    }

    if snap.memtable_surrogates.len() != row_count {
        return Err(corrupt(
            collection,
            format!(
                "memtable_surrogates length {} differs from memtable row count {row_count}",
                snap.memtable_surrogates.len()
            ),
        ));
    }

    check_no_zero_surrogates(collection, &snap.memtable_surrogates, "memtable")?;
    for (seg_idx, table) in snap.flushed_surrogates.iter().enumerate() {
        check_no_zero_surrogates(
            collection,
            table,
            &format!("flushed segment {}", seg_idx + 1),
        )?;
    }

    for (col_idx, (col_def, col_snap)) in snap
        .schema
        .columns
        .iter()
        .zip(&snap.memtable_columns)
        .enumerate()
    {
        validate_column(collection, col_idx, col_def, col_snap, row_count)?;
    }

    validate_versions(collection, snap, row_count)?;
    validate_chains(collection, snap, row_count)?;

    Ok(row_count)
}

fn check_no_zero_surrogates(
    collection: &str,
    surrogates: &[Option<Surrogate>],
    scope: &str,
) -> Result<(), ColumnarError> {
    for (idx, surr) in surrogates.iter().enumerate() {
        if *surr == Some(Surrogate::ZERO) {
            return Err(corrupt(
                collection,
                format!("invalid zero surrogate in {scope} at row {idx}"),
            ));
        }
    }
    Ok(())
}

/// Decode flushed and memtable delete bitmaps while checking segment-ID uniqueness.
pub(super) fn decode_delete_bitmaps(
    snap: &ColumnarEngineSnapshot,
) -> Result<HashMap<u64, DeleteBitmap>, ColumnarError> {
    let mut delete_bitmaps: HashMap<u64, DeleteBitmap> = HashMap::new();
    for (seg_id, bytes) in &snap.delete_bitmaps {
        if *seg_id == snap.memtable_segment_id {
            return Err(corrupt(
                &snap.collection,
                format!("memtable segment_id {seg_id} appears in flushed delete_bitmaps"),
            ));
        }
        if delete_bitmaps.contains_key(seg_id) {
            return Err(corrupt(
                &snap.collection,
                format!("duplicate delete_bitmap for segment_id {seg_id}"),
            ));
        }
        let bm = DeleteBitmap::from_bytes(bytes)?;
        delete_bitmaps.insert(*seg_id, bm);
    }
    if !snap.memtable_delete_bitmap_bytes.is_empty() {
        let bm = DeleteBitmap::from_bytes(&snap.memtable_delete_bitmap_bytes)?;
        delete_bitmaps.insert(snap.memtable_segment_id, bm);
    }
    Ok(delete_bitmaps)
}

fn validate_versions(
    collection: &str,
    snap: &ColumnarEngineSnapshot,
    row_count: usize,
) -> Result<(), ColumnarError> {
    let mut seen_segments: HashSet<u64> = HashSet::new();
    for entry in &snap.versions {
        if !seen_segments.insert(entry.segment_id) {
            return Err(corrupt(
                collection,
                format!(
                    "duplicate version entry for segment_id {}",
                    entry.segment_id
                ),
            ));
        }
        if entry.segment_id == snap.memtable_segment_id && entry.sys_from.len() != row_count {
            return Err(corrupt(
                collection,
                format!(
                    "memtable version stamps length {} != row count {row_count}",
                    entry.sys_from.len()
                ),
            ));
        }
        let mut seen_ended: HashSet<u32> = HashSet::new();
        for &(row, _) in &entry.sys_to {
            if (row as usize) >= entry.sys_from.len() {
                return Err(corrupt(
                    collection,
                    format!(
                        "ended row {row} in segment {} version table out of bounds ({})",
                        entry.segment_id,
                        entry.sys_from.len()
                    ),
                ));
            }
            if !seen_ended.insert(row) {
                return Err(corrupt(
                    collection,
                    format!(
                        "duplicate ended row {row} in segment {} version table",
                        entry.segment_id
                    ),
                ));
            }
        }
    }
    Ok(())
}

fn validate_chains(
    collection: &str,
    snap: &ColumnarEngineSnapshot,
    row_count: usize,
) -> Result<(), ColumnarError> {
    let mut seen_keys: HashSet<&[u8]> = HashSet::new();
    for (pk, locs) in &snap.chains {
        if !seen_keys.insert(pk.as_slice()) {
            return Err(corrupt(
                collection,
                "duplicate primary key in version chains",
            ));
        }
        for loc in locs {
            if loc.segment_id == snap.memtable_segment_id && (loc.row_index as usize) >= row_count {
                return Err(corrupt(
                    collection,
                    format!(
                        "version chain location row {} out of bounds ({row_count})",
                        loc.row_index
                    ),
                ));
            }
        }
    }
    Ok(())
}

/// Validate decoded index mappings, delete bitmaps, and live surrogate uniqueness
/// against the verified memtable `row_count`.
pub(super) fn validate_decoded_state(
    snap: &ColumnarEngineSnapshot,
    pk_index: &PkIndex,
    closed_index: &PkIndex,
    delete_bitmaps: &HashMap<u64, DeleteBitmap>,
    row_count: usize,
) -> Result<(), ColumnarError> {
    let collection = &snap.collection;

    if let Some(mem_bm) = delete_bitmaps.get(&snap.memtable_segment_id)
        && let Some(bad_row) = mem_bm.iter().find(|&r| (r as usize) >= row_count)
    {
        return Err(corrupt(
            collection,
            format!("memtable delete bitmap references row {bad_row} >= row count {row_count}"),
        ));
    }

    for (_, loc) in pk_index.iter() {
        if loc.segment_id == snap.memtable_segment_id && (loc.row_index as usize) >= row_count {
            return Err(corrupt(
                collection,
                format!(
                    "pk_index points to memtable row {} >= row count {row_count}",
                    loc.row_index
                ),
            ));
        }
        if delete_bitmaps
            .get(&loc.segment_id)
            .is_some_and(|bm| bm.is_deleted(loc.row_index))
        {
            return Err(corrupt(
                collection,
                format!(
                    "pk_index binds deleted row ({}, {})",
                    loc.segment_id, loc.row_index
                ),
            ));
        }
    }

    for (_, loc) in closed_index.iter() {
        if loc.segment_id == snap.memtable_segment_id && (loc.row_index as usize) >= row_count {
            return Err(corrupt(
                collection,
                format!(
                    "closed_index points to memtable row {} >= row count {row_count}",
                    loc.row_index
                ),
            ));
        }
    }

    // Live (non-deleted) rows must never share a surrogate identity; ended/historical
    // versions of the same logical row legitimately retain its surrogate.
    let mut live_surrogates: HashSet<Surrogate> = HashSet::new();
    check_live_surrogates(
        collection,
        &snap.memtable_surrogates,
        delete_bitmaps.get(&snap.memtable_segment_id),
        &mut live_surrogates,
        "memtable",
    )?;
    for (seg_idx, table) in snap.flushed_surrogates.iter().enumerate() {
        let seg_id = seg_idx as u64 + 1;
        check_live_surrogates(
            collection,
            table,
            delete_bitmaps.get(&seg_id),
            &mut live_surrogates,
            &format!("segment {seg_id}"),
        )?;
    }

    Ok(())
}

fn check_live_surrogates(
    collection: &str,
    surrogates: &[Option<Surrogate>],
    bitmap: Option<&DeleteBitmap>,
    live_surrogates: &mut HashSet<Surrogate>,
    scope: &str,
) -> Result<(), ColumnarError> {
    for (row_idx, surr) in surrogates.iter().enumerate() {
        let Some(surr) = *surr else {
            continue;
        };
        let deleted =
            u32::try_from(row_idx).is_ok_and(|r| bitmap.is_some_and(|bm| bm.is_deleted(r)));
        if !deleted && !live_surrogates.insert(surr) {
            return Err(corrupt(
                collection,
                format!("duplicate live surrogate {surr} in {scope} row {row_idx}"),
            ));
        }
    }
    Ok(())
}

#[cfg(test)]
mod tests {
    use nodedb_types::columnar::{ColumnDef, ColumnType, ColumnarSchema};
    use nodedb_types::surrogate::Surrogate;
    use nodedb_types::value::Value;

    use crate::error::ColumnarError;
    use crate::mutation::MutationEngine;
    use crate::mutation::snapshot::{ColumnDataSnapshot, ColumnarEngineSnapshot};

    fn rich_schema() -> ColumnarSchema {
        ColumnarSchema::new(vec![
            ColumnDef::required("id", ColumnType::Int64).with_primary_key(),
            ColumnDef::required("name", ColumnType::String),
            ColumnDef::nullable("note", ColumnType::String),
            ColumnDef::required("vec", ColumnType::Vector(3)),
        ])
        .expect("valid schema")
    }

    fn seed_rich_snapshot() -> ColumnarEngineSnapshot {
        let mut engine = MutationEngine::new("rich".to_string(), rich_schema());
        engine
            .insert_with_surrogate(
                &[
                    Value::Integer(1),
                    Value::String("alpha".into()),
                    Value::Null,
                    Value::Array(vec![
                        Value::Float(1.0),
                        Value::Float(2.0),
                        Value::Float(3.0),
                    ]),
                ],
                Surrogate(11),
                10,
            )
            .expect("insert 1");
        engine
            .insert_with_surrogate(
                &[
                    Value::Integer(2),
                    Value::String("beta".into()),
                    Value::String("memo".into()),
                    Value::Array(vec![
                        Value::Float(4.0),
                        Value::Float(5.0),
                        Value::Float(6.0),
                    ]),
                ],
                Surrogate(12),
                20,
            )
            .expect("insert 2");
        engine.export_snapshot(&[], &[]).expect("export")
    }

    fn expect_corruption(snap: ColumnarEngineSnapshot, context: &str) {
        let err = MutationEngine::from_snapshot(snap)
            .err()
            .unwrap_or_else(|| panic!("{context}: expected snapshot rejection"));
        assert!(
            matches!(err, ColumnarError::Corruption { .. }),
            "{context}: expected Corruption, got {err:?}"
        );
    }

    #[test]
    fn rejects_empty_schema_and_duplicate_or_invalid_columns() {
        let mut snap = seed_rich_snapshot();
        snap.schema.columns.clear();
        expect_corruption(snap, "empty schema");

        let mut snap = seed_rich_snapshot();
        snap.schema.columns[1].name = "id".to_string();
        expect_corruption(snap, "duplicate column name");

        let mut snap = seed_rich_snapshot();
        snap.schema.columns[0].nullable = true;
        expect_corruption(snap, "nullable pk");

        let mut snap = seed_rich_snapshot();
        snap.schema.columns[3].column_type = ColumnType::Vector(0);
        expect_corruption(snap, "zero vector dim in schema");
    }

    #[test]
    fn rejects_schema_type_mismatch() {
        let mut snap = seed_rich_snapshot();
        snap.memtable_columns[0] = ColumnDataSnapshot::Float64 {
            values: vec![1.0, 2.0],
            valid: None,
        };
        expect_corruption(snap, "Int64 schema with Float64 data");

        let mut snap = seed_rich_snapshot();
        snap.memtable_columns[3] = ColumnDataSnapshot::Vector {
            data: vec![0.0; 4],
            dim: 2,
            valid: None,
        };
        expect_corruption(snap, "Vector(3) schema with Vector(2) data");
    }

    #[test]
    fn rejects_surrogate_count_zero_and_duplicate_live_surrogates() {
        let mut snap = seed_rich_snapshot();
        snap.memtable_surrogates.pop();
        expect_corruption(snap, "surrogate count mismatch");

        let mut snap = seed_rich_snapshot();
        snap.memtable_surrogates[0] = Some(Surrogate::ZERO);
        expect_corruption(snap, "zero surrogate in memtable");

        let mut snap = seed_rich_snapshot();
        snap.flushed_segments = vec![vec![0x4E, 0x44, 0x42, 0x53]];
        snap.flushed_surrogates = vec![vec![Some(Surrogate::ZERO)]];
        expect_corruption(snap, "zero surrogate in flushed");

        let mut snap = seed_rich_snapshot();
        snap.memtable_surrogates = vec![Some(Surrogate(11)), Some(Surrogate(11))];
        expect_corruption(snap, "duplicate live surrogate in memtable");

        let mut snap = seed_rich_snapshot();
        snap.flushed_segments = vec![vec![0x4E, 0x44, 0x42, 0x53]];
        snap.flushed_surrogates = vec![vec![Some(Surrogate(11))]];
        expect_corruption(snap, "duplicate live surrogate across flushed and memtable");
    }

    #[test]
    fn rejects_row_count_and_fixed_width_mismatches_and_forged_counters() {
        let mut snap = seed_rich_snapshot();
        snap.memtable_row_counter = u32::MAX;
        expect_corruption(snap, "forged u32::MAX row counter");

        let mut snap = seed_rich_snapshot();
        snap.memtable_row_counter = 3;
        expect_corruption(snap, "row_counter mismatch");

        let mut snap = seed_rich_snapshot();
        let ColumnDataSnapshot::Int64 { values, .. } = &mut snap.memtable_columns[0] else {
            panic!("expected Int64");
        };
        values.pop();
        expect_corruption(snap, "truncated fixed-width values");

        let mut snap = seed_rich_snapshot();
        let ColumnDataSnapshot::Int64 { values, .. } = &mut snap.memtable_columns[0] else {
            panic!("expected Int64");
        };
        values.push(999);
        expect_corruption(snap, "oversized fixed-width values");
    }

    #[test]
    fn rejects_invalid_validity_bitmaps() {
        let mut snap = seed_rich_snapshot();
        let ColumnDataSnapshot::String { valid, .. } = &mut snap.memtable_columns[2] else {
            panic!("expected nullable String");
        };
        *valid = Some(vec![true]);
        expect_corruption(snap, "truncated validity bitmap");

        let mut snap = seed_rich_snapshot();
        let ColumnDataSnapshot::String { valid, .. } = &mut snap.memtable_columns[2] else {
            panic!("expected nullable String");
        };
        *valid = Some(vec![true, false, true]);
        expect_corruption(snap, "oversized validity bitmap");

        let mut snap = seed_rich_snapshot();
        let ColumnDataSnapshot::Int64 { valid, .. } = &mut snap.memtable_columns[0] else {
            panic!("expected non-nullable Int64");
        };
        *valid = Some(vec![true, false]);
        expect_corruption(snap, "null entry inside non-nullable column");
    }

    #[test]
    fn rejects_invalid_varlen_offsets() {
        let mut snap = seed_rich_snapshot();
        let ColumnDataSnapshot::String { offsets, .. } = &mut snap.memtable_columns[1] else {
            panic!("expected String");
        };
        offsets.pop();
        expect_corruption(snap, "wrong offsets length");

        let mut snap = seed_rich_snapshot();
        let ColumnDataSnapshot::String { offsets, .. } = &mut snap.memtable_columns[1] else {
            panic!("expected String");
        };
        offsets[0] = 1;
        expect_corruption(snap, "first offset non-zero");

        let mut snap = seed_rich_snapshot();
        let ColumnDataSnapshot::String { offsets, .. } = &mut snap.memtable_columns[1] else {
            panic!("expected String");
        };
        *offsets = vec![0, 5, 3];
        expect_corruption(snap, "non-monotonic offsets");

        let mut snap = seed_rich_snapshot();
        let ColumnDataSnapshot::String { data, offsets, .. } = &mut snap.memtable_columns[1] else {
            panic!("expected String");
        };
        *offsets = vec![0, 5, (data.len() as u32) + 1];
        expect_corruption(snap, "final offset past buffer end");
    }

    #[test]
    fn rejects_invalid_vector_dimensions_and_buffer_lengths() {
        let mut snap = seed_rich_snapshot();
        let ColumnDataSnapshot::Vector { data, .. } = &mut snap.memtable_columns[3] else {
            panic!("expected Vector");
        };
        data.pop();
        expect_corruption(snap, "truncated vector data");

        let mut snap = seed_rich_snapshot();
        let ColumnDataSnapshot::Vector { data, .. } = &mut snap.memtable_columns[3] else {
            panic!("expected Vector");
        };
        data.push(0.0);
        expect_corruption(snap, "oversized vector data");

        let mut snap = seed_rich_snapshot();
        let ColumnDataSnapshot::Vector { dim, .. } = &mut snap.memtable_columns[3] else {
            panic!("expected Vector");
        };
        *dim = 0;
        expect_corruption(snap, "zero vector dim");
    }

    #[test]
    fn rejects_invalid_dict_encoded_columns() {
        let mut snap = seed_rich_snapshot();
        snap.memtable_columns[1] = ColumnDataSnapshot::DictEncoded {
            ids: vec![0, 2],
            dictionary: vec!["a".to_string(), "b".to_string()],
            valid: None,
        };
        expect_corruption(snap, "out-of-range dict id");

        let mut snap = seed_rich_snapshot();
        snap.memtable_columns[1] = ColumnDataSnapshot::DictEncoded {
            ids: vec![0, 1],
            dictionary: vec!["dup".to_string(), "dup".to_string()],
            valid: None,
        };
        expect_corruption(snap, "duplicate dictionary entries");

        // All-null DictEncoded with empty dictionary and dummy 0 ids must be accepted.
        let mut snap = seed_rich_snapshot();
        snap.memtable_columns[2] = ColumnDataSnapshot::DictEncoded {
            ids: vec![0, 0],
            dictionary: Vec::new(),
            valid: Some(vec![false, false]),
        };
        assert!(MutationEngine::from_snapshot(snap).is_ok());
    }

    #[test]
    fn rejects_corrupt_indexes_bitmaps_and_version_bounds() {
        let mut snap = seed_rich_snapshot();
        let mut bad_bm = crate::delete_bitmap::DeleteBitmap::new();
        bad_bm.mark_deleted(5);
        snap.memtable_delete_bitmap_bytes = bad_bm.to_bytes().expect("encode");
        expect_corruption(snap, "memtable delete bitmap out of row range");

        let mut snap = seed_rich_snapshot();
        let mut bad_pk = crate::pk_index::PkIndex::new();
        bad_pk.upsert(
            vec![1, 2, 3],
            crate::pk_index::RowLocation {
                segment_id: snap.memtable_segment_id,
                row_index: 9,
            },
        );
        snap.pk_index_bytes = bad_pk.to_bytes().expect("encode");
        expect_corruption(snap, "pk_index points out of bounds");

        let mut snap = seed_rich_snapshot();
        snap.versions[0].sys_from.pop();
        expect_corruption(snap, "memtable version sys_from length mismatch");
    }
}
