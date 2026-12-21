use nodedb_types::columnar::{ColumnDef, ColumnType, StrictSchema};

use super::*;

const INCARNATION: Hlc = Hlc::new(5, 0);

fn strict() -> StorageMode {
    StorageMode::Strict {
        schema: StrictSchema::new(vec![ColumnDef::required("id", ColumnType::String)])
            .expect("schema"),
    }
}

fn record(generation: u64, incarnation: Hlc) -> StorageConversionRecord {
    StorageConversionRecord {
        generation,
        incarnation,
        target: strict(),
    }
}

fn stamp(generation: u64, incarnation: Hlc) -> StorageConversion {
    StorageConversion {
        generation,
        incarnation,
        source: StorageMode::Schemaless,
    }
}

#[test]
fn a_collection_no_conversion_touched_takes_the_catalog_mode() {
    assert_eq!(resolved_mode(&strict(), None, INCARNATION, None), strict());
}

/// The rows converted and the catalog row has not followed. A restart in
/// this window reads the rows with the record's mode.
#[test]
fn rows_ahead_of_the_catalog_take_the_record() {
    let applied = record(1, INCARNATION);
    assert_eq!(
        resolved_mode(&StorageMode::Schemaless, None, INCARNATION, Some(&applied)),
        strict()
    );
}

/// The catalog row reached this replica ahead of the data-group entry.
/// The rows still hold the source mode, and a write here encodes in it.
#[test]
fn a_catalog_ahead_of_the_rows_takes_the_source() {
    let cataloged = stamp(1, INCARNATION);
    assert_eq!(
        resolved_mode(&strict(), Some(&cataloged), INCARNATION, None),
        StorageMode::Schemaless
    );
}

/// In step, the catalog row names the rows, with any ALTER after the
/// conversion.
#[test]
fn rows_and_catalog_in_step_take_the_catalog_mode() {
    let applied = record(2, INCARNATION);
    let cataloged = stamp(2, INCARNATION);
    assert_eq!(
        resolved_mode(
            &StorageMode::Schemaless,
            Some(&cataloged),
            INCARNATION,
            Some(&applied)
        ),
        StorageMode::Schemaless
    );
}

/// A same-name recreate holds rows no earlier conversion touched.
#[test]
fn another_incarnation_counts_as_absent() {
    let old = Hlc::new(1, 0);
    let applied = record(1, old);
    let cataloged = stamp(1, old);
    assert_eq!(
        resolved_mode(&StorageMode::Schemaless, None, INCARNATION, Some(&applied)),
        StorageMode::Schemaless
    );
    assert_eq!(
        resolved_mode(&strict(), Some(&cataloged), INCARNATION, None),
        strict()
    );
}
