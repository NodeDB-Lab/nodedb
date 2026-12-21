use super::*;
use crate::engine::timeseries::columnar_memtable::TsDecimalTypmod;

const MILLIS: ColumnType = ColumnType::Timestamp(TimeKind::Millis);
const NAIVE: ColumnType = ColumnType::Timestamp(TimeKind::Instant(InstantKind::Naive));
const UTC: ColumnType = ColumnType::Timestamp(TimeKind::Instant(InstantKind::Utc));

#[test]
fn time_key_is_the_timestamp_column_whatever_its_declared_type() {
    assert!(memtable_column_type("BIGINT TIME_KEY", true).is_time());
    assert!(memtable_column_type("TIMESTAMP TIME_KEY", true).is_time());
    assert!(memtable_column_type("TIMESTAMPTZ", true).is_time());
    assert!(memtable_column_type("TEXT", true).is_time());
}

/// The kind follows the declared type: a `BIGINT` time key reads back as
/// the integer stored, a `TIMESTAMP` as a naive instant, a `TIMESTAMPTZ`
/// as a UTC instant. The system-time column is engine-assigned and reads
/// back as milliseconds.
#[test]
fn time_kind_follows_the_declared_type() {
    assert_eq!(memtable_column_type("BIGINT TIME_KEY", true), MILLIS);
    assert_eq!(memtable_column_type("TIMESTAMP TIME_KEY", true), NAIVE);
    assert_eq!(memtable_column_type("timestamp", true), NAIVE);
    assert_eq!(memtable_column_type("TIMESTAMPTZ", true), UTC);
    assert_eq!(memtable_column_type("TIMESTAMPTZ", false), UTC);
    assert_eq!(memtable_column_type("SYSTEM_TIMESTAMP", false), MILLIS);
    assert_eq!(memtable_column_type("SYSTEM_TIMESTAMP", true), MILLIS);
}

#[test]
fn group_key_kind_comes_from_the_column_kind() {
    assert_eq!(
        kind_of_storage(NAIVE),
        TsGroupKeyKind::Instant(InstantKind::Naive)
    );
    assert_eq!(
        kind_of_storage(UTC),
        TsGroupKeyKind::Instant(InstantKind::Utc)
    );
    assert_eq!(kind_of_storage(MILLIS), TsGroupKeyKind::Integer);
    assert_eq!(kind_of_storage(ColumnType::Int64), TsGroupKeyKind::Integer);
    assert_eq!(kind_of_storage(ColumnType::Float64), TsGroupKeyKind::Float);
    assert_eq!(kind_of_storage(ColumnType::Symbol), TsGroupKeyKind::Text);
    assert_eq!(kind_of_storage(ColumnType::Text), TsGroupKeyKind::Text);
    assert_eq!(
        kind_of_storage(ColumnType::Decimal(None)),
        TsGroupKeyKind::Decimal
    );
    assert_eq!(kind_of_storage(ColumnType::Uuid), TsGroupKeyKind::Uuid);
    assert_eq!(kind_of_storage(ColumnType::Bool), TsGroupKeyKind::Bool);
}

#[test]
fn declared_types_map_onto_memtable_storage() {
    assert_eq!(memtable_column_type("BIGINT", false), ColumnType::Int64);
    assert_eq!(
        memtable_column_type("INT NOT NULL", false),
        ColumnType::Int64
    );
    assert_eq!(memtable_column_type("FLOAT", false), ColumnType::Float64);
    assert_eq!(memtable_column_type("BOOLEAN", false), ColumnType::Bool);
    assert_eq!(
        memtable_column_type("DECIMAL", false),
        ColumnType::Decimal(None)
    );
    assert_eq!(
        memtable_column_type("DECIMAL(10,2)", false),
        ColumnType::Decimal(Some(TsDecimalTypmod {
            precision: 10,
            scale: 2
        }))
    );
    assert_eq!(memtable_column_type("TEXT", false), ColumnType::Text);
    assert_eq!(memtable_column_type("VARCHAR", false), ColumnType::Text);
    assert_eq!(memtable_column_type("VARCHAR(64)", false), ColumnType::Text);
    assert_eq!(memtable_column_type("STRING", false), ColumnType::Text);
    assert_eq!(memtable_column_type("UUID", false), ColumnType::Uuid);
}

/// Only the `SYMBOL` keyword declares a series dimension, in any case and
/// with any trailing modifier.
#[test]
fn symbol_declares_a_dimension() {
    assert_eq!(memtable_column_type("SYMBOL", false), ColumnType::Symbol);
    assert_eq!(memtable_column_type("symbol", false), ColumnType::Symbol);
    assert_eq!(
        memtable_column_type("SYMBOL NOT NULL", false),
        ColumnType::Symbol
    );
    assert_eq!(memtable_column_type("SYMBOL,", false), ColumnType::Symbol);
    assert_eq!(memtable_column_type("SYMBOLS", false), ColumnType::Text);
    assert!(memtable_column_type("SYMBOL", true).is_time());
}

#[test]
fn a_second_timestamp_column_is_still_a_timestamp_column() {
    // Only the designated key drives partitioning, but a non-key
    // timestamp column keeps timestamp storage — its value comes from the
    // row, not from the ingest line's clock.
    assert_eq!(memtable_column_type("TIMESTAMP", false), NAIVE);
}

#[test]
fn unknown_types_fall_back_to_text() {
    assert_eq!(
        memtable_column_type("SOMETHING_ELSE", false),
        ColumnType::Text
    );
    assert_eq!(memtable_column_type("", false), ColumnType::Text);
}
