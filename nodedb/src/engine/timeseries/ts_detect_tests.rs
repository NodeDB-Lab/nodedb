use super::super::columnar_memtable::TimeKind;
use super::*;

const MILLIS: ColumnType = ColumnType::Timestamp(TimeKind::Millis);

#[test]
fn detect_by_type() {
    let cols = vec![
        ("id".into(), ColumnType::Int64),
        ("ts".into(), MILLIS),
        ("value".into(), ColumnType::Float64),
    ];
    let result = detect_timestamp(&cols, None);
    assert_eq!(
        result,
        TsDetection::ByType {
            column_index: 1,
            column_name: "ts".into(),
        }
    );
}

#[test]
fn detect_by_name() {
    let cols = vec![
        ("id".into(), ColumnType::Int64),
        ("created_at".into(), ColumnType::Int64),
        ("value".into(), ColumnType::Float64),
    ];
    let result = detect_timestamp(&cols, None);
    assert_eq!(
        result,
        TsDetection::ByName {
            column_index: 1,
            column_name: "created_at".into(),
        }
    );
}

#[test]
fn detect_by_name_case_insensitive() {
    // CamelCase "EventTimestamp" doesn't match exact lowercase name check.
    let cols_camel: Vec<(String, ColumnType)> = vec![
        ("EventTimestamp".into(), ColumnType::Int64),
        ("value".into(), ColumnType::Float64),
    ];
    assert!(!matches!(
        detect_timestamp(&cols_camel, None),
        TsDetection::ByName { .. }
    ));

    // Lowercase "event_timestamp" does match.
    let cols_lower: Vec<(String, ColumnType)> = vec![
        ("event_timestamp".into(), ColumnType::Int64),
        ("value".into(), ColumnType::Float64),
    ];
    assert!(matches!(
        detect_timestamp(&cols_lower, None),
        TsDetection::ByName { .. }
    ));
}

#[test]
fn detect_by_value_heuristic_ms() {
    let cols = vec![
        ("t".into(), ColumnType::Int64),
        ("value".into(), ColumnType::Float64),
    ];
    // Epoch milliseconds around 2024.
    let values = vec![
        1_704_067_200_000,
        1_704_153_600_000,
        1_704_240_000_000,
        1_704_326_400_000,
        1_704_412_800_000,
    ];
    let result = detect_timestamp(&cols, Some(&values));
    assert!(matches!(result, TsDetection::ByValueHeuristic { .. }));
    assert!(result.is_weak());
}

#[test]
fn detect_by_value_heuristic_seconds() {
    let cols = vec![
        ("epoch".into(), ColumnType::Int64),
        ("val".into(), ColumnType::Float64),
    ];
    let values = vec![1_704_067_200, 1_704_153_600, 1_704_240_000];
    let result = detect_timestamp(&cols, Some(&values));
    assert!(matches!(result, TsDetection::ByValueHeuristic { .. }));
}

#[test]
fn no_detection() {
    let cols = vec![
        ("id".into(), ColumnType::Int64),
        ("value".into(), ColumnType::Float64),
    ];
    // Non-epoch values.
    let values = vec![1, 2, 3, 4, 5];
    let result = detect_timestamp(&cols, Some(&values));
    assert_eq!(result, TsDetection::NotFound);
}

#[test]
fn type_takes_priority_over_name() {
    let cols = vec![
        ("timestamp".into(), ColumnType::Int64), // name match
        ("t".into(), MILLIS),                    // type match
    ];
    let result = detect_timestamp(&cols, None);
    // Type should win.
    assert_eq!(
        result,
        TsDetection::ByType {
            column_index: 1,
            column_name: "t".into(),
        }
    );
}

#[test]
fn name_takes_priority_over_value() {
    let cols = vec![
        ("event_time".into(), ColumnType::Int64),
        ("other".into(), ColumnType::Int64),
    ];
    let values = vec![1_704_067_200_000]; // epoch-like
    let result = detect_timestamp(&cols, Some(&values));
    // Name should win.
    assert!(matches!(result, TsDetection::ByName { .. }));
}
