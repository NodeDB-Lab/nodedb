use super::*;

fn row(pairs: Vec<(&str, Value)>) -> ShapedRow {
    pairs.into_iter().map(|(k, v)| (k.to_owned(), v)).collect()
}

#[test]
fn collect_numeric_stats() {
    let rows: Vec<ShapedRow> = (0..100)
        .map(|i| {
            row(vec![
                ("id", Value::Integer(i)),
                ("value", Value::Float(i as f64 * 1.5)),
            ])
        })
        .collect();
    let stats = collect_stats_from_rows(9, 1, "test", &["id".into()], &rows, 0);
    assert_eq!(stats.len(), 1);
    assert_eq!(stats[0].row_count, 100);
    assert_eq!(stats[0].null_count, 0);
    assert_eq!(stats[0].min_value, Some("0".to_string()));
    assert_eq!(stats[0].max_value, Some("99".to_string()));
    assert_eq!(stats[0].distinct_count, 100);
}

#[test]
fn collect_with_nulls() {
    let rows = vec![
        row(vec![("name", Value::String("alice".into()))]),
        row(vec![("name", Value::Null)]),
        row(vec![("other", Value::Integer(1))]),
    ];
    let stats = collect_stats_from_rows(9, 1, "t", &["name".into()], &rows, 0);
    assert_eq!(stats[0].null_count, 2); // null + missing field
    assert_eq!(stats[0].distinct_count, 1);
}

/// A native row's Decimal, UUID and instant cells give the statistics
/// their plain-stored text gives.
#[test]
fn native_cells_count_as_their_plain_text() {
    let at = nodedb_types::NdbDateTime::from_micros(1_583_402_400_000_000);
    let native = vec![row(vec![
        ("price", Value::Decimal("12.50".parse().unwrap())),
        (
            "uid",
            Value::Uuid("550e8400-e29b-41d4-a716-446655440000".into()),
        ),
        ("seen", Value::DateTime(at)),
    ])];
    let plain = vec![row(vec![
        ("price", Value::String("12.50".into())),
        (
            "uid",
            Value::String("550e8400-e29b-41d4-a716-446655440000".into()),
        ),
        ("seen", Value::String(at.to_string())),
    ])];
    let columns = ["price".into(), "uid".into(), "seen".into()];
    let from_native = collect_stats_from_rows(9, 1, "t", &columns, &native, 0);
    let from_plain = collect_stats_from_rows(9, 1, "t", &columns, &plain, 0);
    for (n, p) in from_native.iter().zip(&from_plain) {
        assert_eq!(n.column, p.column);
        assert_eq!(n.min_value, p.min_value);
        assert_eq!(n.max_value, p.max_value);
        assert_eq!(n.distinct_count, p.distinct_count);
    }
}
