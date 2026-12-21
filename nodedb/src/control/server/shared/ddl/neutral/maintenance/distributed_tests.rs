use super::*;
use crate::control::security::catalog::column_stats::StoredColumnStats;

#[test]
fn merge_two_shards() {
    let a = StoredColumnStats {
        database_id: 4,
        tenant_id: 1,
        collection: "t".into(),
        column: "c".into(),
        row_count: 500,
        null_count: 10,
        distinct_count: 200,
        min_value: Some("10".into()),
        max_value: Some("500".into()),
        avg_value_len: None,
        analyzed_at: 0,
    };
    let b = StoredColumnStats {
        database_id: 4,
        tenant_id: 1,
        collection: "t".into(),
        column: "c".into(),
        row_count: 300,
        null_count: 5,
        distinct_count: 150,
        min_value: Some("5".into()),
        max_value: Some("800".into()),
        avg_value_len: None,
        analyzed_at: 0,
    };

    let merged = merge_column_stats(&[a, b]).unwrap();
    assert_eq!(merged.row_count, 800);
    assert_eq!(merged.null_count, 15);
    assert_eq!(merged.distinct_count, 200);
    assert_eq!(merged.min_value, Some("10".into())); // "10" < "5" lexically
    assert_eq!(merged.max_value, Some("800".into()));
}
