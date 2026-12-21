use super::*;

fn default_config() -> ColumnarMemtableConfig {
    ColumnarMemtableConfig {
        max_memory_bytes: 1024 * 1024,
        hard_memory_limit: 2 * 1024 * 1024,
        max_tag_cardinality: 1000,
    }
}

#[test]
fn empty_memtable() {
    let mt = ColumnarMemtable::new_metric(default_config());
    assert_eq!(mt.row_count(), 0);
    assert!(mt.is_empty());
    assert_eq!(mt.series_count(), 0);
}
