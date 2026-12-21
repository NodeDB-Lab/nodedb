use super::*;

#[test]
fn hll_cardinality_estimate() {
    let mut stats = ColumnStats::new();
    for i in 0..1000 {
        stats.observe(Some(&serde_json::Value::String(format!("value_{i}"))));
    }
    // HLL with 256 registers should be within ~20% of 1000.
    assert!(
        stats.distinct_count > 700,
        "too low: {}",
        stats.distinct_count
    );
    assert!(
        stats.distinct_count < 1400,
        "too high: {}",
        stats.distinct_count
    );
}

#[test]
fn min_max_tracking() {
    let mut stats = ColumnStats::new();
    for v in &["charlie", "alice", "bob"] {
        stats.observe(Some(&serde_json::Value::String(v.to_string())));
    }
    assert_eq!(stats.min_value.as_deref(), Some("alice"));
    assert_eq!(stats.max_value.as_deref(), Some("charlie"));
    assert_eq!(stats.non_null_count, 3);
    assert_eq!(stats.null_count, 0);
}

#[test]
fn null_tracking() {
    let mut stats = ColumnStats::new();
    stats.observe(None);
    stats.observe(Some(&serde_json::Value::Null));
    stats.observe(Some(&serde_json::Value::String("val".into())));
    assert_eq!(stats.null_count, 2);
    assert_eq!(stats.non_null_count, 1);
    assert_eq!(stats.row_count, 3);
}

#[test]
fn eq_selectivity() {
    let mut stats = ColumnStats::new();
    for i in 0..100 {
        stats.observe(Some(&serde_json::Value::String(format!("v{i}"))));
    }
    let sel = stats.eq_selectivity();
    assert!(sel > 0.005 && sel < 0.02, "selectivity: {sel}");
}

#[test]
fn transactional_observe_rejects_corrupt_stats_and_abort_retains_prior_bytes() {
    let dir = tempfile::tempdir().unwrap();
    let db = Arc::new(GatedDatabase::create(dir.path().join("stats.redb")).unwrap());
    let store = StatsStore::open(Arc::clone(&db)).unwrap();
    let key = "0:1:users:name";
    let corrupt = [0xc1];
    store.restore(key, Some(&corrupt)).unwrap();

    let txn = db.begin_write().unwrap();
    let result =
        store.observe_document_in_txn(&txn, 0, 1, "users", &serde_json::json!({"name": "Alice"}));
    match result {
        Err(crate::Error::Storage { engine, detail }) => {
            assert_eq!(engine, "stats");
            assert!(detail.contains("deserialize"), "{detail}");
            assert!(detail.contains(key), "{detail}");
        }
        other => panic!("expected a stats storage error, got {other:?}"),
    }
    txn.abort().unwrap();

    let read = db.begin_read().unwrap();
    let table = read.open_table(COLUMN_STATS).unwrap();
    let retained = table.get(key).unwrap().unwrap();
    assert_eq!(retained.value(), corrupt.as_slice());
}

#[test]
fn stats_store_roundtrip() {
    let dir = tempfile::tempdir().unwrap();
    let db = Arc::new(GatedDatabase::create(dir.path().join("stats.redb")).unwrap());
    let store = StatsStore::open(db).unwrap();

    let mut stats = ColumnStats::new();
    stats.observe(Some(&serde_json::Value::String("hello".into())));
    store.put(0, 1, "users", "name", &stats).unwrap();

    let loaded = store.get(0, 1, "users", "name").unwrap().unwrap();
    assert_eq!(loaded.row_count, 1);
    assert_eq!(loaded.non_null_count, 1);
    assert_eq!(loaded.min_value, Some("hello".to_string()));
}
