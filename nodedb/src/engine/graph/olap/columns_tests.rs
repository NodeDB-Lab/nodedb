use super::*;

#[test]
fn float64_column_basic() {
    let mut col = Float64Column::new(10);
    col.set(3, 0.75);
    col.set(7, 2.5);

    assert_eq!(col.get(3), Some(0.75));
    assert_eq!(col.get(7), Some(2.5));
    assert_eq!(col.get(0), None);
    assert_eq!(col.get_or(0, 0.0), 0.0);
    assert_eq!(col.count_present(), 2);
}

#[test]
fn int64_column_basic() {
    let mut col = Int64Column::new(5);
    col.set(0, 42);
    col.set(4, -1);

    assert_eq!(col.get(0), Some(42));
    assert_eq!(col.get(4), Some(-1));
    assert_eq!(col.get(2), None);
    assert_eq!(col.count_present(), 2);
}

#[test]
fn string_column_dictionary_encoding() {
    let mut col = StringColumn::new(5);
    col.set(0, "active");
    col.set(1, "inactive");
    col.set(2, "active"); // reuses dict entry
    col.set(3, "active"); // reuses dict entry

    assert_eq!(col.get(0), Some("active"));
    assert_eq!(col.get(1), Some("inactive"));
    assert_eq!(col.get(2), Some("active"));
    assert_eq!(col.get(4), None);

    // Dictionary should have only 2 unique values.
    assert_eq!(col.dictionary_size(), 2);
    assert_eq!(col.count_present(), 4);
}

#[test]
fn property_columns_multi_type() {
    let mut cols = PropertyColumns::new(10);
    cols.f64_column("weight").set(0, 0.5);
    cols.i64_column("count").set(0, 42);
    cols.string_column("status").set(0, "active");

    assert_eq!(cols.column_count(), 3);
    assert_eq!(cols.f64_columns["weight"].get(0), Some(0.5));
    assert_eq!(cols.i64_columns["count"].get(0), Some(42));
    assert_eq!(cols.string_columns["status"].get(0), Some("active"));
}

#[test]
fn property_columns_memory_estimate() {
    let mut cols = PropertyColumns::new(100);
    cols.f64_column("weight");
    cols.string_column("label");

    assert!(cols.estimated_memory_bytes() > 0);
}

#[test]
fn extract_edge_properties_from_store() {
    let dir = tempfile::tempdir().unwrap();
    let store =
        crate::engine::graph::edge_store::EdgeStore::open(&dir.path().join("graph.redb")).unwrap();

    // Edge with typed properties, stored as an edge write stores them.
    let uuid = "550e8400-e29b-41d4-a716-446655440000";
    let buf = nodedb_graph::encode_edge_properties(HashMap::from([
        ("weight".to_string(), nodedb_types::Value::Float(0.75)),
        (
            "label".to_string(),
            nodedb_types::Value::String("important".into()),
        ),
        (
            "price".to_string(),
            nodedb_types::Value::Decimal("12.50".parse().unwrap()),
        ),
        ("id".to_string(), nodedb_types::Value::Uuid(uuid.into())),
    ]))
    .unwrap();
    use crate::engine::graph::edge_store::EdgeRef;
    store
        .put_edge_versioned(
            EdgeRef::new(
                nodedb_types::DatabaseId::DEFAULT,
                nodedb_types::TenantId::new(1),
                "col",
                "alice",
                "KNOWS",
                "bob",
            ),
            &buf,
            1,
            1,
            i64::MAX,
        )
        .unwrap();

    let csr = crate::engine::graph::csr::rebuild::rebuild_from_store(&store).unwrap();

    let columns = extract_edge_properties(
        &store,
        &csr,
        nodedb_types::DatabaseId::DEFAULT,
        nodedb_types::TenantId::new(1),
        &["weight", "label", "price", "id"],
    )
    .unwrap();

    let alice_id = csr.node_id_raw("alice").unwrap();
    assert_eq!(columns.f64_columns["weight"].get(alice_id), Some(0.75));
    assert_eq!(columns.f64_columns["price"].get(alice_id), Some(12.5));
    assert_eq!(columns.string_columns["id"].get(alice_id), Some(uuid));
    assert_eq!(
        columns.string_columns["label"].get(alice_id),
        Some("important")
    );
}

#[test]
fn extract_empty_properties() {
    let dir = tempfile::tempdir().unwrap();
    let store =
        crate::engine::graph::edge_store::EdgeStore::open(&dir.path().join("graph.redb")).unwrap();

    use crate::engine::graph::edge_store::EdgeRef;
    store
        .put_edge_versioned(
            EdgeRef::new(
                nodedb_types::DatabaseId::DEFAULT,
                nodedb_types::TenantId::new(1),
                "col",
                "a",
                "L",
                "b",
            ),
            b"",
            1,
            1,
            i64::MAX,
        )
        .unwrap();

    let csr = crate::engine::graph::csr::rebuild::rebuild_from_store(&store).unwrap();
    let columns = extract_edge_properties(
        &store,
        &csr,
        nodedb_types::DatabaseId::DEFAULT,
        nodedb_types::TenantId::new(1),
        &["weight"],
    )
    .unwrap();

    // No properties extracted.
    assert!(columns.f64_columns.is_empty());
}
