use super::*;

fn row(id: &str) -> TriggerBatchRow {
    TriggerBatchRow::from_decoded(Some(HashMap::new()), None, id.to_string())
}

#[test]
fn collect_up_to_batch_size() {
    let mut c = TriggerBatchCollector::new(3);
    assert!(
        c.push(
            "orders",
            "INSERT",
            nodedb_types::DatabaseId::DEFAULT,
            1,
            row("1")
        )
        .is_none()
    );
    assert!(
        c.push(
            "orders",
            "INSERT",
            nodedb_types::DatabaseId::DEFAULT,
            1,
            row("2")
        )
        .is_none()
    );
    // Third push fills the batch.
    let batch = c.push(
        "orders",
        "INSERT",
        nodedb_types::DatabaseId::DEFAULT,
        1,
        row("3"),
    );
    assert!(batch.is_some());
    let b = batch.unwrap();
    assert_eq!(b.rows.len(), 3);
    assert_eq!(b.collection, "orders");
}

#[test]
fn flush_partial_batch() {
    let mut c = TriggerBatchCollector::new(10);
    c.push(
        "orders",
        "INSERT",
        nodedb_types::DatabaseId::DEFAULT,
        1,
        row("1"),
    );
    c.push(
        "orders",
        "INSERT",
        nodedb_types::DatabaseId::DEFAULT,
        1,
        row("2"),
    );
    let batch = c.flush();
    assert!(batch.is_some());
    assert_eq!(batch.unwrap().rows.len(), 2);
    assert!(!c.has_pending());
}

#[test]
fn different_collection_flushes_old() {
    let mut c = TriggerBatchCollector::new(10);
    c.push(
        "orders",
        "INSERT",
        nodedb_types::DatabaseId::DEFAULT,
        1,
        row("1"),
    );
    c.push(
        "orders",
        "INSERT",
        nodedb_types::DatabaseId::DEFAULT,
        1,
        row("2"),
    );
    // Different collection → flushes "orders" batch.
    let flushed = c.push(
        "users",
        "INSERT",
        nodedb_types::DatabaseId::DEFAULT,
        1,
        row("3"),
    );
    assert!(flushed.is_some());
    let b = flushed.unwrap();
    assert_eq!(b.collection, "orders");
    assert_eq!(b.rows.len(), 2);
    // "users" batch is now pending.
    assert!(c.has_pending());
    let users_batch = c.flush().unwrap();
    assert_eq!(users_batch.collection, "users");
    assert_eq!(users_batch.rows.len(), 1);
}

#[test]
fn different_operation_flushes_old() {
    let mut c = TriggerBatchCollector::new(10);
    c.push(
        "orders",
        "INSERT",
        nodedb_types::DatabaseId::DEFAULT,
        1,
        row("1"),
    );
    let flushed = c.push(
        "orders",
        "DELETE",
        nodedb_types::DatabaseId::DEFAULT,
        1,
        row("2"),
    );
    assert!(flushed.is_some());
    assert_eq!(flushed.unwrap().operation, "INSERT");
}

#[test]
fn empty_flush_returns_none() {
    let mut c = TriggerBatchCollector::new(10);
    assert!(c.flush().is_none());
}
