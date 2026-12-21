use super::*;

fn key(coll: &str) -> CollKey {
    (DatabaseId::new(1), TenantId::new(1), coll.to_string())
}

fn id(text: &str) -> RowIdentity {
    RowIdentity::from_user_key(text)
}

fn writes(overlay: &TxnOverlay) -> BodyWrites {
    let mut writes = overlay.body_writes(DatabaseId::new(1), TenantId::new(1));
    writes.rows.sort();
    writes.collections.sort();
    writes
}

#[test]
fn a_body_row_is_tagged_and_a_client_row_is_not() {
    let mut overlay = TxnOverlay::new();
    overlay.begin_staging(EventSource::ImplicitClient, [key("orders")]);
    overlay
        .insert_put(key("orders"), 1, &id("client"), vec![1])
        .unwrap();
    overlay.begin_staging(EventSource::Trigger, [key("orders"), key("edges")]);
    overlay
        .insert_put(key("orders"), 2, &id("body"), vec![2])
        .unwrap();
    // A body write to the client's row keeps it the client's.
    overlay
        .insert_put(key("orders"), 1, &id("client"), vec![3])
        .unwrap();

    assert_eq!(
        writes(&overlay),
        BodyWrites {
            rows: vec![("orders".to_string(), "body".to_string())],
            collections: vec!["edges".to_string()],
        }
    );
}

#[test]
fn a_savepoint_rollback_restores_the_tag() {
    let mut overlay = TxnOverlay::new();
    overlay.begin_staging(EventSource::User, []);
    overlay.begin_staging(EventSource::Trigger, []);
    overlay
        .insert_put(key("audit"), 1, &id("a"), vec![1])
        .unwrap();
    let marker = overlay.journal_len();
    overlay.begin_staging(EventSource::User, []);
    overlay
        .insert_put(key("audit"), 1, &id("a"), vec![2])
        .unwrap();
    assert!(writes(&overlay).rows.is_empty());

    overlay.rollback_to(marker).unwrap();
    assert_eq!(
        writes(&overlay).rows,
        vec![("audit".to_string(), "a".to_string())]
    );
}

#[test]
fn a_transaction_no_client_wrote_reports_no_body_rows() {
    let mut overlay = TxnOverlay::new();
    overlay.begin_staging(EventSource::Trigger, [key("audit")]);
    overlay
        .insert_put(key("audit"), 1, &id("a"), vec![1])
        .unwrap();
    assert_eq!(writes(&overlay), BodyWrites::default());
}

/// A savepoint rollback that removes a collection's only write leaves the
/// collection out of the commit's groups.
#[test]
fn a_savepoint_rollback_rewinds_the_collection_sets() {
    let mut overlay = TxnOverlay::new();
    overlay.begin_staging(EventSource::User, [key("orders")]);
    overlay
        .insert_put(key("orders"), 1, &id("o1"), vec![1])
        .unwrap();
    let marker = overlay.journal_len();
    overlay.begin_staging(EventSource::Trigger, [key("purged")]);
    overlay.mark_truncated(key("purged")).unwrap();
    assert_eq!(writes(&overlay).collections, vec!["purged".to_string()]);

    overlay.rollback_to(marker).unwrap();
    assert_eq!(writes(&overlay), BodyWrites::default());
}

/// Rolling back to before the first client write forgets that a client
/// wrote: the body rows staged later are the transaction's own.
#[test]
fn a_savepoint_rollback_rewinds_the_first_client_write() {
    let mut overlay = TxnOverlay::new();
    let marker = overlay.journal_len();
    overlay.begin_staging(EventSource::User, [key("orders")]);
    overlay.rollback_to(marker).unwrap();
    overlay.begin_staging(EventSource::Trigger, [key("audit")]);
    overlay
        .insert_put(key("audit"), 1, &id("a"), vec![1])
        .unwrap();
    assert_eq!(writes(&overlay), BodyWrites::default());
}

/// A graph edge a body staged is tagged by its edge row id, and a client
/// write of the same edge clears the tag. A savepoint rollback restores
/// it.
#[test]
fn a_body_graph_edge_is_tagged_per_row() {
    let edge = crate::event::graph_cdc::edge_row_id("a", "KNOWS", "b");
    let other = crate::event::graph_cdc::edge_row_id("a", "KNOWS", "c");
    let mut overlay = TxnOverlay::new();
    overlay.begin_staging(EventSource::User, [key("social")]);
    overlay.note_row(key("social"), id(&other), false).unwrap();
    overlay.begin_staging(EventSource::Trigger, [key("social")]);
    overlay.note_row(key("social"), id(&edge), false).unwrap();
    assert_eq!(
        writes(&overlay).rows,
        vec![("social".to_string(), edge.clone())]
    );

    let marker = overlay.journal_len();
    overlay.begin_staging(EventSource::User, [key("social")]);
    overlay.note_row(key("social"), id(&edge), true).unwrap();
    assert!(writes(&overlay).rows.is_empty());
    overlay.rollback_to(marker).unwrap();
    assert_eq!(writes(&overlay).rows, vec![("social".to_string(), edge)]);
}

/// A node-label delta a body staged is tagged by its node id on the
/// label stream.
#[test]
fn a_body_node_label_is_tagged_per_row() {
    let stream = crate::event::graph_cdc::GRAPH_LABEL_STREAM;
    let mut overlay = TxnOverlay::new();
    overlay.begin_staging(EventSource::User, [key("people")]);
    overlay
        .insert_put(key("people"), 1, &id("n1"), vec![1])
        .unwrap();
    overlay.begin_staging(EventSource::Trigger, [key(stream)]);
    overlay.note_row(key(stream), id("n1"), false).unwrap();
    assert_eq!(
        writes(&overlay).rows,
        vec![(stream.to_string(), "n1".to_string())]
    );
}

/// A CRDT row stages through the value journal, so a body's CRDT row is
/// tagged by its document id beside the client's row in the same
/// collection.
#[test]
fn a_body_crdt_row_is_tagged_per_row() {
    let mut overlay = TxnOverlay::new();
    overlay.begin_staging(EventSource::ImplicitClient, [key("notes")]);
    overlay
        .insert_put(key("notes"), 1, &id("client-note"), vec![1])
        .unwrap();
    overlay.begin_staging(EventSource::Trigger, [key("notes")]);
    overlay
        .insert_put(key("notes"), 2, &id("body-note"), vec![2])
        .unwrap();
    overlay
        .insert_tombstone(key("notes"), 3, &id("body-gone"))
        .unwrap();
    assert_eq!(
        writes(&overlay),
        BodyWrites {
            rows: vec![
                ("notes".to_string(), "body-gone".to_string()),
                ("notes".to_string(), "body-note".to_string()),
            ],
            collections: Vec::new(),
        }
    );
}
