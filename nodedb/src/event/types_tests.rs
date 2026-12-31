use super::*;

#[test]
fn row_id_display() {
    let id = RowId::row(RowIdentity::from_user_key("doc-123"));
    assert_eq!(id.as_str(), "doc-123");
    assert_eq!(id.to_string(), "doc-123");
}

#[test]
fn row_id_surrogate_identity_is_decimal() {
    let id = RowId::row(RowIdentity::for_surrogate(nodedb_types::Surrogate::new(9)));
    assert_eq!(id.as_str(), "9");
}

#[test]
fn row_id_batch_and_heartbeat_text() {
    assert_eq!(RowId::Batch.as_str(), "_batch");
    assert_eq!(RowId::Heartbeat.as_str(), "");
}

#[test]
fn row_id_edge_matches_graph_cdc_composition() {
    let id = RowId::edge(
        EdgeEndpoints {
            src: "a",
            src_surrogate: Surrogate::new(1),
            dst: "b",
            dst_surrogate: Surrogate::new(2),
        },
        "KNOWS",
    );
    assert_eq!(
        id.as_str(),
        crate::event::graph_cdc::edge_row_id("a", "KNOWS", "b").as_str()
    );
    match id {
        RowId::Edge(edge) => {
            assert_eq!(edge.src(), "a");
            assert_eq!(edge.label(), "KNOWS");
            assert_eq!(edge.dst(), "b");
            assert_eq!(edge.src_surrogate(), Surrogate::new(1));
            assert_eq!(edge.dst_surrogate(), Surrogate::new(2));
        }
        other => panic!("expected edge row id, got {other:?}"),
    }
}

#[test]
fn write_op_display() {
    assert_eq!(WriteOp::Insert.to_string(), "INSERT");
    assert_eq!(
        WriteOp::BulkInsert { count: 42 }.to_string(),
        "BULK_INSERT(42)"
    );
}

#[test]
fn event_source_display() {
    assert_eq!(EventSource::User.to_string(), "user");
    assert_eq!(EventSource::RaftFollower.to_string(), "raft_follower");
    assert_eq!(EventSource::Restore.to_string(), "restore");
}

#[test]
fn every_event_source_name_round_trips_through_serde_and_from_name() {
    for source in [
        EventSource::User,
        EventSource::Trigger,
        EventSource::RaftFollower,
        EventSource::CrdtSync,
        EventSource::Deferred,
        EventSource::Restore,
        EventSource::ImplicitClient,
        EventSource::InternalSink,
    ] {
        assert_eq!(EventSource::from_name(source.as_str()), Some(source));
        let json = sonic_rs::to_string(&source).expect("encode source");
        assert_eq!(json, format!("\"{}\"", source.as_str()));
        let decoded: EventSource = sonic_rs::from_str(&json).expect("decode source");
        assert_eq!(decoded, source);
    }
    assert_eq!(EventSource::from_name("unknown"), None);
}

#[test]
fn every_event_source_round_trips_through_its_wal_code() {
    for source in [
        EventSource::User,
        EventSource::Trigger,
        EventSource::RaftFollower,
        EventSource::CrdtSync,
        EventSource::Deferred,
        EventSource::Restore,
        EventSource::ImplicitClient,
        EventSource::InternalSink,
    ] {
        assert_ne!(source.wal_code(), nodedb_wal::NO_EVENT_SOURCE);
        assert_eq!(EventSource::from_wal_code(source.wal_code()), Some(source));
    }
    assert_eq!(
        EventSource::from_wal_code(nodedb_wal::NO_EVENT_SOURCE),
        None
    );
}

/// An implicit statement transaction's rows fire ASYNC triggers, as an
/// autocommit write's do, and never DEFERRED ones.
#[test]
fn an_implicit_client_transaction_fires_async_triggers() {
    assert_eq!(
        EventSource::ImplicitClient.committed_row_source(),
        EventSource::User
    );
    assert_eq!(
        EventSource::ImplicitClient.committed_other_source(),
        EventSource::User
    );
    assert_eq!(
        EventSource::ImplicitClient.committed_row_override(EventSource::Trigger),
        EventSource::Trigger
    );
    assert_eq!(
        EventSource::RaftFollower.committed_row_override(EventSource::Trigger),
        EventSource::RaftFollower
    );
}

#[test]
fn only_a_client_transaction_fires_deferred_triggers() {
    assert_eq!(
        EventSource::User.committed_row_source(),
        EventSource::Deferred
    );
    for source in [
        EventSource::Trigger,
        EventSource::RaftFollower,
        EventSource::CrdtSync,
        EventSource::Deferred,
        EventSource::Restore,
    ] {
        assert_eq!(source.committed_row_source(), source);
    }
}

/// Outside the default database the event names its collection
/// qualified, and the catalog name drops the qualifier. A bare name
/// there names no catalog collection.
#[test]
fn bare_collection_strips_the_database_qualifier() {
    let mut event = crate::event::test_utils::write_event_in(DatabaseId::DEFAULT, "orders");
    assert_eq!(event.bare_collection(), Some("orders"));

    event.database_id = DatabaseId::new(7);
    event.collection = Arc::from("7/orders");
    assert_eq!(event.bare_collection(), Some("orders"));

    event.collection = Arc::from("orders");
    assert_eq!(event.bare_collection(), None);

    event.collection = Arc::from("8/orders");
    assert_eq!(event.bare_collection(), None);

    // The node-label stream is bare in every database.
    event.collection = Arc::from(crate::event::graph_cdc::GRAPH_LABEL_STREAM);
    assert_eq!(
        event.bare_collection(),
        Some(crate::event::graph_cdc::GRAPH_LABEL_STREAM)
    );
}

#[test]
fn write_event_construction() {
    let event = WriteEvent {
        sequence: 1,
        collection: Arc::from("orders"),
        op: WriteOp::Insert,
        row_id: RowId::row(RowIdentity::from_user_key("order-1")),
        lsn: Lsn::new(100),
        record: None,
        database_id: DatabaseId::DEFAULT,
        tenant_id: TenantId::new(1),
        vshard_id: VShardId::new(0),
        source: EventSource::User,
        new_value: Some(Arc::from(b"payload".as_slice())),
        old_value: None,
        system_time_ms: None,
        valid_time_ms: None,
        valid_interval: None,
        user_id: None,
        statement_digest: None,
        commit_hlc: Some(crate::event::test_utils::test_commit_hlc()),
        image_fault: None,
        crdt_bytes: Vec::new(),
    };
    assert_eq!(event.sequence, 1);
    assert_eq!(event.op, WriteOp::Insert);
    assert!(event.new_value.is_some());
    assert!(event.old_value.is_none());
}
