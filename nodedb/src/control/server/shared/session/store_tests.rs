use super::*;

fn address(port: u16) -> std::net::SocketAddr {
    std::net::SocketAddr::from(([127, 0, 0, 1], port))
}

#[test]
fn session_cleanup() {
    let store = SessionStore::new();
    let addr: std::net::SocketAddr = "127.0.0.1:5000".parse().unwrap();
    store.ensure_session(addr);
    assert_eq!(store.count(), 1);

    store.remove(addr);
    assert_eq!(store.count(), 0);
}

fn task() -> nodedb_physical::physical_task::PhysicalTask {
    nodedb_physical::physical_task::PhysicalTask {
        tenant_id: TenantId::new(1),
        database_id: DatabaseId::DEFAULT,
        vshard_id: crate::types::VShardId::new(1),
        plan: nodedb_physical::physical_plan::PhysicalPlan::Meta(
            nodedb_physical::physical_plan::MetaOp::WalAppend {
                payload: Vec::new(),
            },
        ),
        post_set_op: nodedb_physical::physical_task::PostSetOp::None,
        txn_id: None,
    }
}

#[test]
fn rollback_and_database_switch_clear_aligned_lease_holders() {
    use std::sync::Arc;

    use crate::control::lease::QueryLeaseScope;

    let store = SessionStore::new();
    let addr: std::net::SocketAddr = "127.0.0.1:6011".parse().expect("address");
    store.ensure_session(addr);
    let scope = Arc::new(QueryLeaseScope::empty());
    store.begin(addr).expect("begin");
    assert!(store.buffer_write(addr, task()));
    assert!(store.attach_tx_lease_scope_since(addr, 0, Arc::clone(&scope)));
    store.rollback(addr).expect("rollback");
    store.read_session(addr, |session| {
        assert!(session.tx_buffer.is_empty());
        assert!(session.tx_lease_scopes.is_empty());
        assert_eq!(session.tx_buffer.len(), session.tx_lease_scopes.len());
    });

    store.begin(addr).expect("begin");
    assert!(store.buffer_write(addr, task()));
    assert!(store.attach_tx_lease_scope_since(addr, 0, scope));
    store.reset_for_database_switch(addr, DatabaseId::new(2));
    store.read_session(addr, |session| {
        assert!(session.tx_buffer.is_empty());
        assert!(session.tx_lease_scopes.is_empty());
        assert_eq!(session.tx_buffer.len(), session.tx_lease_scopes.len());
    });
}

#[test]
fn database_switch_clears_all_cursors() {
    let store = SessionStore::new();
    let session = address(4998);
    store.ensure_session(session);
    store.declare_cursor(
        session,
        "previous_database_cursor".into(),
        crate::control::server::response_shape::types::ShapedRows::text_rows(
            vec!["v".to_string()],
            vec![serde_json::Map::from_iter([(
                "v".to_string(),
                serde_json::Value::from("old row"),
            )])],
        ),
        false,
        true,
    );

    store.reset_for_database_switch(session, DatabaseId::new(2));

    assert!(matches!(
        store.fetch_cursor(session, "previous_database_cursor", 1),
        Err(crate::Error::BadRequest { detail }) if detail == "cursor \"previous_database_cursor\" does not exist"
    ));
}

#[test]
fn connections_by_database_counts_only_typed_connections() {
    let store = SessionStore::new();
    let metadata = ConnectionMetadata {
        peer_addr: address(4000),
        local_addr: address(5432),
    };
    let ids: Vec<ConnectionId> = (1..=4).map(|n| ConnectionId::new(n).unwrap()).collect();
    for id in &ids {
        store.register_connection(*id, metadata).unwrap();
    }
    store.set_current_database(ids[0], DatabaseId::new(7));
    store.set_current_database(ids[1], DatabaseId::new(7));
    store.set_current_database(ids[2], DatabaseId::new(8));
    store.ensure_session(address(4001));
    store.set_current_database(address(4001), DatabaseId::new(9));

    let counts = store.connections_by_database();
    assert_eq!(counts.get(&DatabaseId::new(7)), Some(&2));
    assert_eq!(counts.get(&DatabaseId::new(8)), Some(&1));
    assert_eq!(counts.get(&DatabaseId::DEFAULT), Some(&1));
    assert_eq!(counts.get(&DatabaseId::new(9)), None);
    assert_eq!(counts.values().sum::<u64>(), 4);
}

#[test]
fn typed_connections_with_same_peer_are_isolated() {
    let store = SessionStore::new();
    let peer = address(4000);
    let first = ConnectionId::new(1).unwrap();
    let second = ConnectionId::new(2).unwrap();
    let first_metadata = ConnectionMetadata {
        peer_addr: peer,
        local_addr: address(5432),
    };
    let second_metadata = ConnectionMetadata {
        peer_addr: peer,
        local_addr: address(6432),
    };
    store.register_connection(first, first_metadata).unwrap();
    store.register_connection(second, second_metadata).unwrap();

    store.set_current_database(first, DatabaseId::new(1));
    store.set_current_database(second, DatabaseId::new(2));
    assert_eq!(store.get_current_database(first), Some(DatabaseId::new(1)));
    assert_eq!(store.get_current_database(second), Some(DatabaseId::new(2)));
    assert_eq!(store.connection_metadata(first), Some(first_metadata));
    assert_eq!(store.connection_metadata(second), Some(second_metadata));

    store.remove(first);
    assert_eq!(store.get_current_database(first), None);
    assert_eq!(store.get_current_database(second), Some(DatabaseId::new(2)));
}

#[test]
fn duplicate_typed_connection_is_rejected_without_overwrite() {
    let store = SessionStore::new();
    let id = ConnectionId::new(7).unwrap();
    let first = ConnectionMetadata {
        peer_addr: address(4001),
        local_addr: address(5432),
    };
    let second = ConnectionMetadata {
        peer_addr: address(4002),
        local_addr: address(6432),
    };
    store.register_connection(id, first).unwrap();
    assert_eq!(
        store.register_connection(id, second),
        Err(ConnectionRegistrationError::Duplicate(id))
    );
    assert_eq!(store.connection_metadata(id), Some(first));
}

#[test]
fn typed_snapshot_excludes_legacy_and_sorts_by_connection_id() {
    let store = SessionStore::new();
    store.ensure_session(address(4999));
    let later = ConnectionId::new(9).unwrap_or_else(|_| unreachable!());
    let earlier = ConnectionId::new(2).unwrap_or_else(|_| unreachable!());
    let metadata = ConnectionMetadata {
        peer_addr: address(4004),
        local_addr: address(5432),
    };
    assert!(store.register_connection(later, metadata).is_ok());
    assert!(store.register_connection(earlier, metadata).is_ok());
    let snapshot = store.connection_snapshot_with_state();
    assert_eq!(snapshot.len(), 2);
    assert_eq!(snapshot[0].0, earlier);
    assert_eq!(snapshot[1].0, later);
}

#[test]
fn legacy_address_session_is_distinct_from_typed_connection() {
    let store = SessionStore::new();
    let peer = address(4003);
    let id = ConnectionId::new(9).unwrap();
    store.ensure_session(peer);
    store
        .register_connection(
            id,
            ConnectionMetadata {
                peer_addr: peer,
                local_addr: address(5432),
            },
        )
        .unwrap();
    store.set_current_database(peer, DatabaseId::new(3));
    store.set_current_database(id, DatabaseId::new(4));
    assert_eq!(store.get_current_database(peer), Some(DatabaseId::new(3)));
    assert_eq!(store.get_current_database(id), Some(DatabaseId::new(4)));
}
