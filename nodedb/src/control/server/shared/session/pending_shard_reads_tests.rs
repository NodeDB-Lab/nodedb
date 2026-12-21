use super::super::conn_scope;
use super::*;

fn session_id() -> SessionId {
    SessionId::from(
        "127.0.0.1:5611"
            .parse::<std::net::SocketAddr>()
            .expect("test address"),
    )
}

fn reads(engine: EngineTag, collection: Option<&str>) -> ShardReads {
    ShardReads {
        engine,
        tenant_id: TenantId::new(1),
        database_id: DatabaseId::DEFAULT,
        collection: collection.map(str::to_owned),
        shards: vec![VShardId::new(3), VShardId::new(9)],
    }
}

fn store_in_block() -> (SessionStore, SessionId) {
    let sessions = SessionStore::new();
    let session_id = session_id();
    sessions.ensure_session(match session_id {
        SessionId::LegacySocket(addr) => addr,
        SessionId::Connection(_) => unreachable!("legacy test identity"),
    });
    sessions.begin(session_id).expect("begin");
    (sessions, session_id)
}

#[tokio::test]
async fn each_observed_vshard_becomes_one_homed_entry() {
    let (sessions, session_id) = store_in_block();
    conn_scope::scoped(async {
        note(reads(EngineTag::Graph, Some("db1.edges")));
        record_pending(&sessions, session_id);
    })
    .await;
    let entries = sessions.take_read_set(session_id);
    assert_eq!(entries.len(), 2);
    assert_eq!(entries[0].home, Some(VShardId::new(3)));
    assert_eq!(entries[1].home, Some(VShardId::new(9)));
    assert!(entries.iter().all(|e| e.observed_at.is_none()));
    assert!(entries.iter().all(|e| e.key == ReadKey::Predicate));
    assert!(entries.iter().all(|e| e.collection == "db1.edges"));
    assert!(entries.iter().all(|e| e.engine == EngineTag::Graph));
}

#[tokio::test]
async fn entries_carry_the_engine_that_served_the_read() {
    let (sessions, session_id) = store_in_block();
    conn_scope::scoped(async {
        note(reads(EngineTag::Graph, Some("db1.edges")));
        note(reads(EngineTag::ClusterArray, Some("db1.grid")));
        record_pending(&sessions, session_id);
    })
    .await;
    let entries = sessions.take_read_set(session_id);
    assert_eq!(entries.len(), 4);
    assert!(
        entries[..2]
            .iter()
            .all(|e| e.engine == EngineTag::Graph && e.collection == "db1.edges")
    );
    assert!(
        entries[2..]
            .iter()
            .all(|e| e.engine == EngineTag::ClusterArray && e.collection == "db1.grid")
    );
}

#[tokio::test]
async fn a_read_outside_a_transaction_block_records_nothing() {
    let sessions = SessionStore::new();
    let session_id = session_id();
    conn_scope::scoped(async {
        note(reads(EngineTag::ClusterArray, None));
        record_pending(&sessions, session_id);
        assert!(take().is_empty(), "the pending reads are drained");
    })
    .await;
    assert!(sessions.take_read_set(session_id).is_empty());
}
