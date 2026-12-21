use super::*;

#[test]
fn consumed_join_token_state_survives_reopen() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("system.redb");
    let state = nodedb_cluster::JoinTokenState {
        token_hash: [7; 32],
        lifecycle: nodedb_cluster::JoinTokenLifecycle::Consumed {
            node_addr: "127.0.0.1:9000".parse().unwrap(),
            lease_id: [8; 16],
            ts_ms: 55,
            recovery_bundle: vec![9, 10],
        },
        expires_at_ms: 99,
        attempt: 1,
    };
    {
        let cat = SystemCatalog::open(&path).unwrap();
        cat.put_join_token_state(&state).unwrap();
    }
    let cat = SystemCatalog::open(&path).unwrap();
    let loaded = cat.list_join_token_states().unwrap();
    assert_eq!(loaded.len(), 1);
    assert!(matches!(
        loaded[0].lifecycle,
        nodedb_cluster::JoinTokenLifecycle::Consumed { ts_ms: 55, .. }
    ));
}
