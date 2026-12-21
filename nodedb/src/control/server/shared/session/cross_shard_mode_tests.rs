use std::net::SocketAddr;

use super::*;

#[test]
fn parse_value_strict() {
    assert_eq!(parse_value("strict"), Some(CrossShardTxnMode::Strict));
    assert_eq!(parse_value("STRICT"), Some(CrossShardTxnMode::Strict));
    assert_eq!(parse_value("  strict  "), Some(CrossShardTxnMode::Strict));
}

#[test]
fn parse_value_best_effort_non_atomic() {
    assert_eq!(
        parse_value("best_effort_non_atomic"),
        Some(CrossShardTxnMode::BestEffortNonAtomic)
    );
    assert_eq!(
        parse_value("BEST_EFFORT_NON_ATOMIC"),
        Some(CrossShardTxnMode::BestEffortNonAtomic)
    );
}

#[test]
fn parse_value_rejects_bare_best_effort() {
    // The foot-gun guard: bare "best_effort" must be rejected.
    assert_eq!(parse_value("best_effort"), None);
}

#[test]
fn parse_value_rejects_invalid() {
    assert_eq!(parse_value(""), None);
    assert_eq!(parse_value("foobar"), None);
    assert_eq!(parse_value("non_atomic"), None);
}

#[test]
fn default_is_strict() {
    assert_eq!(CrossShardTxnMode::default(), CrossShardTxnMode::Strict);
}

#[test]
fn session_store_defaults_to_strict() {
    let store = SessionStore::new();
    let addr: SocketAddr = "127.0.0.1:5432".parse().unwrap();
    store.ensure_session(addr);
    assert_eq!(store.cross_shard_txn_mode(addr), CrossShardTxnMode::Strict);
}

#[test]
fn session_store_reads_set_value() {
    let store = SessionStore::new();
    let addr: SocketAddr = "127.0.0.1:5432".parse().unwrap();
    store.ensure_session(addr);
    store.set_parameter(
        addr,
        PARAM_KEY.to_string(),
        "best_effort_non_atomic".to_string(),
    );
    assert_eq!(
        store.cross_shard_txn_mode(addr),
        CrossShardTxnMode::BestEffortNonAtomic
    );
}
