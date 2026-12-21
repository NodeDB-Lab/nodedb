use std::sync::Arc;

use pgwire::api::DEFAULT_NAME;
use pgwire::api::Type;

use super::*;

fn entry(name: &str, sql: &str, param_types: Vec<Option<Type>>) -> PreparedEntry {
    let stmt = ParsedStatement::simple(
        sql.to_owned(),
        param_types.clone(),
        param_types,
        Vec::new(),
        false,
    );
    Entry::Value(Arc::new(StoredStatement::new(
        name.to_owned(),
        stmt,
        Vec::new(),
    )))
}

#[test]
fn put_and_get() {
    let mut cache = PreparedStatementCache::new(10);
    cache
        .put_named(
            "get_user".into(),
            entry(
                "get_user",
                "SELECT * FROM users WHERE id = $1",
                vec![Some(Type::INT8)],
            ),
        )
        .unwrap();

    let Entry::Value(stored) = cache.get("get_user").unwrap() else {
        panic!("expected value entry");
    };
    assert_eq!(stored.statement.sql, "SELECT * FROM users WHERE id = $1");
    assert_eq!(stored.statement.param_types, vec![Some(Type::INT8)]);
}

#[test]
fn duplicate_named_rejected_without_overwrite() {
    let mut cache = PreparedStatementCache::new(10);
    cache
        .put_named("q".into(), entry("q", "SELECT 1", Vec::new()))
        .unwrap();

    let err = cache
        .put_named("q".into(), entry("q", "SELECT 2", Vec::new()))
        .unwrap_err();
    assert_eq!(err, PreparedCacheError::AlreadyExists { name: "q".into() });
    assert_eq!(err.sqlstate(), "42P05");

    // Original statement remains completely intact.
    let Entry::Value(stored) = cache.get("q").unwrap() else {
        panic!("expected original statement");
    };
    assert_eq!(stored.statement.sql, "SELECT 1");
    assert_eq!(cache.len(), 1);
}

#[test]
fn unnamed_replaces_existing_and_survives_clear_named() {
    let mut cache = PreparedStatementCache::new(1);
    cache
        .put_named("q".into(), entry("q", "SELECT 1", Vec::new()))
        .unwrap();

    cache.put_unnamed(entry(DEFAULT_NAME, "SELECT 10", Vec::new()));
    cache.put_unnamed(entry(DEFAULT_NAME, "SELECT 20", Vec::new()));

    let Entry::Value(stored) = cache.get("").unwrap() else {
        panic!("expected unnamed statement");
    };
    assert_eq!(stored.statement.sql, "SELECT 20");

    // DEALLOCATE ALL clears named statements only, leaving unnamed intact.
    cache.clear_named();
    assert!(cache.get("q").is_none());
    assert_eq!(cache.len(), 0);
    assert!(cache.get("").is_some());

    // DISCARD ALL clears both named and unnamed.
    cache.clear();
    assert!(cache.get("").is_none());
    assert!(cache.is_empty());
}

#[test]
fn capacity_enforcement() {
    let mut cache = PreparedStatementCache::new(2);
    cache
        .put_named("a".into(), entry("a", "SELECT 1", Vec::new()))
        .unwrap();
    cache
        .put_named("b".into(), entry("b", "SELECT 2", Vec::new()))
        .unwrap();

    let err = cache
        .put_named("c".into(), entry("c", "SELECT 3", Vec::new()))
        .unwrap_err();
    assert_eq!(err, PreparedCacheError::AtCapacity { max: 2 });
    assert_eq!(err.sqlstate(), "53000");

    // Unnamed does not consume named capacity.
    cache.put_unnamed(entry(DEFAULT_NAME, "SELECT 4", Vec::new()));
    assert!(cache.get("").is_some());
}

#[test]
fn deallocate_and_clear() {
    let mut cache = PreparedStatementCache::new(10);
    cache
        .put_named("a".into(), entry("a", "SELECT 1", Vec::new()))
        .unwrap();
    cache
        .put_named("b".into(), entry("b", "SELECT 2", Vec::new()))
        .unwrap();

    assert!(cache.remove_named("a"));
    assert!(!cache.remove_named("a"));
    assert_eq!(cache.len(), 1);

    // Re-preparing removed name succeeds.
    cache
        .put_named("a".into(), entry("a", "SELECT 9", Vec::new()))
        .unwrap();
    assert_eq!(cache.len(), 2);

    // Empty query marker in named slot still blocks duplicate and can be removed.
    cache.put_named("empty_q".into(), Entry::Empty).unwrap();
    assert!(matches!(
        cache.put_named("empty_q".into(), entry("empty_q", "SELECT 3", Vec::new())),
        Err(PreparedCacheError::AlreadyExists { .. })
    ));
    assert!(cache.remove("empty_q"));

    cache.clear();
    assert!(cache.is_empty());
}
