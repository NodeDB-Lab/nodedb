// SPDX-License-Identifier: BUSL-1.1

//! Per-session unified prepared statement cache.
//!
//! Stores statements created via EITHER SQL `PREPARE name [(types)] AS query`
//! OR extended-protocol `Parse`, sharing a single per-session namespace
//! matching PostgreSQL semantics.
//!
//! Named statements are stored in `named` (and reject duplicates with SQLSTATE
//! `42P05`). The extended-protocol unnamed statement (`""`) lives in its own
//! dedicated `unnamed` slot and replaces any previous unnamed statement.

use std::collections::HashMap;

use pgwire::api::stmt::StoredStatement;
use pgwire::api::store::Entry;

use crate::control::server::pgwire::handler::prepared::ParsedStatement;

use super::connection::SessionId;
use super::store::SessionStore;

/// A prepared statement entry stored in the unified session namespace:
/// either a parsed statement or an empty-query marker.
pub type PreparedEntry = Entry<StoredStatement<ParsedStatement>>;

/// Per-session cache for SQL-level and extended-protocol prepared statements.
pub struct PreparedStatementCache {
    named: HashMap<String, PreparedEntry>,
    unnamed: Option<PreparedEntry>,
    max_statements: usize,
}

impl PreparedStatementCache {
    /// Create a new cache with a configurable max capacity for named statements.
    pub fn new(max_statements: usize) -> Self {
        Self {
            named: HashMap::new(),
            unnamed: None,
            max_statements,
        }
    }

    /// Store a named prepared statement.
    ///
    /// Rejects duplicate names with [`PreparedCacheError::AlreadyExists`] (`42P05`)
    /// without overwriting the existing statement.
    pub fn put_named(
        &mut self,
        name: String,
        entry: PreparedEntry,
    ) -> Result<(), PreparedCacheError> {
        if self.named.contains_key(&name) {
            return Err(PreparedCacheError::AlreadyExists { name });
        }
        if self.named.len() >= self.max_statements {
            return Err(PreparedCacheError::AtCapacity {
                max: self.max_statements,
            });
        }
        self.named.insert(name, entry);
        Ok(())
    }

    /// Store or replace the extended-protocol unnamed statement (`""`).
    pub fn put_unnamed(&mut self, entry: PreparedEntry) {
        self.unnamed = Some(entry);
    }

    /// Return whether a named statement exists under `name`.
    pub fn contains_named(&self, name: &str) -> bool {
        self.named.contains_key(name)
    }

    /// Get a prepared statement by name (empty string targets the unnamed statement).
    pub fn get(&self, name: &str) -> Option<&PreparedEntry> {
        if name.is_empty() {
            self.unnamed.as_ref()
        } else {
            self.named.get(name)
        }
    }

    /// Get a named prepared statement by name.
    pub fn get_named(&self, name: &str) -> Option<&PreparedEntry> {
        self.named.get(name)
    }

    /// Remove a prepared statement by name (empty string removes the unnamed statement).
    /// Returns whether it existed.
    pub fn remove(&mut self, name: &str) -> bool {
        if name.is_empty() {
            self.unnamed.take().is_some()
        } else {
            self.named.remove(name).is_some()
        }
    }

    /// Remove a named prepared statement by name. Returns whether it existed.
    pub fn remove_named(&mut self, name: &str) -> bool {
        self.named.remove(name).is_some()
    }

    /// Remove all named prepared statements (`DEALLOCATE ALL` / `DEALLOCATE PREPARE ALL`),
    /// leaving the unnamed extended-protocol statement intact.
    pub fn clear_named(&mut self) {
        self.named.clear();
    }

    /// Remove all prepared statements, including the unnamed statement (`DISCARD ALL`).
    pub fn clear(&mut self) {
        self.named.clear();
        self.unnamed = None;
    }

    /// Number of cached named statements.
    pub fn len(&self) -> usize {
        self.named.len()
    }

    /// Whether the cache holds neither named statements nor an unnamed statement.
    pub fn is_empty(&self) -> bool {
        self.named.is_empty() && self.unnamed.is_none()
    }

    /// List all named prepared statement names.
    pub fn names(&self) -> Vec<String> {
        self.named.keys().cloned().collect()
    }
}

/// Errors from the prepared statement cache.
#[derive(Debug, Clone, PartialEq, Eq, thiserror::Error)]
pub enum PreparedCacheError {
    /// Cache is at maximum capacity.
    #[error("prepared statement limit reached ({max}); DEALLOCATE unused statements")]
    AtCapacity { max: usize },
    /// Statement not found.
    #[error("prepared statement \"{name}\" does not exist")]
    NotFound { name: String },
    /// Duplicate named statement.
    #[error("prepared statement \"{name}\" already exists")]
    AlreadyExists { name: String },
}

impl PreparedCacheError {
    /// The PostgreSQL SQLSTATE code for this refusal.
    pub fn sqlstate(&self) -> &'static str {
        match self {
            Self::AtCapacity { .. } => "53000",
            Self::NotFound { .. } => "26000",
            Self::AlreadyExists { .. } => "42P05",
        }
    }
}

// ── SessionStore methods for unified prepared statements ───────────

impl SessionStore {
    /// Return whether a named prepared statement exists in this session.
    pub fn contains_named_prepared(&self, addr: impl Into<SessionId>, name: &str) -> bool {
        self.read_session(addr, |session| session.prepared_stmts.contains_named(name))
            .unwrap_or(false)
    }

    /// Store a named prepared statement in the unified session namespace.
    ///
    /// Rejects duplicate names with [`PreparedCacheError::AlreadyExists`] (`42P05`).
    pub fn put_named_prepared(
        &self,
        addr: impl Into<SessionId>,
        name: String,
        entry: PreparedEntry,
    ) -> Result<(), PreparedCacheError> {
        self.write_session(addr, |session| {
            session.prepared_stmts.put_named(name, entry)
        })
        .unwrap_or(Ok(()))
    }

    /// Store or replace the extended-protocol unnamed prepared statement (`""`).
    pub fn put_unnamed_prepared(&self, addr: impl Into<SessionId>, entry: PreparedEntry) {
        self.write_session(addr, |session| session.prepared_stmts.put_unnamed(entry));
    }

    /// Get a prepared statement by name (empty string reads the unnamed statement).
    pub fn get_prepared(&self, addr: impl Into<SessionId>, name: &str) -> Option<PreparedEntry> {
        self.read_session(addr, |session| session.prepared_stmts.get(name).cloned())?
    }

    /// Get a named prepared statement by name.
    pub fn get_named_prepared(
        &self,
        addr: impl Into<SessionId>,
        name: &str,
    ) -> Option<PreparedEntry> {
        self.read_session(addr, |session| {
            session.prepared_stmts.get_named(name).cloned()
        })?
    }

    /// Remove a prepared statement by name (empty string removes the unnamed statement).
    /// Returns true if it existed.
    pub fn remove_prepared(&self, addr: impl Into<SessionId>, name: &str) -> bool {
        self.write_session(addr, |session| session.prepared_stmts.remove(name))
            .unwrap_or(false)
    }

    /// Remove a named prepared statement via SQL `DEALLOCATE`. Returns true if it existed.
    pub fn deallocate_prepared(&self, addr: impl Into<SessionId>, name: &str) -> bool {
        self.write_session(addr, |session| session.prepared_stmts.remove_named(name))
            .unwrap_or(false)
    }

    /// Remove all named prepared statements (`DEALLOCATE ALL` / `DEALLOCATE PREPARE ALL`).
    pub fn deallocate_all_prepared(&self, addr: impl Into<SessionId>) {
        self.write_session(addr, |session| session.prepared_stmts.clear_named());
    }
}

#[cfg(test)]
mod tests {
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
}
