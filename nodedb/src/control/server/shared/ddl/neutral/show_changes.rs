// SPDX-License-Identifier: BUSL-1.1

//! Protocol-neutral `SHOW CHANGES FOR <collection>` change-stream query.
//!
//! `SHOW CHANGES FOR <collection> [SINCE <timestamp>] [LIMIT <n>]` reads the
//! change stream for a collection and returns one row per recorded change. This
//! is the *query* surface over recorded changes — distinct from the change-stream
//! *DDL* (`CREATE/ALTER/DROP/SHOW CHANGE STREAM`) served by [`super::change_stream`].
//!
//! The handler builds [`DdlResult`] directly and carries no pgwire types.

use crate::control::server::response_shape::types::ColumnSpec;
use crate::control::server::response_shape::types::DdlColType;
use nodedb_sql::parser::preprocess::lex::find_ascii_case_insensitive;
use serde_json::{Map, Value as JsonValue};

use crate::control::change_stream::ReplayStart;
use crate::control::security::audit::ArcAuditEmitter;
use crate::control::security::identity::{AuthenticatedIdentity, Permission};
use crate::control::server::response_shape::types::ShapedRows;
use crate::control::server::shared::authorization::authorize_collection;
use crate::control::state::SharedState;
use crate::types::DatabaseId;

use super::super::result::{DdlError, DdlResult};

/// The value after `SINCE`: a single-quoted literal without its quotes (`''`
/// stands for one quote), or the next word without a trailing `;`.
///
/// An unterminated single-quoted literal is refused with SQLSTATE `42601`.
fn since_value(rest: &str) -> Result<String, DdlError> {
    let rest = rest.trim_start();
    let Some(body) = rest.strip_prefix('\'') else {
        return Ok(rest
            .split_whitespace()
            .next()
            .unwrap_or("0")
            .trim_end_matches(';')
            .to_string());
    };
    let mut value = String::new();
    let mut chars = body.chars().peekable();
    while let Some(c) = chars.next() {
        if c != '\'' {
            value.push(c);
        } else if chars.peek() == Some(&'\'') {
            value.push('\'');
            chars.next();
        } else {
            return Ok(value);
        }
    }
    Err(DdlError::new(
        "42601",
        "SHOW CHANGES: unterminated quoted string after SINCE",
    ))
}

/// Columns of `show_changes`.
pub(crate) const SHOW_CHANGES_COLUMNS: &[ColumnSpec] = &[
    ColumnSpec::new("collection", DdlColType::Text),
    ColumnSpec::new("operation", DdlColType::Text),
    ColumnSpec::new("document_id", DdlColType::Text),
    ColumnSpec::new("timestamp_ms", DdlColType::Text),
    ColumnSpec::new("lsn", DdlColType::Text),
];

/// Execute `SHOW CHANGES FOR <collection> [SINCE <timestamp>] [LIMIT <n>]`.
pub fn show_changes(
    state: &SharedState,
    identity: &AuthenticatedIdentity,
    database_id: DatabaseId,
    sql: &str,
) -> Result<Vec<DdlResult>, DdlError> {
    if let Some(coll_token) =
        crate::control::server::shared::ddl::sql_parse::extract_collection_token_after(sql, " FOR ")
    {
        let coll_name =
            crate::control::server::shared::ddl::sql_parse::parse_ident_token(coll_token)?;
        let since_ms: u64 = if let Some(since_pos) = find_ascii_case_insensitive(sql, " SINCE ") {
            let since_str = since_value(&sql[since_pos + " SINCE ".len()..])?;
            match crate::control::server::shared::ddl::sql_parse::parse_since_timestamp(&since_str)
            {
                Ok(ms) => ms,
                Err(msg) => {
                    return Err(DdlError::new("22007", msg.to_string()));
                }
            }
        } else {
            // Default: last 24 hours of changes.
            let now_ms = nodedb_types::checked_wall_now_ms()
                .and_then(|ms| u64::try_from(ms).ok())
                .ok_or_else(|| {
                    DdlError::new(
                        "XX000",
                        "SHOW CHANGES: the system clock reads before the Unix epoch; correct \
                         the NTP or RTC config, or pass SINCE",
                    )
                })?;
            now_ms.saturating_sub(86_400 * 1000)
        };

        // No LIMIT returns every retained change. A LIMIT that is not a
        // row count is refused by value, never read as a default.
        let limit = match find_ascii_case_insensitive(sql, " LIMIT ") {
            None => usize::MAX,
            Some(pos) => {
                let text = sql
                    .get(pos + " LIMIT ".len()..)
                    .and_then(|rest| rest.split_whitespace().next())
                    .unwrap_or_default();
                text.trim_end_matches(';').parse::<usize>().map_err(|_| {
                    DdlError::new(
                        "22023",
                        format!("SHOW CHANGES LIMIT must be a row count, got '{text}'"),
                    )
                })?
            }
        };

        let audit = ArcAuditEmitter(std::sync::Arc::clone(&state.audit));
        authorize_collection(
            identity,
            database_id,
            &coll_name,
            Permission::Read,
            &state.permissions,
            &state.roles,
            &audit,
        )
        .map_err(|error| {
            DdlError::new("42501", format!("permission denied: {}", error.resource()))
        })?;

        let changes = state
            .change_stream
            .query_changes_in_database(
                identity.tenant_id,
                database_id,
                Some(&coll_name),
                ReplayStart::Timestamp(since_ms),
                limit,
            )
            .map_err(|_| {
                DdlError::new("55000", "change stream replay cursor unexpectedly expired")
            })?
            .events;

        let columns = ColumnSpec::names(SHOW_CHANGES_COLUMNS);

        let mut rows = Vec::with_capacity(changes.len());
        for change in &changes {
            let mut row = Map::new();
            row.insert(
                "collection".to_string(),
                JsonValue::String(change.collection.clone()),
            );
            row.insert(
                "operation".to_string(),
                JsonValue::String(change.operation.as_str().to_string()),
            );
            row.insert(
                "document_id".to_string(),
                JsonValue::String(change.document_id.to_string()),
            );
            row.insert(
                "timestamp_ms".to_string(),
                JsonValue::String(change.timestamp_ms.to_string()),
            );
            row.insert(
                "lsn".to_string(),
                JsonValue::String(change.lsn.as_u64().to_string()),
            );
            rows.push(row);
        }

        return Ok(vec![DdlResult::Rows(ShapedRows::text_rows(columns, rows))]);
    }

    Err(DdlError::new(
        "42601",
        "syntax: SHOW CHANGES FOR <collection> [SINCE <timestamp>]",
    ))
}

#[cfg(test)]
mod tests {
    use std::sync::Arc;

    use super::*;

    use crate::bridge::dispatch::Dispatcher;
    use crate::control::change_stream::{ChangeEvent, ChangeOperation};
    use crate::control::security::identity::{AuthMethod, DatabaseSet, Role};
    use crate::types::{Lsn, TenantId};
    use crate::wal::WalManager;
    use nodedb_types::RowIdentity;

    #[test]
    fn since_value_unquotes_a_literal_and_keeps_its_spaces() {
        assert_eq!(
            since_value("'2026-01-01T00:00:00Z' LIMIT 5").expect("quoted ISO"),
            "2026-01-01T00:00:00Z"
        );
        assert_eq!(
            since_value("'2026-01-01 00:00:00' LIMIT 5").expect("quoted space"),
            "2026-01-01 00:00:00"
        );
        assert_eq!(since_value("'it''s'").expect("escaped quote"), "it's");
    }

    #[test]
    fn since_value_reads_a_bare_word_without_its_semicolon() {
        assert_eq!(since_value("0;").expect("bare zero"), "0");
        assert_eq!(
            since_value("1700000000000 LIMIT 5").expect("bare epoch"),
            "1700000000000"
        );
        assert_eq!(since_value("").expect("empty"), "0");
    }

    #[test]
    fn since_value_rejects_unterminated_quoted_literal() {
        for input in ["'2026-01-01T00:00:00Z", "'", "'it''s"] {
            let err = since_value(input).expect_err("unterminated quote must fail");
            assert_eq!(err.sqlstate, "42601", "input={input}");
        }
    }

    #[test]
    fn a_quoted_iso_since_parses_like_the_bare_one() {
        let quoted = since_value("'2026-01-01T00:00:00Z'").expect("quoted ISO");
        assert_eq!(
            crate::control::server::shared::ddl::sql_parse::parse_since_timestamp(&quoted).unwrap(),
            crate::control::server::shared::ddl::sql_parse::parse_since_timestamp(
                "2026-01-01T00:00:00Z"
            )
            .unwrap()
        );
    }

    fn test_state() -> (tempfile::TempDir, Arc<SharedState>) {
        let dir = tempfile::tempdir().expect("create test directory");
        let wal = Arc::new(
            WalManager::open_for_testing(&dir.path().join("show-changes.wal"))
                .expect("open test WAL"),
        );
        let (dispatcher, _data_sides) = Dispatcher::new(1, 64);
        let state = SharedState::new(dispatcher, wal).expect("construct shared state");
        (dir, state)
    }

    /// An insert into `orders` by `tenant` at `lsn`.
    fn order_event(lsn: u64, tenant: u64, document: &str) -> ChangeEvent {
        ChangeEvent {
            lsn: Lsn::new(lsn),
            tenant_id: TenantId::new(tenant),
            collection: "orders".into(),
            document_id: RowIdentity::from_user_key(document),
            operation: ChangeOperation::Insert,
            timestamp_ms: 1,
            after: None,
        }
    }

    fn identity(tenant_id: TenantId, roles: Vec<Role>) -> AuthenticatedIdentity {
        AuthenticatedIdentity::new_regular(
            42,
            "show-changes-reader",
            tenant_id,
            AuthMethod::Trust,
            roles,
            None,
            AuthenticatedIdentity::default_database_set(false),
        )
    }

    #[tokio::test]
    async fn show_changes_denies_custom_role_without_collection_read_grant() {
        let (_dir, state) = test_state();
        state.change_stream.settle_entry(
            1,
            1,
            DatabaseId::DEFAULT,
            vec![order_event(1, 1, "hidden-order")],
        );
        let identity = identity(TenantId::new(1), vec![Role::Custom("auditor".into())]);

        let error = show_changes(
            &state,
            &identity,
            DatabaseId::DEFAULT,
            "SHOW CHANGES FOR orders SINCE 0",
        )
        .expect_err("custom role without a READ grant must be denied");

        assert_eq!(error.sqlstate, "42501");
    }

    #[tokio::test]
    async fn show_changes_isolates_events_by_selected_database() {
        let (_dir, state) = test_state();
        let second_database = DatabaseId::new(9);
        for (index, database_id, document_id) in [
            (1, DatabaseId::DEFAULT, "default-database-order"),
            (2, second_database, "second-database-order"),
        ] {
            state.change_stream.settle_entry(
                1,
                index,
                database_id,
                vec![order_event(index, 1, document_id)],
            );
        }
        let mut identity = identity(TenantId::new(1), vec![Role::ReadOnly]);
        identity.accessible_databases =
            DatabaseSet::Some(smallvec::smallvec![DatabaseId::DEFAULT, second_database]);

        for (database_id, expected_document_id) in [
            (DatabaseId::DEFAULT, "default-database-order"),
            (second_database, "second-database-order"),
        ] {
            let mut results = show_changes(
                &state,
                &identity,
                database_id,
                "SHOW CHANGES FOR orders SINCE 0",
            )
            .expect("readonly tenant identity may read changes from its selected database");
            let DdlResult::Rows(rows) = results.pop().expect("one rows result") else {
                panic!("SHOW CHANGES must return rows");
            };
            assert_eq!(
                rows.rows
                    .iter()
                    .map(|row| {
                        row.get("document_id")
                            .and_then(nodedb_types::Value::as_str)
                            .expect("document id column")
                    })
                    .collect::<Vec<_>>(),
                vec![expected_document_id],
                "SHOW CHANGES must return events only from the selected database"
            );
        }
    }

    #[tokio::test]
    async fn show_changes_returns_only_callers_tenant_events_from_shared_ring_buffer() {
        let (_dir, state) = test_state();
        state.change_stream.settle_entry(
            1,
            1,
            DatabaseId::DEFAULT,
            vec![order_event(1, 1, "tenant-1-order")],
        );
        state.change_stream.settle_entry(
            1,
            2,
            DatabaseId::DEFAULT,
            vec![order_event(2, 2, "tenant-2-order")],
        );
        let identity = identity(TenantId::new(1), vec![Role::ReadOnly]);

        let mut results = show_changes(
            &state,
            &identity,
            DatabaseId::DEFAULT,
            "SHOW CHANGES FOR orders SINCE 0",
        )
        .expect("readonly tenant identity may read changes");
        let DdlResult::Rows(rows) = results.pop().expect("one rows result") else {
            panic!("SHOW CHANGES must return rows");
        };
        let document_ids: Vec<_> = rows
            .rows
            .iter()
            .map(|row| {
                row.get("document_id")
                    .and_then(nodedb_types::Value::as_str)
                    .expect("document id column")
            })
            .collect();

        assert!(document_ids.contains(&"tenant-1-order"));
        assert!(!document_ids.contains(&"tenant-2-order"));
    }

    #[tokio::test]
    async fn show_changes_accepts_quoted_iso_since_and_limit() {
        let (_dir, state) = test_state();
        let cutoff_ms = crate::control::server::shared::ddl::sql_parse::parse_since_timestamp(
            "2026-01-01T00:00:00Z",
        )
        .expect("ISO timestamp");
        for (lsn, ts, doc) in [
            (1, cutoff_ms - 1000, "before-cutoff"),
            (2, cutoff_ms + 1000, "after-cutoff-1"),
            (3, cutoff_ms + 2000, "after-cutoff-2"),
        ] {
            let mut ev = order_event(lsn, 1, doc);
            ev.timestamp_ms = ts;
            state
                .change_stream
                .settle_entry(1, lsn, DatabaseId::DEFAULT, vec![ev]);
        }
        let identity = identity(TenantId::new(1), vec![Role::ReadOnly]);

        let mut results = show_changes(
            &state,
            &identity,
            DatabaseId::DEFAULT,
            "SHOW CHANGES FOR orders SINCE '2026-01-01T00:00:00Z' LIMIT 1",
        )
        .expect("quoted ISO SINCE with LIMIT must succeed");
        let DdlResult::Rows(rows) = results.pop().expect("one rows result") else {
            panic!("SHOW CHANGES must return rows");
        };
        let document_ids: Vec<_> = rows
            .rows
            .iter()
            .map(|row| {
                row.get("document_id")
                    .and_then(nodedb_types::Value::as_str)
                    .expect("document id column")
            })
            .collect();
        assert_eq!(document_ids, vec!["after-cutoff-1"]);
    }

    #[tokio::test]
    async fn show_changes_rejects_unterminated_since_quote() {
        let (_dir, state) = test_state();
        let identity = identity(TenantId::new(1), vec![Role::ReadOnly]);

        let error = show_changes(
            &state,
            &identity,
            DatabaseId::DEFAULT,
            "SHOW CHANGES FOR orders SINCE '2026-01-01T00:00:00Z",
        )
        .expect_err("unterminated single-quoted SINCE must fail");
        assert_eq!(error.sqlstate, "42601");
    }
}
