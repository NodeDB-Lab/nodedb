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
use crate::control::security::identity::AuthenticatedIdentity;
use crate::control::server::response_shape::types::ShapedRows;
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
pub async fn show_changes(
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

        super::change_read_gate::gate_change_collection(
            state,
            identity,
            database_id,
            &coll_name,
            "SHOW CHANGES",
        )
        .await?;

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
#[path = "show_changes_tests.rs"]
mod tests;
