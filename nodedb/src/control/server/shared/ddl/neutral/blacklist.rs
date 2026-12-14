// SPDX-License-Identifier: BUSL-1.1

//! Protocol-neutral blacklist DDL commands.
//!
//! ```sql
//! BLACKLIST AUTH USER '42' [UNTIL '2026-12-31T00:00:00Z'] REASON 'spam'
//! BLACKLIST AUTH USER '42' REASON 'spam' WITH KILL SESSIONS
//! BLACKLIST IP '192.168.1.100' REASON 'abuse'
//! BLACKLIST IP '192.168.1.100' REASON 'abuse' WITH KILL SESSIONS
//! BLACKLIST IP '10.0.0.0/8' REASON 'blocked network'
//! UNBLACKLIST AUTH USER '42'
//! UNBLACKLIST IP '10.0.0.0/8'
//! SHOW BLACKLIST [IP | USER | ALL]
//! ```
//!
//! A user entry holds a decimal `user_id`, or the token subject of an identity
//! whose `user_id` is `0`. It names no auth method, so a number refuses stored
//! and OIDC identities alike. `WITH KILL SESSIONS` ends exactly that set.
//!
//! Every ban this module can create it can also lift: an entry is persisted to
//! the system catalog and reloaded at boot, so without a removal command an
//! operator who bans a range has no way back short of editing storage.
//!
//! The superuser gate, blacklist-registry mutations, `WITH KILL SESSIONS`
//! session termination, and `audit_record` side effects run here. The result
//! is the protocol-neutral [`DdlResult`] over [`ShapedRows`].

use crate::control::catalog_entry::entry::CatalogEntry;
use crate::control::security::blacklist::store::{BlacklistEntry, BlacklistStore};
use crate::control::server::response_shape::types::ColumnSpec;
use crate::control::server::response_shape::types::DdlColType;
use serde_json::{Map, Value as JsonValue};

use crate::control::security::identity::AuthenticatedIdentity;
use crate::control::server::response_shape::types::ShapedRows;
use crate::control::state::SharedState;

use super::super::result::{DdlError, DdlResult};
use super::replicate::propose_and_apply_async;

/// Propose a ban. Every node writes the row and installs the entry.
pub(super) async fn propose_blacklist_entry(
    state: &SharedState,
    entry: BlacklistEntry,
    kill_sessions: bool,
) -> Result<(), DdlError> {
    propose_and_apply_async(
        state,
        &CatalogEntry::PutBlacklistEntry {
            key: entry.key,
            kind: entry.kind,
            reason: entry.reason,
            created_by: entry.created_by,
            created_at: entry.created_at,
            expires_at: entry.expires_at,
            kill_sessions,
        },
    )
    .await
}

/// Construct a [`DdlError`] from a SQLSTATE code and a message.
fn err(sqlstate: &str, message: impl Into<String>) -> DdlError {
    DdlError::new(sqlstate, message)
}

/// Build a single-tag status result.
fn status(command: &str) -> Vec<DdlResult> {
    vec![DdlResult::Status {
        command: command.to_string(),
        rows_affected: None,
    }]
}

/// Handle BLACKLIST commands (AUTH USER or IP).
pub async fn handle_blacklist(
    state: &SharedState,
    identity: &AuthenticatedIdentity,
    parts: &[&str],
) -> Result<Vec<DdlResult>, DdlError> {
    if !identity.is_superuser {
        return Err(err("42501", "permission denied: requires superuser"));
    }

    if parts.len() < 3 {
        return Err(err(
            "42601",
            "syntax: BLACKLIST AUTH USER '<id>' [UNTIL '<timestamp>'] REASON '<reason>' | BLACKLIST IP '<addr>' REASON '<reason>'",
        ));
    }

    let upper1 = parts[1].to_uppercase();
    match upper1.as_str() {
        "AUTH" => handle_blacklist_user(state, identity, parts).await,
        "IP" => handle_blacklist_ip(state, identity, parts).await,
        _ => Err(err(
            "42601",
            "expected: BLACKLIST AUTH USER ... or BLACKLIST IP ...",
        )),
    }
}

/// BLACKLIST AUTH USER '<user_id>' [UNTIL '<timestamp>'] REASON '<reason>'
async fn handle_blacklist_user(
    state: &SharedState,
    identity: &AuthenticatedIdentity,
    parts: &[&str],
) -> Result<Vec<DdlResult>, DdlError> {
    // BLACKLIST AUTH USER '<id>' ...
    if parts.len() < 4 {
        return Err(err(
            "42601",
            "syntax: BLACKLIST AUTH USER '<id>' REASON '<reason>'",
        ));
    }

    let user_id = parts[3].trim_matches('\'');

    let expires_at = extract_until(parts)?;
    let reason = extract_reason(parts).unwrap_or("admin blacklist".into());

    // WITH KILL SESSIONS ends the sessions on every node when the entry
    // applies there.
    let kill_sessions = parts.iter().any(|p| p.to_uppercase() == "KILL");
    let entry = BlacklistStore::user_entry(user_id, &reason, &identity.username, expires_at);
    propose_blacklist_entry(state, entry, kill_sessions).await?;

    let kill_msg = if kill_sessions {
        ", sessions killed on every node"
    } else {
        ""
    };
    state.audit_record(
        crate::control::security::audit::AuditEvent::AdminAction,
        Some(identity.tenant_id),
        &identity.username,
        &format!("blacklisted user '{user_id}': {reason}{kill_msg}"),
    );

    Ok(status("BLACKLIST"))
}

/// BLACKLIST IP '<addr_or_cidr>' REASON '<reason>'
async fn handle_blacklist_ip(
    state: &SharedState,
    identity: &AuthenticatedIdentity,
    parts: &[&str],
) -> Result<Vec<DdlResult>, DdlError> {
    if parts.len() < 3 {
        return Err(err(
            "42601",
            "syntax: BLACKLIST IP '<addr>' REASON '<reason>'",
        ));
    }

    let addr = parts[2].trim_matches('\'');
    let expires_at = extract_until(parts)?;
    let reason = extract_reason(parts).unwrap_or("admin blacklist".into());

    // WITH KILL SESSIONS ends the sessions the entry refuses, on every node
    // when the entry applies there. An expired entry never matches, and a CIDR
    // entry matches its whole range.
    let kill_sessions = parts.iter().any(|p| p.eq_ignore_ascii_case("KILL"));
    let entry = BlacklistStore::ip_entry(addr, &reason, &identity.username, expires_at)
        .map_err(|e| DdlError::from_error(&e))?;
    propose_blacklist_entry(state, entry, kill_sessions).await?;

    state.audit_record(
        crate::control::security::audit::AuditEvent::AdminAction,
        Some(identity.tenant_id),
        &identity.username,
        &format!(
            "blacklisted IP '{addr}': {reason}{}",
            if kill_sessions {
                ", sessions killed on every node"
            } else {
                ""
            }
        ),
    );

    Ok(status("BLACKLIST"))
}

/// Handle UNBLACKLIST commands (AUTH USER or IP).
pub async fn handle_unblacklist(
    state: &SharedState,
    identity: &AuthenticatedIdentity,
    parts: &[&str],
) -> Result<Vec<DdlResult>, DdlError> {
    if !identity.is_superuser {
        return Err(err("42501", "permission denied: requires superuser"));
    }

    if parts.len() < 3 {
        return Err(err(
            "42601",
            "syntax: UNBLACKLIST AUTH USER '<id>' | UNBLACKLIST IP '<addr>'",
        ));
    }

    match parts[1].to_uppercase().as_str() {
        "AUTH" => handle_unblacklist_user(state, identity, parts).await,
        "IP" => handle_unblacklist_ip(state, identity, parts).await,
        _ => Err(err(
            "42601",
            "expected: UNBLACKLIST AUTH USER ... or UNBLACKLIST IP ...",
        )),
    }
}

/// UNBLACKLIST AUTH USER '<user_id>'
async fn handle_unblacklist_user(
    state: &SharedState,
    identity: &AuthenticatedIdentity,
    parts: &[&str],
) -> Result<Vec<DdlResult>, DdlError> {
    if parts.len() < 4 {
        return Err(err("42601", "syntax: UNBLACKLIST AUTH USER '<id>'"));
    }

    let user_id = parts[3].trim_matches('\'');
    lift(
        state,
        identity,
        "user",
        user_id,
        Some(format!("user:{user_id}")),
    )
    .await
}

/// UNBLACKLIST IP '<addr_or_cidr>'
async fn handle_unblacklist_ip(
    state: &SharedState,
    identity: &AuthenticatedIdentity,
    parts: &[&str],
) -> Result<Vec<DdlResult>, DdlError> {
    let addr = parts[2].trim_matches('\'');
    lift(state, identity, "IP", addr, BlacklistStore::ip_key(addr)).await
}

/// Run a removal, audit it, and report whether an entry was actually lifted.
///
/// A removal that matched nothing is an error rather than a silent success:
/// the operator's next belief is "that ban is gone", and a typo'd address
/// leaving the real entry in place must never be reported as `UNBLACKLIST`.
async fn lift(
    state: &SharedState,
    identity: &AuthenticatedIdentity,
    kind: &str,
    name: &str,
    entry_key: Option<String>,
) -> Result<Vec<DdlResult>, DdlError> {
    let key = name;
    // Lifting a block restores access, so its record comes first.
    super::audit_intent::record_action_intent(
        state,
        identity,
        Some(identity.tenant_id),
        &format!("UNBLACKLIST {kind} '{key}'"),
    )?;
    let removed = match entry_key {
        Some(entry_key) if state.blacklist.contains_key(&entry_key) => {
            // The lift reaches every node.
            propose_and_apply_async(
                state,
                &CatalogEntry::DeleteBlacklistEntry { key: entry_key },
            )
            .await?;
            true
        }
        _ => false,
    };
    if !removed {
        return Err(err(
            "42704",
            format!("no blacklist entry for {kind} '{key}'"),
        ));
    }

    state.audit_record(
        crate::control::security::audit::AuditEvent::AdminAction,
        Some(identity.tenant_id),
        &identity.username,
        &format!("lifted blacklist on {kind} '{key}'"),
    );

    Ok(status("UNBLACKLIST"))
}

/// Columns of `show_blacklist`.
pub(crate) const SHOW_BLACKLIST_COLUMNS: &[ColumnSpec] = &[
    ColumnSpec::new("key", DdlColType::Text),
    ColumnSpec::new("kind", DdlColType::Text),
    ColumnSpec::new("reason", DdlColType::Text),
    ColumnSpec::new("created_by", DdlColType::Text),
    ColumnSpec::new("created_at", DdlColType::Text),
    ColumnSpec::new("expires_at", DdlColType::Text),
];

/// SHOW BLACKLIST [IP | USER | ALL]
pub fn show_blacklist(
    state: &SharedState,
    identity: &AuthenticatedIdentity,
    parts: &[&str],
) -> Result<Vec<DdlResult>, DdlError> {
    if !identity.is_superuser {
        return Err(err("42501", "permission denied: requires superuser"));
    }

    let kind_filter = parts
        .get(2)
        .map(|s| s.to_uppercase())
        .and_then(|s| match s.as_str() {
            "IP" => Some("ip"),
            "USER" => Some("user"),
            _ => None,
        });

    let entries = state.blacklist.list(kind_filter);

    let columns = ColumnSpec::names(SHOW_BLACKLIST_COLUMNS);

    let rows: Vec<_> = entries
        .iter()
        .map(|e| {
            let mut row = Map::new();
            row.insert("key".to_string(), JsonValue::String(e.key.clone()));
            row.insert("kind".to_string(), JsonValue::String(e.kind.clone()));
            row.insert("reason".to_string(), JsonValue::String(e.reason.clone()));
            row.insert(
                "created_by".to_string(),
                JsonValue::String(e.created_by.clone()),
            );
            row.insert(
                "created_at".to_string(),
                JsonValue::String(e.created_at.to_string()),
            );
            row.insert(
                "expires_at".to_string(),
                JsonValue::String(if e.expires_at == 0 {
                    "permanent".to_string()
                } else {
                    e.expires_at.to_string()
                }),
            );
            row
        })
        .collect();

    Ok(vec![DdlResult::Rows(ShapedRows::text_rows(columns, rows))])
}

/// The `UNTIL` expiry in epoch seconds, or 0 (permanent) with no `UNTIL`.
///
/// Accepts epoch seconds or an ISO 8601 timestamp. Any other value is refused,
/// because 0 makes the entry permanent.
fn extract_until(parts: &[&str]) -> Result<u64, DdlError> {
    // A keyword inside a quoted reason is text, not a clause.
    let mut quotes = 0;
    let at = parts.iter().position(|p| {
        let keyword = quotes % 2 == 0 && p.eq_ignore_ascii_case("UNTIL");
        quotes += p.matches('\'').count();
        keyword
    });
    let Some(at) = at else {
        return Ok(0);
    };
    let rest = &parts[at + 1..];
    let first = rest
        .first()
        .ok_or_else(|| err("42601", "UNTIL requires a timestamp"))?;
    // A quoted timestamp with a space spans two tokens or more.
    let mut value = (*first).to_string();
    if first.starts_with('\'') {
        let mut tokens = rest.iter().skip(1);
        while value.len() < 2 || !value.ends_with('\'') {
            let next = tokens
                .next()
                .ok_or_else(|| err("42601", "unterminated UNTIL timestamp"))?;
            value.push(' ');
            value.push_str(next);
        }
    }
    let value = value.trim_matches('\'');
    let seconds = match value.parse::<u64>() {
        Ok(seconds) => Some(seconds),
        Err(_) => nodedb_types::NdbDateTime::parse(value)
            .and_then(|at| u64::try_from(at.micros / 1_000_000).ok()),
    };
    seconds
        .filter(|seconds| *seconds > 0)
        .ok_or_else(|| err("22007", format!("invalid UNTIL timestamp: {value}")))
}

/// Extract REASON string from parts.
fn extract_reason(parts: &[&str]) -> Option<String> {
    let idx = parts.iter().position(|p| p.to_uppercase() == "REASON")?;
    let rest: Vec<&str> = parts[idx + 1..]
        .iter()
        .take_while(|p| {
            let u = p.to_uppercase();
            u != "UNTIL" && u != "WITH"
        })
        .copied()
        .collect();
    if rest.is_empty() {
        None
    } else {
        Some(rest.join(" ").trim_matches('\'').to_string())
    }
}

#[cfg(test)]
mod until_tests {
    use super::extract_until;

    fn until(statement: &str) -> Result<u64, String> {
        let parts: Vec<&str> = statement.split_whitespace().collect();
        extract_until(&parts).map_err(|e| e.sqlstate.to_string())
    }

    #[test]
    fn reads_epoch_seconds_and_iso_8601() {
        assert_eq!(until("REASON 'spam'"), Ok(0));
        assert_eq!(until("UNTIL 1700000000 REASON 'x'"), Ok(1_700_000_000));
        assert_eq!(until("UNTIL '1970-01-02T00:00:00Z'"), Ok(86_400));
        assert_eq!(until("UNTIL '1970-01-02 00:00:00' REASON 'x'"), Ok(86_400));
        assert_eq!(until("REASON 'wait until monday'"), Ok(0));
    }

    #[test]
    fn a_bad_timestamp_is_not_a_permanent_ban() {
        for statement in ["UNTIL '0'", "UNTIL 'tomorrow'", "UNTIL '-5'"] {
            assert_eq!(until(statement), Err("22007".into()), "{statement}");
        }
        assert_eq!(until("UNTIL"), Err("42601".into()));
    }
}
