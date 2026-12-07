// SPDX-License-Identifier: BUSL-1.1

//! Protocol-neutral session management DDL commands.
//!
//! ```sql
//! SHOW SESSIONS
//! KILL SESSION '<session_id>'
//! KILL USER SESSIONS '<auth_user_id>'
//! VERIFY AUDIT CHAIN
//! ```
//!
//! All four handlers read or
//! mutate the GLOBAL `state.session_registry` / `state.audit` — not any
//! per-connection session state — so they carry no per-connection state. The
//! superuser / cluster_admin / database_owner gates, the race-condition
//! handling in `kill_session` (the disappeared-session audit branch), and the
//! audit records run here. The result is the protocol-neutral
//! [`DdlResult`] / [`DdlError`].
//!
//! Named `session_admin` (not `session`) to avoid collision with the
//! unrelated `shared::session` module (per-connection `SessionStore`).
//!
//! `VERIFY AUDIT CHAIN` (this file, space-separated, full-chain) is distinct
//! from the `SELECT VERIFY_AUDIT_CHAIN(from_seq, to_seq)` query function in
//! `neutral::query_functions` (underscore-separated, ranged) — the two never
//! overlap textually. Both read the node-wide audit log and both require
//! superuser.

use crate::control::server::response_shape::types::ColumnSpec;
use crate::control::server::response_shape::types::DdlColType;
use serde_json::{Map, Value as JsonValue};

use crate::control::security::identity::AuthenticatedIdentity;
use crate::control::server::response_shape::types::ShapedRows;
use crate::control::state::SharedState;

use super::super::result::{DdlError, DdlResult};

fn err(sqlstate: &str, message: impl Into<String>) -> DdlError {
    DdlError::new(sqlstate, message)
}

fn status(command: &str) -> Vec<DdlResult> {
    vec![DdlResult::Status {
        command: command.to_string(),
        rows_affected: None,
    }]
}

/// Columns of `show_sessions`.
pub(crate) const SHOW_SESSIONS_COLUMNS: &[ColumnSpec] = &[
    ColumnSpec::new("session_id", DdlColType::Text),
    ColumnSpec::new("user_id", DdlColType::Text),
    ColumnSpec::new("db_user", DdlColType::Text),
    ColumnSpec::new("auth_method", DdlColType::Text),
    ColumnSpec::new("connected_at", DdlColType::Text),
    ColumnSpec::new("last_active", DdlColType::Text),
    ColumnSpec::new("idle_seconds", DdlColType::Text),
    ColumnSpec::new("client_ip", DdlColType::Text),
    ColumnSpec::new("protocol", DdlColType::Text),
    ColumnSpec::new("current_database", DdlColType::Text),
    ColumnSpec::new("bytes_in", DdlColType::Text),
    ColumnSpec::new("bytes_out", DdlColType::Text),
    ColumnSpec::new("current_statement", DdlColType::Text),
    ColumnSpec::new("token_expires_in_secs", DdlColType::Text),
];

/// Whether trimmed, uppercased SQL is a `SHOW SESSIONS` command.
pub(crate) fn matches_show_sessions(upper: &str) -> bool {
    let Some(rest) = upper.strip_prefix("SHOW") else {
        return false;
    };
    let Some(after_ws) = rest.strip_prefix(char::is_whitespace) else {
        return false;
    };
    let Some(tail) = after_ws.trim_start().strip_prefix("SESSIONS") else {
        return false;
    };
    tail.is_empty() || tail.starts_with(';') || tail.starts_with(char::is_whitespace)
}

/// SHOW SESSIONS [IN|FOR DATABASE <db>] [IN|FOR TENANT <tenant>] [FOR [AUTH] USER <user>] [WHERE <expr>] [LIMIT <n>]
pub fn show_sessions(
    state: &SharedState,
    identity: &AuthenticatedIdentity,
    sql: &str,
) -> Result<Vec<DdlResult>, DdlError> {
    if !identity.is_superuser {
        return Err(err("42501", "permission denied: requires superuser"));
    }

    let spec = super::session_filter::parse_query(sql)?;
    let filter = super::session_filter::resolve_filter(state, spec)?;
    let sessions =
        super::session_filter::apply_filter(state, &filter, state.session_registry.list_all())?;

    let columns = ColumnSpec::names(SHOW_SESSIONS_COLUMNS);

    let rows: Vec<Map<String, JsonValue>> = sessions
        .iter()
        .map(|s| {
            let mut row = Map::new();
            row.insert(
                "session_id".to_string(),
                JsonValue::String(s.session_id.clone()),
            );
            row.insert(
                "user_id".to_string(),
                JsonValue::String(s.user_id.to_string()),
            );
            row.insert("db_user".to_string(), JsonValue::String(s.db_user.clone()));
            row.insert(
                "auth_method".to_string(),
                JsonValue::String(s.auth_method.clone()),
            );
            row.insert(
                "connected_at".to_string(),
                JsonValue::String(s.connected_at.to_string()),
            );
            row.insert(
                "last_active".to_string(),
                JsonValue::String(s.last_active.to_string()),
            );
            row.insert(
                "idle_seconds".to_string(),
                JsonValue::String(s.idle_seconds.to_string()),
            );
            row.insert(
                "client_ip".to_string(),
                JsonValue::String(s.client_ip.clone()),
            );
            row.insert(
                "protocol".to_string(),
                JsonValue::String(s.protocol.clone()),
            );
            row.insert(
                "current_database".to_string(),
                JsonValue::String(s.current_database.as_u64().to_string()),
            );
            row.insert(
                "bytes_in".to_string(),
                JsonValue::String(s.bytes_in.to_string()),
            );
            row.insert(
                "bytes_out".to_string(),
                JsonValue::String(s.bytes_out.to_string()),
            );
            let current_stmt = s
                .current_statement_digest
                .as_deref()
                .unwrap_or("")
                .to_string();
            row.insert(
                "current_statement".to_string(),
                JsonValue::String(current_stmt),
            );
            let token_exp = s
                .token_expires_in_seconds
                .map(|v| v.to_string())
                .unwrap_or_default();
            row.insert(
                "token_expires_in_secs".to_string(),
                JsonValue::String(token_exp),
            );
            row
        })
        .collect();

    Ok(vec![DdlResult::Rows(ShapedRows::text_rows(columns, rows))])
}

/// KILL SESSION '<session_id>'
pub fn kill_session(
    state: &SharedState,
    identity: &AuthenticatedIdentity,
    parts: &[&str],
) -> Result<Vec<DdlResult>, DdlError> {
    if parts.len() < 3 {
        return Err(err("42601", "syntax: KILL SESSION '<session_id>'"));
    }
    let session_id = parts[2].trim_matches('\'');

    // Resolve target's bound database WITHOUT killing — needed for the
    // DatabaseOwner authority branch and to surface a precise audit row.
    let target_db = match state.session_registry.lookup_session_database(session_id) {
        Some(db) => db,
        None => {
            return Err(err("42704", format!("session '{session_id}' not found")));
        }
    };

    // Permission: Superuser, ClusterAdmin, or DatabaseOwner of the session's db.
    let authorized = identity.is_superuser
        || identity.has_cluster_admin()
        || identity.is_database_owner(target_db);
    if !authorized {
        state.audit_record_with_db(
            crate::control::security::audit::AuditEvent::PermissionDenied,
            Some(identity.tenant_id),
            Some(target_db),
            &identity.username,
            &format!("KILL SESSION '{session_id}'"),
        );
        return Err(err(
            "42501",
            "permission denied: KILL SESSION requires superuser, cluster_admin, or database_owner of the session's database",
        ));
    }

    // Now signal the kill. The session may have disconnected between the
    // permission check above and this call; `kill_session_by_id` returns
    // `None` in that race, in which case no kill signal was sent and we
    // must not record `SessionRevoked` (which would be a false audit).
    match state.session_registry.kill_session_by_id(
        session_id,
        crate::control::security::sessions::KillReason::AdminKill,
    ) {
        Some(_db) => {
            state.audit_record_with_db(
                crate::control::security::audit::AuditEvent::SessionRevoked,
                Some(identity.tenant_id),
                Some(target_db),
                &identity.username,
                &format!("killed session '{session_id}' by {}", identity.username),
            );
            Ok(status("KILL SESSION"))
        }
        None => {
            // Session disappeared between authority check and kill — return
            // a precise error to the client and a separate audit record so
            // operators can distinguish "kill applied" from "kill raced".
            state.audit_record_with_db(
                crate::control::security::audit::AuditEvent::AdminAction,
                Some(identity.tenant_id),
                Some(target_db),
                &identity.username,
                &format!(
                    "KILL SESSION '{session_id}' raced — session disconnected before kill applied"
                ),
            );
            Err(err(
                "42704",
                format!("session '{session_id}' disconnected before KILL applied"),
            ))
        }
    }
}

/// KILL USER SESSIONS '<user_id>' [OIDC]
///
/// The number names a credential-store user. With `OIDC` it names the
/// `user_id` of a token's claims. The two share no id space, so one number
/// never ends the sessions of two principals. `SHOW SESSIONS` lists each
/// session's `user_id` and `auth_method`.
pub fn kill_user_sessions(
    state: &SharedState,
    identity: &AuthenticatedIdentity,
    parts: &[&str],
) -> Result<Vec<DdlResult>, DdlError> {
    const SYNTAX: &str = "syntax: KILL USER SESSIONS '<user_id>' [OIDC]";
    if !identity.is_superuser {
        return Err(err("42501", "permission denied: requires superuser"));
    }
    let oidc = match parts.len() {
        4 => false,
        5 if parts[4].trim_end_matches(';').eq_ignore_ascii_case("OIDC") => true,
        _ => return Err(err("42601", SYNTAX)),
    };
    let user_id_str = parts[3].trim_end_matches(';').trim_matches('\'');
    let user_id: u64 = user_id_str.parse().map_err(|_| {
        err(
            "22003",
            format!("invalid user_id '{user_id_str}': must be numeric"),
        )
    })?;

    let reason = crate::control::security::sessions::KillReason::AdminKill;
    let (killed, principal) = if oidc {
        let killed = state
            .session_registry
            .kill_sessions_for_oidc_user(user_id, reason);
        (killed, "oidc user_id")
    } else {
        let killed = state
            .session_registry
            .kill_sessions_for_stored_user(user_id, reason);
        (killed, "user_id")
    };

    state.audit_record(
        crate::control::security::audit::AuditEvent::AdminAction,
        Some(identity.tenant_id),
        &identity.username,
        &format!("killed {killed} sessions for {principal}={user_id}"),
    );

    Ok(status(&format!("KILL {killed}")))
}

/// Columns of `verify_audit_chain`.
pub(crate) const VERIFY_AUDIT_CHAIN_COLUMNS: &[ColumnSpec] = &[
    ColumnSpec::new("status", DdlColType::Text),
    ColumnSpec::new("entries", DdlColType::Text),
];

/// VERIFY AUDIT CHAIN
///
/// Verifies the whole chain: persisted catalog rows plus the in-memory buffer, merged by seq.
pub fn verify_audit_chain(
    state: &SharedState,
    identity: &AuthenticatedIdentity,
    _parts: &[&str],
) -> Result<Vec<DdlResult>, DdlError> {
    if !identity.is_superuser {
        return Err(err("42501", "permission denied: requires superuser"));
    }

    let (report, _last_in_range) = state
        .verify_audit_chain(1, u64::MAX)
        .map_err(|e| DdlError::from_error_in_context("audit log read failed", &e))?;
    match report.broken_at {
        None => {
            let columns = ColumnSpec::names(VERIFY_AUDIT_CHAIN_COLUMNS);
            let mut row = Map::new();
            row.insert("status".to_string(), JsonValue::String("VALID".to_string()));
            row.insert(
                "entries".to_string(),
                JsonValue::String(report.checked.to_string()),
            );
            Ok(vec![DdlResult::Rows(ShapedRows::text_rows(
                columns,
                vec![row],
            ))])
        }
        Some(broken_seq) => Err(err(
            "XX001",
            format!("audit chain broken at sequence {broken_seq}"),
        )),
    }
}
