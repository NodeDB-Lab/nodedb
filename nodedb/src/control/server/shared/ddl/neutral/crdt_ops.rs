// SPDX-License-Identifier: BUSL-1.1

//! Protocol-neutral CRDT operations exposed as SQL-like functions.
//!
//! - `SELECT crdt_state('collection', 'doc_id')` → read CRDT snapshot
//! - `SELECT crdt_apply('collection', 'doc_id', 'delta_hex')` → apply CRDT delta
//!
//! Handlers build [`DdlResult`](super::super::result::DdlResult) directly and
//! carry no pgwire types.

use serde_json::{Map, Value as JsonValue};

use crate::bridge::envelope::PhysicalPlan;
use crate::control::crdt_post_image_policy::ExternalCrdtPostImagePolicy;
use crate::control::planner::sql_plan_convert::convert::db_qualified;
use crate::control::security::audit::ArcAuditEmitter;
use crate::control::security::identity::{AuthenticatedIdentity, Permission};
use crate::control::server::response_shape::types::ShapedRows;
use crate::control::server::shared::authorization::{authorize_collection, authorize_task_set};
use crate::control::server::shared::ddl::sql_parse::hex_decode;
use crate::control::server::shared::request_collection::request_collection;
use crate::control::server::shared::session::StatementDeadline;
use crate::control::state::SharedState;
use crate::types::DatabaseId;
use nodedb_physical::physical_plan::CrdtOp;
use nodedb_physical::physical_task::{PhysicalTask, PostSetOp};

use super::super::result::{DdlError, DdlResult};

fn unquote_delimited(trimmed: &str, quote: char) -> Result<String, DdlError> {
    let Some(inner) = trimmed
        .strip_prefix(quote)
        .and_then(|s| s.strip_suffix(quote))
    else {
        return Err(DdlError::new("42601", "malformed quoted argument"));
    };
    let mut out = String::with_capacity(inner.len());
    let mut chars = inner.chars().peekable();
    while let Some(ch) = chars.next() {
        if ch == quote {
            if chars.peek() == Some(&quote) {
                chars.next();
                out.push(quote);
            } else {
                return Err(DdlError::new(
                    "42601",
                    "unexpected trailing tokens in quoted argument",
                ));
            }
        } else {
            out.push(ch);
        }
    }
    Ok(out)
}

fn unquote_arg(raw: &str) -> Result<String, DdlError> {
    let trimmed = raw.trim();
    if trimmed.is_empty() {
        return Err(DdlError::new(
            "42601",
            "empty argument in CRDT function call",
        ));
    }
    if trimmed.starts_with('\'') {
        return unquote_delimited(trimmed, '\'');
    }
    if trimmed.starts_with('"') {
        return unquote_delimited(trimmed, '"');
    }
    Ok(trimmed.to_string())
}

/// Parse function arguments from SQL like `SELECT func('arg1', 'arg2')`
/// respecting single/double quotes and escaped `''` / `""`.
fn parse_function_args(sql: &str) -> Result<Vec<String>, DdlError> {
    let start = sql
        .find('(')
        .ok_or_else(|| DdlError::new("42601", "expected '(' in CRDT function call"))?
        + 1;
    let bytes = sql.as_bytes();
    let mut i = start;
    let mut arg_start = start;
    let mut in_single = false;
    let mut in_double = false;
    let mut depth = 0usize;
    let mut args = Vec::new();
    let mut close_at = None;

    while i < bytes.len() {
        let b = bytes[i];
        if in_single {
            if b == b'\'' {
                if bytes.get(i + 1) == Some(&b'\'') {
                    i += 2;
                    continue;
                }
                in_single = false;
            }
            i += 1;
            continue;
        }
        if in_double {
            if b == b'"' {
                if bytes.get(i + 1) == Some(&b'"') {
                    i += 2;
                    continue;
                }
                in_double = false;
            }
            i += 1;
            continue;
        }
        match b {
            b'\'' => in_single = true,
            b'"' => in_double = true,
            b'(' => depth += 1,
            b')' if depth == 0 => {
                close_at = Some(i);
                break;
            }
            b')' => depth -= 1,
            b',' if depth == 0 => {
                args.push(unquote_arg(&sql[arg_start..i])?);
                arg_start = i + 1;
            }
            _ => {}
        }
        i += 1;
    }

    if in_single || in_double {
        return Err(DdlError::new("42601", "unterminated quoted argument"));
    }
    let end = close_at.ok_or_else(|| DdlError::new("42601", "unterminated argument list"))?;
    let tail = sql[end + 1..].trim().trim_end_matches(';').trim();
    if !tail.is_empty() {
        return Err(DdlError::new(
            "42601",
            "unexpected trailing tokens after CRDT function call",
        ));
    }
    let last = &sql[arg_start..end];
    if !args.is_empty() || !last.trim().is_empty() {
        args.push(unquote_arg(last)?);
    }
    Ok(args)
}

/// `SELECT crdt_state('collection', 'doc_id')`
///
/// Returns the CRDT document snapshot as lowercase hex text.
pub async fn crdt_state(
    state: &SharedState,
    identity: &AuthenticatedIdentity,
    database_id: DatabaseId,
    sql: &str,
) -> Result<Vec<DdlResult>, DdlError> {
    let args = parse_function_args(sql)?;
    if args.len() != 2 {
        return Err(DdlError::new(
            "42601",
            "syntax: SELECT crdt_state('collection', 'doc_id')",
        ));
    }

    let collection =
        request_collection(database_id, &args[0]).map_err(|e| DdlError::from_error(&e))?;
    let document_id = &args[1];
    if document_id.is_empty() {
        return Err(DdlError::new("22023", "document_id must not be empty"));
    }

    let plan = PhysicalPlan::Crdt(CrdtOp::Read {
        collection: nodedb_types::QualifiedCollection::new(database_id, &collection),
        document_id: document_id.clone(),
    });

    // Synchronous dispatch via the blocking bridge.
    // A CRDT state read is a read of the collection's rows, so it carries the
    // same authorization and row-level security as any other read of them.
    // This handler is only ever reached through `shared::ddl::dispatch`,
    // which native/pgwire/HTTP each call after their own single per-request
    // admission gate — so this request was already admitted once.
    let result = crate::control::server::shared::ddl::user_dispatch::dispatch_for_identity(
        crate::control::server::shared::ddl::user_dispatch::DispatchRequest {
            state,
            identity,
            database_id,
            collection: &collection,
            plan,
            deadline: StatementDeadline::of_statement(state),
            // This handler receives no session or peer information; the
            // request was admitted at its own transport entry, and
            // `AlreadyAdmitted` carries no address precisely so there is
            // nothing to invent here.
            admission: crate::control::server::shared::ddl::user_dispatch::RequestAdmission::AlreadyAdmitted,
            // No session reaches this handler, so its read takes the strong
            // default (see `DmlTxnCtx::linearizable_reads`).
            linearizable: true,
            txn_id: None,
            verified_jwt: None,
            session_id: None,
        },
    )
    .await
    .map_err(|e| DdlError::from_error(&e))?;

    let columns = vec!["crdt_state".to_string()];

    if result.is_empty() {
        return Ok(vec![DdlResult::Rows(ShapedRows::text_rows(
            columns,
            Vec::new(),
        ))]);
    }

    let text = hex::encode(&result);
    let mut row = Map::new();
    row.insert("crdt_state".to_string(), JsonValue::String(text));

    Ok(vec![DdlResult::Rows(ShapedRows::text_rows(
        columns,
        vec![row],
    ))])
}

/// `SELECT crdt_apply('collection', 'doc_id', 'delta_hex')`
///
/// Applies a CRDT delta and returns the result.
pub async fn crdt_apply(
    state: &SharedState,
    identity: &AuthenticatedIdentity,
    database_id: DatabaseId,
    sql: &str,
) -> Result<Vec<DdlResult>, DdlError> {
    let args = parse_function_args(sql)?;
    if args.len() != 3 {
        return Err(DdlError::new(
            "42601",
            "syntax: SELECT crdt_apply('collection', 'doc_id', 'delta_hex')",
        ));
    }

    let collection =
        request_collection(database_id, &args[0]).map_err(|e| DdlError::from_error(&e))?;
    let document_id = &args[1];
    if document_id.is_empty() {
        return Err(DdlError::new("22023", "document_id must not be empty"));
    }
    let delta_str = &args[2];
    if delta_str.len() > nodedb_crdt::DEFAULT_MAX_DELTA_BYTES.saturating_mul(2) {
        return Err(DdlError::new("54000", "CRDT delta exceeds maximum size"));
    }

    let delta =
        hex_decode(delta_str).ok_or_else(|| DdlError::new("22023", "invalid hex in CRDT delta"))?;
    if delta.len() > nodedb_crdt::DEFAULT_MAX_DELTA_BYTES {
        return Err(DdlError::new("54000", "CRDT delta exceeds maximum size"));
    }

    let tenant_id = identity.tenant_id;
    let audit = ArcAuditEmitter(std::sync::Arc::clone(&state.audit));
    authorize_collection(
        identity,
        database_id,
        &collection,
        Permission::Write,
        &state.permissions,
        &state.roles,
        &audit,
    )
    .map_err(|error| DdlError::new("42501", format!("permission denied: {}", error.resource())))?;

    let surrogate = crate::control::server::surrogate_exchange::assign_surrogate_routed(
        state,
        nodedb_types::CollectionKey::from_bare(database_id, &collection),
        tenant_id,
        document_id.as_bytes(),
        crate::types::TraceId::ZERO,
    )
    .await
    .map_err(|e| DdlError::from_error(&e))?;

    let plan = PhysicalPlan::Crdt(CrdtOp::Apply {
        collection: nodedb_types::QualifiedCollection::new(database_id, &collection),
        document_id: document_id.clone(),
        delta,
        peer_id: identity.user_id,
        mutation_id: 0,
        surrogate,
        provenance: None,
        // Local pgwire write, not a replicated peer sync — no constraint fence.
        constraint_version_required: 0,
        expected_frontier_digest: None,
        // The delta names no valid time: the row keeps its interval.
        valid_time: nodedb_physical::physical_plan::ValidTimeChange::default(),
    });
    let task = PhysicalTask {
        tenant_id,
        vshard_id: nodedb_types::CollectionKey::from_bare(database_id, &collection).vshard(),
        database_id,
        plan,
        post_set_op: PostSetOp::None,
        txn_id: None,
    };
    let authorized = authorize_task_set(
        identity,
        std::slice::from_ref(&task),
        &state.permissions,
        &state.roles,
        &audit,
    )
    .map_err(|error| DdlError::new("42501", format!("permission denied: {}", error.resource())))?
    .into_tasks()
    .into_iter()
    .next()
    .ok_or_else(|| DdlError::internal("authorization returned no capability"))?;

    // Route through the Raft proposer gate so the delta is quorum-durable under
    // replication. A local-only dispatch will land the delta on the receiving
    // node only — it will be lost to every follower and entirely on failover.
    //
    // RLS write policies are stored keyed by `db_qualified(database_id,
    // collection)`, so the policy must be handed that same key or it silently
    // misses a policy on a non-default database.
    let qualified_collection = db_qualified(database_id, &collection);
    let crs_set = crate::control::crs_context::crs_set_for(state);
    let policy = ExternalCrdtPostImagePolicy::from_identity(
        tenant_id,
        database_id,
        &qualified_collection,
        identity,
        "sql".into(),
        crate::control::crdt_post_image_policy::PolicyServices {
            rls: &state.rls,
            audit: &audit,
            crs_set: &crs_set,
        },
    )
    .with_type_guards_from(state, database_id);
    crate::control::crdt_admission::dispatch_authorized_crdt_apply_admitted(
        state,
        crate::control::crdt_admission::AuthorizedCrdtApplyAdmissionRequest {
            authorized,
            collection: &qualified_collection,
            deadline: StatementDeadline::of_statement(state),
            event_source: crate::event::EventSource::User,
            policy: &policy,
        },
    )
    .await
    .map_err(|e| DdlError::from_error(&e))?;

    let columns = vec!["result".to_string()];
    let mut row = Map::new();
    row.insert("result".to_string(), JsonValue::String("OK".to_string()));

    Ok(vec![DdlResult::Rows(ShapedRows::text_rows(
        columns,
        vec![row],
    ))])
}

#[cfg(test)]
mod tests {
    use super::parse_function_args;

    #[test]
    fn parse_function_args_handles_quotes_commas_and_escapes() {
        assert_eq!(
            parse_function_args("SELECT crdt_state('notes', 'a, ''b'' (c)')").unwrap(),
            vec!["notes", "a, 'b' (c)"]
        );
        assert_eq!(
            parse_function_args("SELECT crdt_apply('notes', 'doc-1', 'deadbeef');").unwrap(),
            vec!["notes", "doc-1", "deadbeef"]
        );
        assert!(parse_function_args("SELECT crdt_state('notes', 'unterminated)").is_err());
        assert!(parse_function_args("SELECT crdt_state('notes', 'a' 'b')").is_err());
        assert!(parse_function_args("SELECT crdt_state('notes', 'a' extra)").is_err());
        assert!(parse_function_args("SELECT crdt_state('notes', )").is_err());
        assert_eq!(
            parse_function_args("SELECT crdt_state('notes', '')").unwrap(),
            vec!["notes", ""]
        );
    }
}
