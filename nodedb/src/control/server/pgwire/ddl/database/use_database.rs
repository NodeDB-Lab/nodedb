// SPDX-License-Identifier: BUSL-1.1

//! Handler for `USE DATABASE <name>` — mid-session database switch.
//!
//! Issues a session reset per the design:
//!   1. Aborts any open transaction.
//!   2. Invalidates all prepared statements for this connection.
//!   3. Rebinds `current_database` to the new database.
//!
//! If the named database does not exist, returns `DATABASE_NOT_FOUND` (3D000).
//! `\c <name>` in the CLI expands to `USE DATABASE <name>`.

use pgwire::api::results::{Response, Tag};
use pgwire::error::PgWireResult;

use crate::control::security::identity::AuthenticatedIdentity;
use crate::control::server::shared::session::{
    SessionId, SessionStore, TransactionState, TxnDataPlane, lifecycle,
};
use crate::control::state::SharedState;

use super::super::super::types::{error_to_pg_in_context, sqlstate_error};

/// Handle `USE DATABASE <name>`.
///
/// `sessions` must be the per-handler `SessionStore` so the transaction and
/// prepared-statement state for this connection can be reset atomically.
pub async fn handle_use_database(
    state: &SharedState,
    identity: &AuthenticatedIdentity,
    sessions: &SessionStore,
    session_id: SessionId,
    name: &str,
    dp: &impl TxnDataPlane,
) -> PgWireResult<Vec<Response>> {
    let catalog = state.credentials.catalog();

    // Verify the named database exists.
    let db_id = catalog
        .get_database_id_by_name(name)
        .map_err(|e| error_to_pg_in_context("catalog lookup failed", &e))?
        .ok_or_else(|| sqlstate_error("3D000", &format!("database '{name}' does not exist")))?;

    // Enforce `accessible_databases`: reject the switch if the identity does
    // not have access to the target database. Superusers bypass this check.
    if !identity.can_access_database(db_id) {
        use crate::control::security::audit::{ArcAuditEmitter, AuditEmitContext, AuditEmitter};
        let emitter = ArcAuditEmitter(std::sync::Arc::clone(&state.audit));
        emitter.emit(
            crate::control::security::audit::AuditEvent::PermissionDenied,
            &identity.username,
            &format!("USE DATABASE access denied: {name}"),
            AuditEmitContext::new(None, &identity.user_id.to_string(), &identity.username),
        );
        return Err(sqlstate_error(
            "42501",
            &format!("permission denied for database '{name}'"),
        ));
    }

    // A switch moves the connection into another database's connection cap, so
    // it must pass that database's admission the way a fresh connection does.
    // The new slots are taken before the old ones are released: a refused
    // switch leaves the connection admitted where it already is. A switch to
    // the database the connection is already in takes nothing — its slot is
    // held by this very connection.
    let current_db = sessions
        .get_current_database(session_id)
        .unwrap_or(crate::types::DatabaseId::DEFAULT);
    if db_id != current_db {
        let permit = crate::control::server::admission::ScopedConnectionPermit::acquire(
            &state.admission_registry,
            db_id,
            identity.tenant_id,
        )
        .map_err(|error| {
            sqlstate_error(
                nodedb_types::error::sqlstate::QUOTA_EXCEEDED,
                &error.to_string(),
            )
        })?;
        // Replacing the parked permit releases the previous database's slots.
        sessions.set_admission_permit(session_id, permit);
    }

    // Validation above intentionally precedes every cleanup operation: an
    // invalid or unauthorized target must leave the current session untouched.
    // Use the neutral rollback lifecycle while its transaction identity remains
    // available so reservations, GAP_FREE handles, overlays, buffered NOTIFYs,
    // and ordinary transaction cursors receive their established cleanup.
    if sessions.transaction_state(session_id) != TransactionState::Idle {
        lifecycle::run_rollback(sessions, session_id, identity, state, dp)
            .await
            .map_err(|e| error_to_pg_in_context("rollback of the open transaction", &e))?;
    }

    // LISTEN handles are database-scoped authority. Remove their receivers from
    // the bus before changing the mutable database binding.
    sessions.unlisten_all_channels(session_id, &state.notify_bus);

    // Clear remaining session-local state and bind the validated database.
    sessions.reset_for_database_switch(session_id, db_id);

    state.audit_record_with_db(
        crate::control::security::audit::AuditEvent::DdlChange,
        None,
        Some(db_id),
        &identity.username,
        &format!("USE DATABASE {name}"),
    );

    Ok(vec![Response::Execution(Tag::new("USE DATABASE"))])
}
