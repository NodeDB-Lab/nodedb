// SPDX-License-Identifier: BUSL-1.1

//! Protocol-neutral handler for `USE DATABASE <name>`.
//!
//! Enforces database existence, database access authorization, connection
//! admission permits, open-transaction rollback, channel unlisten, session
//! reset, and audit logging across stateful transports (pgwire and native).

use crate::control::security::identity::AuthenticatedIdentity;
use crate::control::server::shared::ddl::DdlError;
use crate::control::server::shared::session::{
    DmlTxnCtx, TransactionState, TxnDataPlane, lifecycle,
};
use crate::control::state::SharedState;
use crate::types::DatabaseId;

/// Switch the stateful session in `txn_ctx` to the named database.
pub async fn use_database(
    state: &SharedState,
    identity: &AuthenticatedIdentity,
    txn_ctx: &DmlTxnCtx<'_>,
    name: &str,
    dp: &impl TxnDataPlane,
) -> Result<DatabaseId, DdlError> {
    let catalog = state.credentials.catalog();

    let db_id = catalog
        .get_database_id_by_name(name)
        .map_err(|e| DdlError::from_error(&e))?
        .ok_or_else(|| DdlError::new("3D000", format!("database '{name}' does not exist")))?;

    if !identity.can_access_database(db_id) {
        use crate::control::security::audit::{ArcAuditEmitter, AuditEmitContext, AuditEmitter};
        let emitter = ArcAuditEmitter(std::sync::Arc::clone(&state.audit));
        emitter.emit(
            crate::control::security::audit::AuditEvent::PermissionDenied,
            &identity.username,
            &format!("USE DATABASE access denied: {name}"),
            AuditEmitContext::new(None, &identity.user_id.to_string(), &identity.username),
        );
        return Err(DdlError::new(
            "42501",
            format!("permission denied for database '{name}'"),
        ));
    }

    let sessions = txn_ctx.sessions;
    let session_id = txn_ctx.session_id;
    let current_db = sessions
        .get_current_database(session_id)
        .unwrap_or(DatabaseId::DEFAULT);
    if db_id != current_db {
        let permit = crate::control::server::admission::ScopedConnectionPermit::acquire(
            &state.admission_registry,
            db_id,
            identity.tenant_id,
        )
        .map_err(|error| {
            DdlError::new(
                nodedb_types::error::sqlstate::QUOTA_EXCEEDED,
                error.to_string(),
            )
        })?;
        sessions.set_admission_permit(session_id, permit);
    }

    if sessions.transaction_state(session_id) != TransactionState::Idle {
        lifecycle::run_rollback(sessions, session_id, identity, state, dp)
            .await
            .map_err(|e| DdlError::from_error(&e))?;
    }

    sessions.unlisten_all_channels(session_id, &state.notify_bus);
    sessions.reset_for_database_switch(session_id, db_id);

    state.audit_record_with_db(
        crate::control::security::audit::AuditEvent::DdlChange,
        None,
        Some(db_id),
        &identity.username,
        &format!("USE DATABASE {name}"),
    );

    Ok(db_id)
}
