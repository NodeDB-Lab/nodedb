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
    DmlTxnCtx, SessionId, SessionStore, TxnDataPlane, use_database,
};
use crate::control::state::SharedState;

use super::super::super::types::sqlstate_error;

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
    let txn_ctx = DmlTxnCtx {
        sessions,
        session_id,
    };
    use_database::use_database(state, identity, &txn_ctx, name, dp)
        .await
        .map_err(|e| sqlstate_error(&e.sqlstate, &e.message))?;
    Ok(vec![Response::Execution(Tag::new("USE DATABASE"))])
}
