// SPDX-License-Identifier: BUSL-1.1

//! Test entry to the COMMIT path of the connection's DDL buffer.

use crate::control::state::SharedState;

use super::connection::{ConnectionId, SessionId};
use super::ddl_flush::{DdlCommitPlan, begin_commit, finalize_pending};
use super::store::SessionStore;

/// Reserve and finalize the entries this connection's open transaction
/// buffered, as COMMIT does. Call it inside a connection scope.
pub(crate) async fn commit_buffered_ddl(state: &SharedState) -> crate::Result<()> {
    let sessions = SessionStore::new();
    let session_id = SessionId::from(ConnectionId::new(1).expect("nonzero connection id"));
    match begin_commit(state, &sessions, session_id).await? {
        DdlCommitPlan::Pending(handle) => finalize_pending(state, handle).await,
        DdlCommitPlan::None => Ok(()),
    }
}
