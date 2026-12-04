// SPDX-License-Identifier: BUSL-1.1

//! An owned transaction block for work the database initiates itself.

use std::sync::Arc;

use crate::control::server::shared::session::{DmlTxnCtx, SessionId, SessionStore};

/// A private session sitting inside a transaction block, owned by the caller.
///
/// Client transactions live on a connection; a trigger or event action has no
/// connection, so it brings its own session. The store is private to this
/// scope, so the fixed session identity never collides with another scope's.
///
/// Open it inside `conn_scope::scoped_system_txn`. Its COMMIT and ROLLBACK
/// drain the DDL buffer of the connection scope they run in.
pub struct SystemTxnScope {
    sessions: Arc<SessionStore>,
    session_id: SessionId,
}

impl SystemTxnScope {
    /// Open a transaction block on a fresh private session, activating the
    /// current connection scope's DDL buffer.
    pub fn begin() -> Result<Self, crate::Error> {
        Self::open(true)
    }

    /// Open a transaction block on a fresh private session without activating
    /// any connection-scoped DDL buffer, for owned transactions held across
    /// wire frames.
    pub(crate) fn begin_without_ddl() -> Result<Self, crate::Error> {
        Self::open(false)
    }

    fn open(activate_ddl: bool) -> Result<Self, crate::Error> {
        let sessions = Arc::new(SessionStore::new());
        let addr = std::net::SocketAddr::from(([0, 0, 0, 0], 0));
        // `begin` reports success without entering the block when the session
        // does not exist yet, so the session must be created first.
        sessions.ensure_session(addr);
        let session_id = SessionId::from(addr);

        if activate_ddl {
            // DDL buffers into the slots `conn_scope::scoped_system_txn` installs
            // around the transaction, and COMMIT applies it with the writes.
            crate::control::server::shared::session::ddl_buffer::activate();
        }
        sessions.begin(session_id)?;

        Ok(Self {
            sessions,
            session_id,
        })
    }

    /// Borrow the DML routing context for this scope's session.
    pub fn ctx(&self) -> DmlTxnCtx<'_> {
        DmlTxnCtx {
            sessions: &self.sessions,
            session_id: self.session_id,
        }
    }

    pub fn sessions(&self) -> &SessionStore {
        &self.sessions
    }

    /// Shared handle to this scope's private session store.
    pub fn sessions_arc(&self) -> &Arc<SessionStore> {
        &self.sessions
    }

    pub fn session_id(&self) -> SessionId {
        self.session_id
    }
}
