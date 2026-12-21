// SPDX-License-Identifier: BUSL-1.1

//! An owned `'static` system transaction for streaming loads across frames.

use std::sync::Arc;

use crate::control::security::identity::AuthenticatedIdentity;
use crate::control::server::shared::session::conn_scope::scoped_system_txn;
use crate::control::server::shared::session::{DmlTxnCtx, commit};
use crate::control::state::SharedState;
use crate::event::EventSource;

use super::data_plane::SystemTxnDataPlane;
use super::live::{commit_outcome_to_result, ended, rollback_owned_scope, spawn_drop_rollback};
use super::run::SystemTxnError;
use super::scope::SystemTxnScope;

/// An owned `'static` system transaction that outlives any single future.
///
/// End it with [`Self::commit`] or [`Self::rollback`]: both release its
/// staging overlay. If dropped uncommitted (for example on client disconnect),
/// its `Drop` spawns an async task to roll back its overlay.
pub struct OwnedSystemTxn {
    state: Arc<SharedState>,
    /// `None` once `commit`, `rollback`, or `drop` took it.
    scope: Option<SystemTxnScope>,
    identity: AuthenticatedIdentity,
    event_source: EventSource,
}

impl OwnedSystemTxn {
    /// Open a transaction block on a fresh private session owned by this
    /// handle, without altering the caller task's DDL buffer.
    pub fn begin(
        state: Arc<SharedState>,
        identity: AuthenticatedIdentity,
        event_source: EventSource,
    ) -> Result<Self, SystemTxnError> {
        let scope = SystemTxnScope::begin_without_ddl()
            .map_err(|source| SystemTxnError::Begin { source })?;
        Ok(Self {
            state,
            scope: Some(scope),
            identity,
            event_source,
        })
    }

    /// Borrow the DML routing context for this transaction's private session.
    pub fn txn_ctx(&self) -> crate::Result<DmlTxnCtx<'_>> {
        let scope = self.scope.as_ref().ok_or_else(ended)?;
        Ok(scope.ctx())
    }

    /// Commit every staged write atomically and release the staging overlay.
    pub async fn commit(mut self) -> Result<(), SystemTxnError> {
        let scope = self
            .scope
            .take()
            .ok_or_else(ended)
            .map_err(|source| SystemTxnError::CommitFailed { source })?;
        let dp = SystemTxnDataPlane {
            state: &self.state,
            event_source: self.event_source,
            applied_key: None,
        };
        let outcome = scoped_system_txn(commit::run_commit(
            scope.sessions(),
            scope.session_id(),
            &self.identity,
            &self.state,
            &dp,
        ))
        .await;
        commit_outcome_to_result(outcome)
    }

    /// Discard every staged write and release the staging overlay.
    pub async fn rollback(mut self) {
        let Some(scope) = self.scope.take() else {
            return;
        };
        scoped_system_txn(rollback_owned_scope(
            &self.state,
            &scope,
            &self.identity,
            self.event_source,
            "rollback of an owned system transaction",
        ))
        .await;
    }
}

impl Drop for OwnedSystemTxn {
    fn drop(&mut self) {
        let Some(scope) = self.scope.take() else {
            return;
        };
        spawn_drop_rollback(
            Some(Arc::clone(&self.state)),
            scope,
            self.identity.clone(),
            self.event_source,
        );
    }
}

#[cfg(test)]
#[path = "owned_tests.rs"]
mod tests;
