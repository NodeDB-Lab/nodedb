// SPDX-License-Identifier: BUSL-1.1

//! Trigger-aware statement staging for [`OpenSystemTxn`].

use crate::control::security::auth_context::AuthContext;
use crate::control::security::identity::AuthenticatedIdentity;
use crate::control::server::shared::session::DmlTxnCtx;
use crate::control::server::shared::txn_route::{
    StatementEvents, TxnTaskContext, TxnTaskOutcome, route_txn_task,
};
use crate::event::EventSource;

use super::live::{OpenSystemTxn, TxnSession};
use super::run::{
    SystemTxnError, SystemTxnStatement, dispatch_read, dispatch_staged, refuse_unbufferable,
    staging_error,
};

impl<'s> OpenSystemTxn<'s> {
    /// Stage one planned statement now, firing its `BEFORE`, `INSTEAD OF`,
    /// `SYNC AFTER ROW`, and `SYNC AFTER STATEMENT` triggers at `cascade_depth`.
    /// A statement carrying a write the transaction cannot buffer is refused
    /// before any of its tasks runs. `index` in a returned error counts tasks
    /// within this statement.
    pub async fn stage_with_triggers(
        &self,
        statement: SystemTxnStatement,
        identity: &AuthenticatedIdentity,
        auth: &AuthContext,
        cascade_depth: u32,
    ) -> Result<(), SystemTxnError> {
        let SystemTxnStatement { tasks, lease_scope } = statement;
        let total = tasks.len();
        refuse_unbufferable(tasks.iter(), 0, total)?;
        let scope = self.scope().map_err(|source| SystemTxnError::Statement {
            index: 0,
            total,
            source,
        })?;
        let sessions = scope.sessions();
        let session_id = scope.session_id();
        let txn_ctx = DmlTxnCtx {
            sessions,
            session_id,
        };
        let route_ctx = TxnTaskContext {
            state: self.state,
            identity,
            auth,
            txn: &txn_ctx,
            lease_scope: &lease_scope,
            fire_triggers: true,
            single_statement_implicit: false,
            cascade_depth,
        };
        let mut events = StatementEvents::default();
        for (index, task) in tasks.into_iter().enumerate() {
            let buffered_before = sessions.buffered_task_count(session_id);
            let outcome = route_txn_task(&route_ctx, task, &mut events, |staged| {
                dispatch_staged(self.state, staged, self.event_source)
            })
            .await
            .map_err(|error| SystemTxnError::Statement {
                index,
                total,
                source: staging_error(error),
            })?;
            match outcome {
                TxnTaskOutcome::Dispatch(task) => {
                    if let Err(source) = dispatch_read(self.state, *task).await {
                        return Err(SystemTxnError::Statement {
                            index,
                            total,
                            source,
                        });
                    }
                }
                TxnTaskOutcome::Staged(_)
                | TxnTaskOutcome::Buffered
                | TxnTaskOutcome::InsteadOf
                | TxnTaskOutcome::CloneHandled(_) => {}
            }
            if self.event_source == EventSource::Trigger
                && matches!(scope, TxnSession::Joined { .. })
            {
                sessions.mark_body_tasks_since(session_id, buffered_before);
            }
        }
        events
            .fire(&route_ctx)
            .await
            .map_err(|source| SystemTxnError::Statement {
                index: total.saturating_sub(1),
                total,
                source,
            })?;
        Ok(())
    }
}
