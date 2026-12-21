// SPDX-License-Identifier: BUSL-1.1

//! Per-connection DDL audit context.
//!
//! Each protocol's statement entry calls [`AuditScope::statement`] before it
//! runs the statement: pgwire simple and extended, native SQL, HTTP
//! `/v1/query`, HTTP NDJSON and WebSocket RPC. Every client SQL entrypoint
//! shares this audit scope so neutral DDL and `CREATE ARRAY` proposals record
//! the statement text uniformly. A statement that carries a secret installs its
//! redacted text, so no secret reaches the metadata log.
//! Every `propose_catalog_entry` call that fires inside that scope picks
//! up the context and attaches it to the replicated
//! [`MetadataEntry::CatalogDdlAudited`]
//! so the applier can emit the audit record on every replica —
//! including followers that never saw the raw SQL.
//!
//! The slot is connection-scoped, not thread-scoped: the statement
//! handler awaits between install and consumption, and tokio may move
//! the task to another worker at any of those awaits.

use std::cell::RefCell;
use std::future::Future;

use crate::control::security::identity::AuthenticatedIdentity;

/// Minimal identity/SQL snapshot captured at a statement's entry.
///
/// Cloned into every `CatalogDdlAudited` entry proposed while it's
/// active. [`AuditScope::drop`] restores the outer context on scope exit.
#[derive(Debug, Clone)]
pub struct AuditCtx {
    pub auth_user_id: String,
    pub auth_user_name: String,
    pub sql_text: String,
}

/// Run `f` against this connection's audit slot, or return `default` when the
/// caller runs outside any connection scope.
fn with_slot<T>(default: T, f: impl FnOnce(&RefCell<Option<AuditCtx>>) -> T) -> T {
    super::conn_scope::with_scope(default, |scope| f(&scope.audit))
}

impl AuditCtx {
    /// The context of one statement `identity` runs. A statement that
    /// carries a secret (a credential, a user password) records its redacted
    /// text.
    pub fn for_statement(identity: &AuthenticatedIdentity, sql: &str) -> Self {
        Self {
            auth_user_id: identity.user_id.to_string(),
            auth_user_name: identity.username.clone(),
            sql_text: nodedb_sql::ddl_ast::parse::audit_text_for(sql)
                .unwrap_or_else(|| sql.to_string()),
        }
    }
}

/// RAII guard that installs `ctx` in the connection's audit slot on
/// construction and restores the outer context on drop. Install one per
/// statement so nested DDL proposers inherit that statement's context.
pub struct AuditScope {
    outer: Option<AuditCtx>,
}

impl AuditScope {
    pub fn new(ctx: AuditCtx) -> Self {
        let outer = with_slot(None, |c| c.borrow_mut().replace(ctx));
        Self { outer }
    }

    /// Install the context of one statement `identity` runs.
    pub fn statement(identity: &AuthenticatedIdentity, sql: &str) -> Self {
        Self::new(AuditCtx::for_statement(identity, sql))
    }
}

impl Drop for AuditScope {
    fn drop(&mut self) {
        let outer = self.outer.take();
        with_slot((), |c| *c.borrow_mut() = outer);
    }
}

/// Return a clone of the currently-installed audit context, if any.
pub fn current() -> Option<AuditCtx> {
    with_slot(None, |c| c.borrow().clone())
}

/// Run `future`, an action with no statement text, in slots of its own with
/// `action` as its audit text.
///
/// The future proposes outside any transaction.
pub async fn with_action_context<F: Future>(
    identity: &AuthenticatedIdentity,
    action: String,
    future: F,
) -> F::Output {
    let ctx = AuditCtx {
        auth_user_id: identity.user_id.to_string(),
        auth_user_name: identity.username.clone(),
        sql_text: action,
    };
    super::conn_scope::scoped(async move {
        let _scope = AuditScope::new(ctx);
        future.await
    })
    .await
}

#[cfg(test)]
#[path = "audit_context_tests.rs"]
mod tests;
