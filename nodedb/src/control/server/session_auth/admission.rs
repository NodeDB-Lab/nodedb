// SPDX-License-Identifier: BUSL-1.1

//! [`check_request_admission`] — the single composed entry point for the
//! blacklist, account-status, and rate-limit guards.
//!
//! `guards.rs` defines the individual primitives; this module composes them
//! in the order every transport needs, so no call site can apply them out of
//! order or forget one.

use nodedb_types::DatabaseId;

use crate::control::security::ratelimit::limiter::RateLimitResult;
use crate::control::security::request_scope::ClientRequestScope;
use crate::control::state::SharedState;

use super::guards::{check_blacklist, check_rate_limit, check_risk};
use super::status_guards::{check_account_status_for_operation, check_api_key_scope_admission};

fn record_admitted_peer(
    state: &SharedState,
    scope: &crate::control::security::request_scope::RequestAuthScope<'_>,
    peer_addr: &str,
) {
    if let Some(client_ip) = crate::control::security::risk::client_ip_from_peer(peer_addr) {
        state
            .risk_scorer
            .record_admitted_ip(&scope.auth().id, &client_ip);
    }
    state
        .database_metrics
        .record_tenant_qps(scope.database_id(), scope.identity().tenant_id.as_u64());
}

/// Run the full request-admission gate: internal-service exemption,
/// blacklist, account status, API key scopes, risk, then rate limit.
pub fn check_request_admission(
    state: &SharedState,
    request: &ClientRequestScope<'_, '_>,
    operation: &str,
) -> crate::Result<Option<RateLimitResult>> {
    let scope = request.scope();
    let peer_addr = request.peer_addr();
    if scope.identity().is_internal_service() {
        return Ok(None);
    }

    let database_id: DatabaseId = scope.database_id();
    super::admitted_database::note(database_id);
    check_blacklist(state, scope.identity(), peer_addr)?;
    super::lockdown_guard::check_lockdown(state, scope.identity(), peer_addr)?;
    check_account_status_for_operation(
        state,
        scope.identity(),
        scope.auth(),
        peer_addr,
        operation,
    )?;
    check_api_key_scope_admission(scope.identity(), operation)?;
    check_risk(state, scope.identity(), scope.auth(), peer_addr)?;

    let result = check_rate_limit(
        state,
        scope.identity(),
        scope.auth(),
        operation,
        database_id,
    )?;

    record_admitted_peer(state, scope, peer_addr);
    Ok(Some(result))
}

/// Run the blacklist + account-status + risk guards without rate limiting.
pub fn check_blacklist_and_status(
    state: &SharedState,
    request: &ClientRequestScope<'_, '_>,
) -> crate::Result<()> {
    let scope = request.scope();
    let peer_addr = request.peer_addr();
    if scope.identity().is_internal_service() {
        return Ok(());
    }

    super::admitted_database::note(scope.database_id());
    check_blacklist(state, scope.identity(), peer_addr)?;
    super::lockdown_guard::check_lockdown(state, scope.identity(), peer_addr)?;
    check_account_status_for_operation(
        state,
        scope.identity(),
        scope.auth(),
        peer_addr,
        "admit_door",
    )?;
    check_api_key_scope_admission(scope.identity(), "admit_door")?;
    check_risk(state, scope.identity(), scope.auth(), peer_addr)?;

    record_admitted_peer(state, scope, peer_addr);
    Ok(())
}

/// Enforce write-capable status (`Active` only) and API-key write scopes along with
/// blacklist, account status, and risk guards (for non-rate-limited mutating doors).
pub fn check_write_admission(
    state: &SharedState,
    request: &ClientRequestScope<'_, '_>,
) -> crate::Result<()> {
    let scope = request.scope();
    let peer_addr = request.peer_addr();
    if scope.identity().is_internal_service() {
        return Ok(());
    }

    super::admitted_database::note(scope.database_id());
    check_blacklist(state, scope.identity(), peer_addr)?;
    super::lockdown_guard::check_lockdown(state, scope.identity(), peer_addr)?;
    check_account_status_for_operation(state, scope.identity(), scope.auth(), peer_addr, "write")?;
    check_api_key_scope_admission(scope.identity(), "write")?;
    check_risk(state, scope.identity(), scope.auth(), peer_addr)?;

    record_admitted_peer(state, scope, peer_addr);
    Ok(())
}

#[cfg(test)]
#[path = "admission_tests.rs"]
mod tests;
