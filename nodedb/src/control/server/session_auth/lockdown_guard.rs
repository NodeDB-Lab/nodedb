// SPDX-License-Identifier: BUSL-1.1

//! Emergency lockdown at request admission.
//!
//! `EMERGENCY LOCKDOWN` sets one flag on [`SharedState`]. Every door that
//! admits a client request calls [`check_lockdown`]. While the flag is set,
//! only a superuser and the internal service identity pass. Cluster
//! replication and the Data Plane run on internal identities and keep working.

use crate::control::security::identity::AuthenticatedIdentity;
use crate::control::state::SharedState;

/// Refuse a request from any identity that is not a superuser or an
/// internal service while the emergency lockdown is on.
///
/// The refusal names the lockdown reason and the way out. It leaves no audit
/// row per request, because a refused client that retries would fill the log.
pub fn check_lockdown(
    state: &SharedState,
    identity: &AuthenticatedIdentity,
    peer_addr: &str,
) -> crate::Result<()> {
    if !state.emergency.is_locked_down() || identity.is_superuser || identity.is_internal_service()
    {
        return Ok(());
    }
    let reason = state.emergency.lockdown_reason();
    tracing::debug!(
        user = %identity.username,
        peer = %peer_addr,
        reason = %reason,
        "request refused: emergency lockdown"
    );
    Err(crate::Error::RejectedAuthz {
        tenant_id: identity.tenant_id,
        resource: format!(
            "emergency lockdown ({reason}): only a superuser can run requests until EMERGENCY UNLOCK"
        ),
    })
}

#[cfg(test)]
mod tests {
    use std::sync::Arc;

    use super::*;
    use crate::bridge::dispatch::Dispatcher;
    use crate::control::security::identity::{AuthMethod, DatabaseSet, Role};
    use crate::types::TenantId;
    use crate::wal::WalManager;

    fn regular() -> AuthenticatedIdentity {
        AuthenticatedIdentity::new_regular(
            9,
            "alice",
            TenantId::new(3),
            AuthMethod::ScramSha256,
            vec![Role::ReadWrite],
            None,
            DatabaseSet::All,
        )
    }

    #[tokio::test]
    async fn a_regular_user_is_refused_only_while_the_lockdown_is_on() {
        let dir = tempfile::tempdir().expect("create test directory");
        let wal = Arc::new(
            WalManager::open_for_testing(&dir.path().join("test.wal")).expect("open test WAL"),
        );
        let (dispatcher, _data_sides) = Dispatcher::new(1, 64);
        let state = SharedState::new(dispatcher, wal).expect("construct shared state");
        assert!(check_lockdown(&state, &regular(), "127.0.0.1:1").is_ok());

        state.emergency.lockdown("security incident");
        let refused = check_lockdown(&state, &regular(), "127.0.0.1:1")
            .expect_err("a lockdown refuses a regular user");
        assert!(
            refused.to_string().contains("security incident"),
            "{refused}"
        );

        state.emergency.unlock();
        assert!(check_lockdown(&state, &regular(), "127.0.0.1:1").is_ok());
    }
}
