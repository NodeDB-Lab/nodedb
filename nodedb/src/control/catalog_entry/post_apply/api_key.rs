// SPDX-License-Identifier: BUSL-1.1

//! ApiKey post-apply side effects — upsert / mark-revoked the
//! in-memory `api_keys` cache.

use std::sync::Arc;

use crate::control::security::catalog::StoredApiKey;
use crate::control::security::sessions::KillReason;
use crate::control::state::SharedState;

pub fn put(stored: StoredApiKey, shared: Arc<SharedState>) {
    shared.api_keys.install_replicated_key(&stored);
}

/// Mark the key revoked and end the sessions it opened, on every node.
pub fn revoke(key_id: String, shared: Arc<SharedState>) {
    shared.api_keys.install_replicated_revoke(&key_id);
    shared
        .session_registry
        .kill_sessions_for_api_key(&key_id, KillReason::AdminKill);
}

#[cfg(test)]
#[path = "api_key_tests.rs"]
mod tests;
