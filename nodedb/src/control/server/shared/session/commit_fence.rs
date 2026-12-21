// SPDX-License-Identifier: BUSL-1.1

//! Descriptor-version fence for an interactive transaction's buffered writes.
//!
//! A buffered write is planned at STATEMENT time and dispatched at COMMIT —
//! an arbitrarily later point, bounded only by how long the client holds the
//! block open. The statement's `QueryLeaseScope` is retained for the whole
//! block, but a lease grant never compares the requested version against the
//! catalog: a lease taken after a DDL already committed is still granted at
//! the superseded version. Re-comparing the retained holds against the
//! catalog immediately before the durable dispatch is what closes that
//! window.

use crate::control::gateway::version_check::check_descriptor_holds;
use crate::control::security::catalog::SystemCatalog;

use super::connection::SessionId;
use super::outcome::AbortReason;
use super::store::SessionStore;

/// Re-compare every descriptor version this transaction's buffered writes were
/// planned against with the catalog as it stands now.
///
/// Returns `Some(AbortReason::SchemaChanged)` when the catalog has moved on,
/// or when this node lost a lease the buffered statements hold. Either aborts
/// the COMMIT before any durable write.
pub(super) fn check_buffered_descriptors(
    catalog: &SystemCatalog,
    sessions: &SessionStore,
    session_id: SessionId,
) -> Option<AbortReason> {
    // A lease this node lost while the block was open: other nodes can have
    // committed a DDL this node's catalog has not applied yet.
    if let Some(revoked) = sessions.tx_lease_revoked(session_id) {
        return Some(AbortReason::SchemaChanged {
            detail: revoked.to_string(),
        });
    }
    let holds = sessions.tx_descriptor_versions(session_id);
    check_descriptor_holds(catalog, &holds)
        .err()
        .map(|error| AbortReason::SchemaChanged {
            detail: error.to_string(),
        })
}

#[cfg(test)]
#[path = "commit_fence_tests.rs"]
mod tests;
