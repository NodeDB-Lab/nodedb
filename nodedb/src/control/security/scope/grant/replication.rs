// SPDX-License-Identifier: BUSL-1.1

//! Applier-side helpers for replicated scope grants.
//!
//! The `prepare_*` half is pure: it builds the `StoredScopeGrant` a
//! `CatalogEntry::PutScopeGrant` proposal carries, without touching the
//! catalog or the in-memory map. The `install_replicated_*` half mutates only
//! the in-memory map, and runs on every node from the post-apply hook. Durable
//! state is written exclusively by the applier, so the grant a node authorizes
//! with is always one the cluster agreed on.
//!
//! `propose_grant` / `propose_revoke` are the single entry points that turn a
//! prepared record into that replicated write. Every producer of a scope-grant
//! mutation — the DDL handlers and the expiry sweep alike — goes through them,
//! so there is exactly one place that knows how a grant reaches durable state.

use crate::control::catalog_entry::CatalogEntry;
use crate::control::metadata_proposer::propose_catalog_entry_async;
use crate::control::security::catalog::StoredScopeGrant;
use crate::control::security::time::{expiry_after, now_secs};
use crate::control::state::SharedState;

use super::store::ScopeGrantStore;
use super::types::{ScopeGrant, ScopeGrantParams, grant_key};

/// Replicate a scope-grant upsert (`GRANT SCOPE`, and `RENEW SCOPE`, which is
/// the same upsert with a later expiry, and the automatic downgrade the expiry
/// sweep issues).
///
/// A grant that only reached the node that decided on it authorizes there
/// and nowhere else, so the catalog write is the applier's job on every node.
pub(crate) async fn propose_grant(
    state: &SharedState,
    stored: &StoredScopeGrant,
) -> crate::Result<()> {
    let entry = CatalogEntry::PutScopeGrant(Box::new(stored.clone()));
    propose_catalog_entry_async(state, &entry).await?;
    Ok(())
}

/// Replicate a scope-grant removal, as [`propose_grant`] does an upsert.
pub(crate) async fn propose_revoke(
    state: &SharedState,
    scope_name: &str,
    grantee_type: &str,
    grantee_id: &str,
) -> crate::Result<()> {
    let entry = CatalogEntry::DeleteScopeGrant {
        scope_name: scope_name.to_string(),
        grantee_type: grantee_type.to_string(),
        grantee_id: grantee_id.to_string(),
    };
    propose_catalog_entry_async(state, &entry).await?;
    Ok(())
}

/// What a `RENEW SCOPE` resolves to against the current in-memory state.
pub enum RenewOutcome {
    /// No grant exists for this `(scope, grantee_type, grantee_id)`.
    NotFound,
    /// The grant never expires, so there is nothing to extend and nothing
    /// to replicate.
    AlreadyPermanent,
    /// Propose this record to move the expiry out; a renew is an ordinary
    /// upsert carrying a later `expires_at`, so it reuses `PutScopeGrant`.
    Extend(Box<StoredScopeGrant>),
}

/// Extend the expiry of `grant` by `extend_secs`, measured from whichever of
/// its expiry and now is later.
pub fn renew_stored(mut grant: StoredScopeGrant, extend_secs: u64) -> crate::Result<RenewOutcome> {
    if grant.expires_at == 0 {
        return Ok(RenewOutcome::AlreadyPermanent);
    }
    grant.expires_at = expiry_after(grant.expires_at.max(now_secs()), extend_secs)?;
    Ok(RenewOutcome::Extend(Box::new(grant)))
}

impl ScopeGrantStore {
    /// Build a `StoredScopeGrant` ready for replication without mutating state.
    pub fn prepare_grant(&self, params: ScopeGrantParams<'_>) -> crate::Result<StoredScopeGrant> {
        let ScopeGrantParams {
            scope_name,
            grantee_type,
            grantee_id,
            granted_by,
            expires_at,
            grace_period_secs,
            on_expire_action,
            conditions,
        } = params;

        ScopeGrant {
            scope_name: scope_name.into(),
            grantee_type: grantee_type.into(),
            grantee_id: grantee_id.into(),
            granted_by: granted_by.into(),
            granted_at: now_secs(),
            expires_at,
            grace_period_secs,
            on_expire_action: on_expire_action.into(),
            conditions,
        }
        .to_stored()
    }

    /// Build the record that extends an existing grant's expiry by
    /// `extend_secs`, without mutating state.
    ///
    /// The extension is measured from whichever of the current expiry and now
    /// is later, so renewing a grant that already lapsed does not silently
    /// back-date the new deadline into the past.
    pub fn prepare_renew(
        &self,
        scope_name: &str,
        grantee_type: &str,
        grantee_id: &str,
        extend_secs: u64,
    ) -> crate::Result<RenewOutcome> {
        let key = grant_key(scope_name, grantee_type, grantee_id);
        let grants = self.grants.read().unwrap_or_else(|p| p.into_inner());
        let Some(existing) = grants.get(&key) else {
            return Ok(RenewOutcome::NotFound);
        };
        renew_stored(existing.to_stored()?, extend_secs)
    }

    /// Install a replicated scope grant into the in-memory map.
    ///
    /// A record whose conditions do not decode is skipped rather than
    /// installed unconditionally: an unreadable restriction has to deny,
    /// never widen. The catalog row the applier already wrote keeps the
    /// payload, so a build that understands it picks the grant up at restart.
    pub fn install_replicated_grant(&self, stored: &StoredScopeGrant) {
        let grant = match ScopeGrant::from_stored(stored) {
            Ok(grant) => grant,
            Err(e) => {
                tracing::warn!(
                    scope = %stored.scope_name,
                    grantee_type = %stored.grantee_type,
                    grantee_id = %stored.grantee_id,
                    error = %e,
                    "install_replicated_grant: undecodable conditions — skipping"
                );
                return;
            }
        };
        let key = grant_key(&stored.scope_name, &stored.grantee_type, &stored.grantee_id);
        self.grants
            .write()
            .unwrap_or_else(|p| p.into_inner())
            .insert(key, grant);
    }

    /// Remove a replicated scope grant from the in-memory map.
    pub fn install_replicated_revoke(
        &self,
        scope_name: &str,
        grantee_type: &str,
        grantee_id: &str,
    ) -> bool {
        let key = grant_key(scope_name, grantee_type, grantee_id);
        self.grants
            .write()
            .unwrap_or_else(|p| p.into_inner())
            .remove(&key)
            .is_some()
    }

    /// Build and install a grant in one step, exactly as the replicated apply
    /// path does. Test-only: production must propose `PutScopeGrant` so the
    /// grant reaches every node, and this shorthand deliberately skips that.
    #[cfg(test)]
    pub(crate) fn grant(&self, params: ScopeGrantParams<'_>) -> crate::Result<()> {
        let stored = self.prepare_grant(params)?;
        self.install_replicated_grant(&stored);
        Ok(())
    }
}

#[cfg(test)]
#[path = "replication_tests.rs"]
mod tests;
