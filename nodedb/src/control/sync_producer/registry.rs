// SPDX-License-Identifier: BUSL-1.1

//! `SyncProducerRegistry` — durable, per-`lite_id` producer registry.
//!
//! Combines the `ProducerIdAllocator` (monotonic `u64` counter) with the
//! `SystemCatalog`-backed `_system.sync_producers` table to issue and persist
//! fenced `(producer_id, epoch)` tokens for each Lite client.
//!
//! ## Design
//!
//! This registry is the exact analogue of the surrogate allocator + catalog in
//! `crate::control::surrogate`: the allocator owns the in-memory counter; the
//! catalog owns the durable rows; this registry coordinates the two.
//!
//! `register` and `fence` are called from the Lite handshake path to make a
//! durable local fencing decision. After each successful local write the
//! handshake proposes a `SyncProducerRegister` / `SyncProducerFence` entry
//! through the metadata Raft group so every follower applies the same state
//! and the producer-id / epoch survive leader failover.
//!
//! `apply_register` and `apply_fence` are the idempotent per-node apply path
//! invoked by `MetadataCommitApplier` on every node (including the leader)
//! when those Raft entries commit.

use std::collections::HashMap;
use std::sync::{Arc, Mutex, RwLock};

use crate::control::security::catalog::SystemCatalog;
use crate::control::security::catalog::sync_producer::{
    PeerBindingKey, StoredProducerRegistration,
};
use crate::control::sync_producer::allocator::{ProducerHwmPersist, ProducerIdAllocator};
use crate::control::sync_producer::persist::SystemCatalogProducerHwm;

/// `ProducerRegistration` — the application-level view of a registered Lite
/// client, returned by `register` and `get`.
///
/// Producer-id `0` is reserved and will never be returned by `register`.
#[derive(Debug, Clone, PartialEq)]
pub struct ProducerRegistration {
    /// Stable, monotonic u64 identity for this Lite client's write stream.
    pub producer_id: u64,
    /// Current fencing epoch.  Any token with a lower epoch is stale.
    pub current_epoch: u64,
    /// Tenant that owns this registration.
    pub tenant_id: u64,
    /// Immutable authenticated user that owns this registration.
    pub user_id: u64,
    /// Unix-millisecond timestamp when the registration was created.
    pub created_ms: i64,
}

impl From<StoredProducerRegistration> for ProducerRegistration {
    fn from(s: StoredProducerRegistration) -> Self {
        Self {
            producer_id: s.producer_id,
            current_epoch: s.current_epoch,
            tenant_id: s.tenant_id,
            user_id: s.user_id,
            created_ms: s.created_ms,
        }
    }
}

impl From<&ProducerRegistration> for StoredProducerRegistration {
    fn from(r: &ProducerRegistration) -> Self {
        Self {
            producer_id: r.producer_id,
            current_epoch: r.current_epoch,
            tenant_id: r.tenant_id,
            user_id: r.user_id,
            created_ms: r.created_ms,
        }
    }
}

/// Durable, per-`lite_id` producer registry.
///
/// `Send + Sync` — Control Plane only; no io_uring, no Data Plane types.
pub struct SyncProducerRegistry {
    pub(super) catalog: Arc<SystemCatalog>,
    alloc: ProducerIdAllocator,
    registration_lock: Mutex<()>,
    /// Which producer owns each Loro peer id, mirrored from the catalog.
    ///
    /// Every inbound delta consults this, so it is answered from memory; the
    /// catalog rows remain the durable authority and are re-read whenever the
    /// key is not already known.
    pub(super) peer_bindings: RwLock<HashMap<PeerBindingKey, u64>>,
    /// Bindings this process has seen replicated, deliberately not persisted.
    ///
    /// A durable row proves this node claimed the peer id, not that the cluster
    /// agreed: a proposal can fail after the local write, and after a restart
    /// nothing distinguishes the two. Starting empty makes the first delta of
    /// each process re-propose an already-durable claim — idempotent, and the
    /// only thing that keeps an unreplicated claim from being trusted forever.
    pub(super) converged_peer_bindings: RwLock<std::collections::HashSet<PeerBindingKey>>,
}

impl SyncProducerRegistry {
    /// Open a registry backed by `catalog`.  The allocator is seeded from the
    /// persisted hwm so post-restart allocations cannot collide with pre-crash
    /// ones.
    pub fn open(catalog: Arc<SystemCatalog>) -> crate::Result<Self> {
        let hwm = catalog.get_producer_hwm()?;
        let alloc = ProducerIdAllocator::from_persisted_hwm(hwm);
        let peer_bindings = catalog
            .list_peer_bindings()?
            .into_iter()
            .map(|(key, binding)| (key, binding.producer_id))
            .collect();
        Ok(Self {
            catalog,
            alloc,
            registration_lock: Mutex::new(()),
            peer_bindings: RwLock::new(peer_bindings),
            converged_peer_bindings: RwLock::new(std::collections::HashSet::new()),
        })
    }

    /// Reload the allocator watermark and the peer bindings from the catalog,
    /// after the catalog rows were replaced. The watermark only rises.
    pub fn reload_from_catalog(&self) -> crate::Result<()> {
        self.alloc.restore_hwm(self.catalog.get_producer_hwm()?)?;
        let peer_bindings: HashMap<PeerBindingKey, u64> = self
            .catalog
            .list_peer_bindings()?
            .into_iter()
            .map(|(key, binding)| (key, binding.producer_id))
            .collect();
        *self
            .peer_bindings
            .write()
            .unwrap_or_else(|p| p.into_inner()) = peer_bindings;
        self.converged_peer_bindings
            .write()
            .unwrap_or_else(|p| p.into_inner())
            .clear();
        Ok(())
    }

    /// Look up the registration for `lite_id`.  Returns `None` if the Lite
    /// client has never registered.
    pub fn get(&self, lite_id: &str) -> crate::Result<Option<ProducerRegistration>> {
        Ok(self
            .catalog
            .get_producer_registration(lite_id)?
            .map(ProducerRegistration::from))
    }

    /// Atomically load or create a Lite producer registration.
    ///
    /// The returned boolean is `true` only when this call created the durable
    /// row. Existing ownership is immutable: a different authenticated tenant
    /// or user receives a typed error rather than replacing the registration.
    pub fn get_or_register(
        &self,
        lite_id: &str,
        tenant_id: u64,
        user_id: u64,
        epoch: u64,
        now_ms: i64,
    ) -> crate::Result<(ProducerRegistration, bool)> {
        let _guard = self
            .registration_lock
            .lock()
            .unwrap_or_else(|poisoned| poisoned.into_inner());
        if let Some(existing) = self.catalog.get_producer_registration(lite_id)? {
            if existing.tenant_id != tenant_id || existing.user_id != user_id {
                return Err(crate::Error::BadRequest {
                    detail: format!(
                        "lite_id '{lite_id}' is already owned by another authenticated principal"
                    ),
                });
            }
            return Ok((ProducerRegistration::from(existing), false));
        }

        let producer_id = self.alloc.alloc_one().map_err(crate::Error::from)?;
        let hwm_persist = SystemCatalogProducerHwm::new(self.catalog.clone());
        if self.alloc.should_flush() {
            self.alloc.flush(&hwm_persist).map_err(crate::Error::from)?;
        } else {
            hwm_persist.checkpoint(self.alloc.current_hwm())?;
        }

        let registration = ProducerRegistration {
            producer_id,
            current_epoch: epoch,
            tenant_id,
            user_id,
            created_ms: now_ms,
        };
        self.catalog
            .put_producer_registration(lite_id, &StoredProducerRegistration::from(&registration))?;
        Ok((registration, true))
    }

    /// Register a Lite client or return its immutable existing registration.
    pub fn register(
        &self,
        lite_id: &str,
        tenant_id: u64,
        user_id: u64,
        epoch: u64,
        now_ms: i64,
    ) -> crate::Result<ProducerRegistration> {
        self.get_or_register(lite_id, tenant_id, user_id, epoch, now_ms)
            .map(|(registration, _created)| registration)
    }

    /// Advance the fencing epoch for an existing registration.
    ///
    /// Returns `crate::Error::BadRequest` if `lite_id` has no registration.
    /// After this call any token issued with an epoch below `new_epoch` must
    /// be rejected by the write handler.
    pub fn fence(&self, lite_id: &str, new_epoch: u64) -> crate::Result<()> {
        let _guard = self
            .registration_lock
            .lock()
            .unwrap_or_else(|poisoned| poisoned.into_inner());
        let existing = self
            .catalog
            .get_producer_registration(lite_id)?
            .ok_or_else(|| crate::Error::BadRequest {
                detail: format!("no producer registration for lite_id '{lite_id}'"),
            })?;

        let updated = StoredProducerRegistration {
            // A fence never lowers the epoch.
            current_epoch: existing.current_epoch.max(new_epoch),
            ..existing
        };
        self.catalog.put_producer_registration(lite_id, &updated)
    }

    /// Idempotent per-node apply for a replicated registration.
    ///
    /// Called by `MetadataCommitApplier` on every node (including the leader)
    /// when a `SyncProducerRegister` Raft entry commits. Advances the
    /// allocator HWM so a future leader never reissues `producer_id`, then
    /// writes the registration row verbatim. Re-applying the same entry
    /// overwrites identical state — safe for duplicate delivery.
    pub fn apply_register(
        &self,
        lite_id: &str,
        producer_id: u64,
        tenant_id: u64,
        user_id: u64,
        epoch: u64,
        created_ms: i64,
    ) -> crate::Result<()> {
        let _guard = self
            .registration_lock
            .lock()
            .unwrap_or_else(|poisoned| poisoned.into_inner());
        self.alloc
            .restore_hwm(producer_id)
            .map_err(crate::Error::from)?;

        let hwm_persist = SystemCatalogProducerHwm::new(self.catalog.clone());
        hwm_persist.checkpoint(self.alloc.current_hwm())?;

        let row = StoredProducerRegistration {
            producer_id,
            current_epoch: epoch,
            tenant_id,
            user_id,
            created_ms,
        };
        if let Some(existing) = self.catalog.get_producer_registration(lite_id)? {
            let is_identical = existing.producer_id == producer_id
                && existing.tenant_id == tenant_id
                && existing.user_id == user_id
                && existing.created_ms == created_ms;
            if !is_identical {
                return Err(crate::Error::BadRequest {
                    detail: format!("conflicting replicated registration for lite_id '{lite_id}'"),
                });
            }
            return Ok(());
        }
        self.catalog.put_producer_registration(lite_id, &row)
    }

    /// Idempotent per-node apply for a replicated epoch fence.
    ///
    /// Called by `MetadataCommitApplier` on every node when a
    /// `SyncProducerFence` Raft entry commits. Uses max-wins: sets
    /// `current_epoch = max(stored, new_epoch)`. If no registration row
    /// exists for `lite_id`, returns `Ok(())` — a fence with no prior
    /// register entry is tolerated for reordering or missing-entry cases.
    pub fn apply_fence(&self, lite_id: &str, new_epoch: u64) -> crate::Result<()> {
        let _guard = self
            .registration_lock
            .lock()
            .unwrap_or_else(|poisoned| poisoned.into_inner());
        let Some(existing) = self.catalog.get_producer_registration(lite_id)? else {
            return Ok(());
        };
        let updated = StoredProducerRegistration {
            current_epoch: existing.current_epoch.max(new_epoch),
            ..existing
        };
        self.catalog.put_producer_registration(lite_id, &updated)
    }
}

// ── Tests ─────────────────────────────────────────────────────────────────────

#[cfg(test)]
#[path = "registry_tests.rs"]
mod tests;
