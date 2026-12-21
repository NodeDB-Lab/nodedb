// SPDX-License-Identifier: BUSL-1.1

//! Batched binding on [`super::SurrogateAssigner`]: `assign_bound_many` and
//! `bind_many`.
//!
//! A batch takes the registry write lock once and writes every new binding,
//! plus a due watermark row, in one catalog transaction. The transaction
//! commits durably once, so N keys cost one durable sync. The WAL bind records
//! follow the commit under the same lock.

use nodedb_types::{CollectionKey, Surrogate, TenantId};
use rustc_hash::{FxHashMap, FxHashSet};

use super::types::SurrogateAssigner;
use crate::control::security::catalog::surrogate_pk_batch::BatchBinding;

impl SurrogateAssigner {
    /// Resolve every key of `pks` to a stable surrogate and bind it in this
    /// node's catalog, in `pks` order.
    ///
    /// - A key already bound keeps its binding (no allocation).
    /// - A key repeated in `pks` gets one surrogate.
    /// - Every other key draws a fresh surrogate. The pass draws one
    ///   contiguous range for all of them, in first-seen order. All new
    ///   bindings commit in one catalog transaction under one registry write
    ///   lock.
    ///
    /// Only a node that is the keys' home binds this way. A cluster node whose
    /// reserved batch runs empty commits what it drew, awaits the refill loop's
    /// next batch with the lock released, and continues with the rest.
    pub async fn assign_bound_many(
        &self,
        key: CollectionKey<'_>,
        tenant_id: TenantId,
        pks: &[&[u8]],
    ) -> crate::Result<Vec<Surrogate>> {
        let catalog = self.credential_store.catalog();
        let mut out = catalog.get_surrogates_for_pks(key, tenant_id, pks)?;
        while out.iter().any(Option::is_none) {
            if self.try_assign_bound_batch(key, tenant_id, pks, &mut out)? {
                break;
            }
            self.await_reserved_batch().await?;
        }
        out.into_iter()
            .map(|slot| {
                slot.ok_or_else(|| crate::Error::Internal {
                    detail: format!("a key in '{}' stayed unbound after assign", key.name()),
                })
            })
            .collect()
    }

    /// One [`Self::assign_bound_many`] pass under the registry write lock.
    /// Fills every `None` slot it can. Returns `false` when this node's
    /// reserved batch ran empty before every slot was drawn.
    fn try_assign_bound_batch(
        &self,
        key: CollectionKey<'_>,
        tenant_id: TenantId,
        pks: &[&[u8]],
        out: &mut [Option<Surrogate>],
    ) -> crate::Result<bool> {
        let registry = self.registry_write()?;
        let missing: Vec<usize> = (0..out.len()).filter(|&i| out[i].is_none()).collect();
        // Each distinct unbound key once, in first-seen order.
        let mut seen: FxHashSet<&[u8]> =
            FxHashSet::with_capacity_and_hasher(missing.len(), Default::default());
        let unbound: Vec<&[u8]> = missing
            .iter()
            .map(|&i| pks[i])
            .filter(|pk| seen.insert(*pk))
            .collect();
        // One contiguous draw for every unbound key. A key another assigner
        // bound since the caller's read keeps that binding: the commit below
        // is first-wins, so its drawn value goes unused.
        let drawn = self.alloc_range_locked(&registry, unbound.len())?;
        let rows: Vec<(&[u8], Surrogate)> = match drawn {
            Some(range) => unbound
                .iter()
                .copied()
                .zip(range.map(Surrogate::new))
                .collect(),
            None => Vec::new(),
        };
        let complete = rows.len() == unbound.len();
        if !complete {
            self.refill_notify.notify_one();
        }
        self.nudge_refill_if_low(&registry);
        if rows.is_empty() {
            return Ok(complete);
        }
        let hwm = self.due_flush_hwm(&registry);
        let bound = self.commit_bindings(key, tenant_id, &rows, hwm)?;
        if hwm.is_some() {
            self.finish_committed_flush(&registry)?;
        }
        let winners: FxHashMap<&[u8], Surrogate> = rows
            .iter()
            .zip(&bound)
            .map(|(&(pk, _), binding)| (pk, binding.surrogate))
            .collect();
        for &index in &missing {
            if out[index].is_none() {
                out[index] = winners.get(pks[index]).copied();
            }
        }
        Ok(complete)
    }

    /// Bind each `(pk, carried)` row of one collection first-wins, in one
    /// catalog transaction, and return the authoritative surrogate per row in
    /// `rows` order.
    ///
    /// - A key already bound keeps its binding; the carried value is dropped.
    /// - A key repeated in `rows` binds its first carried value.
    /// - Every new binding writes its WAL bind record before the lock
    ///   releases, and the registry watermark rises past it.
    ///
    /// Never allocates and never advances the allocator's draw position.
    pub fn bind_many(
        &self,
        key: CollectionKey<'_>,
        tenant_id: TenantId,
        rows: &[(&[u8], Surrogate)],
    ) -> crate::Result<Vec<Surrogate>> {
        let catalog = self.credential_store.catalog();
        let pks: Vec<&[u8]> = rows.iter().map(|&(pk, _)| pk).collect();
        // First-wins pre-check without the write lock: a batch whose keys are
        // all bound (replay, retry, the planning node itself) writes nothing.
        let existing = catalog.get_surrogates_for_pks(key, tenant_id, &pks)?;
        if existing.iter().all(Option::is_some) {
            return Ok(existing.into_iter().flatten().collect());
        }
        let registry = self.registry_write()?;
        let bound = self
            .credential_store
            .catalog()
            .put_surrogates_with_hwm(key, tenant_id, rows, None)?;
        let highest = bound
            .iter()
            .filter(|binding| binding.inserted)
            .map(|binding| binding.surrogate.as_u32())
            .max();
        let wal_result = self.append_inserted_binds(key, tenant_id, rows, &bound);
        if let Some(highest) = highest {
            // Keeps a later local draw from re-issuing a committed carried value,
            // even if appending the WAL record failed.
            let restore_result = registry.restore_hwm(highest);
            if let Err(e) = restore_result {
                if wal_result.is_ok() {
                    return Err(crate::Error::Internal {
                        detail: format!("surrogate bind restore_hwm failed: {e}"),
                    });
                }
                tracing::error!(
                    highest,
                    error = %e,
                    "surrogate bind restore_hwm failed after WAL append error"
                );
            }
        }
        wal_result?;
        Ok(bound.into_iter().map(|binding| binding.surrogate).collect())
    }

    /// Write `rows` first-wins and the due watermark `hwm` in one catalog
    /// transaction, then append the rows it inserted as WAL bind batch records.
    /// The caller holds the registry write lock.
    pub(super) fn commit_bindings(
        &self,
        key: CollectionKey<'_>,
        tenant_id: TenantId,
        rows: &[(&[u8], Surrogate)],
        hwm: Option<u32>,
    ) -> crate::Result<Vec<BatchBinding>> {
        let bound = self
            .credential_store
            .catalog()
            .put_surrogates_with_hwm(key, tenant_id, rows, hwm)?;
        self.append_inserted_binds(key, tenant_id, rows, &bound)?;
        Ok(bound)
    }

    fn append_inserted_binds(
        &self,
        key: CollectionKey<'_>,
        tenant_id: TenantId,
        rows: &[(&[u8], Surrogate)],
        bound: &[BatchBinding],
    ) -> crate::Result<()> {
        let inserted: Vec<(u32, &[u8])> = rows
            .iter()
            .zip(bound)
            .filter(|(_, binding)| binding.inserted)
            .map(|(&(pk, _), binding)| (binding.surrogate.as_u32(), pk))
            .collect();
        self.wal_appender
            .record_binds_to_wal(key, tenant_id, &inserted)
    }
}

#[cfg(test)]
#[path = "batch_ops_tests.rs"]
mod tests;
