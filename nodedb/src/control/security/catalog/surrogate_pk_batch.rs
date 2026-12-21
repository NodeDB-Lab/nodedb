// SPDX-License-Identifier: BUSL-1.1

//! Batched surrogate ↔ PK catalog ops on the surrogate PK map tables.
//!
//! A batch binds many keys of one collection in one redb write transaction.
//! The transaction commits once with the database's default durability, so a
//! batch of N keys costs one durable sync instead of N. A batch sorts its keys
//! and walks each table with one cursor (see [`super::surrogate_sorted`]).

use nodedb_types::{CollectionKey, DatabaseId, Surrogate, TenantId};
use redb::ReadableDatabase;

use crate::types::SurrogateBindEntry;

use super::surrogate_hwm::{HWM_KEY, SURROGATE_HWM};
use super::surrogate_scope::{read_scope, rev_key, scope_or_create};
use super::surrogate_sorted::{SortedKeys, insert_rev_sorted, merge_insert, probe};
use super::types::{SURROGATE_PK, SURROGATE_PK_REV, SystemCatalog, catalog_err};

/// The outcome of binding one key in a batch.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct BatchBinding {
    /// The surrogate the key is bound to after the batch commits.
    pub surrogate: Surrogate,
    /// Whether this batch wrote the binding. `false` when the key was bound
    /// before the batch, or earlier in the same batch.
    pub inserted: bool,
}

impl SystemCatalog {
    /// Bind many keys of one collection in one write transaction, first-wins.
    ///
    /// A key already bound in the catalog keeps its binding. A key repeated in
    /// `rows` binds to its first surrogate. Every new binding writes the
    /// forward and the reverse row. Returns one [`BatchBinding`] per row, in
    /// `rows` order.
    pub fn put_surrogates(
        &self,
        key: CollectionKey<'_>,
        tenant_id: TenantId,
        rows: &[(&[u8], Surrogate)],
    ) -> crate::Result<Vec<BatchBinding>> {
        self.put_surrogates_with_hwm(key, tenant_id, rows, None)
    }

    /// [`Self::put_surrogates`] that also writes the allocator high-watermark
    /// row in the same transaction when `hwm` is `Some`. The bindings and the
    /// watermark reach disk in one commit.
    pub fn put_surrogates_with_hwm(
        &self,
        key: CollectionKey<'_>,
        tenant_id: TenantId,
        rows: &[(&[u8], Surrogate)],
        hwm: Option<u32>,
    ) -> crate::Result<Vec<BatchBinding>> {
        if rows.is_empty() && hwm.is_none() {
            return Ok(Vec::new());
        }
        let txn = self
            .db
            .begin_write()
            .map_err(|e| catalog_err("surrogate_pk batch write txn", e))?;
        let mut out = Vec::with_capacity(rows.len());
        {
            if !rows.is_empty() {
                let scope = scope_or_create(&txn, key, tenant_id)?;
                let keys = SortedKeys::new(scope, rows.iter().map(|&(pk, _)| pk));
                // A repeated key binds the surrogate of its first occurrence.
                let carried = |u: usize| rows[keys.first(u)].1.as_u32();
                let before = {
                    let mut fwd = txn
                        .open_table(SURROGATE_PK)
                        .map_err(|e| catalog_err("open surrogate_pk", e))?;
                    merge_insert(&mut fwd, &keys, carried)?
                };
                let reverse: Vec<(u128, &[u8])> = (0..keys.len())
                    .filter(|&u| before[u].is_none())
                    .map(|u| (rev_key(scope, carried(u)), keys.pk(u)))
                    .collect();
                let mut rev = txn
                    .open_table(SURROGATE_PK_REV)
                    .map_err(|e| catalog_err("open surrogate_pk_rev", e))?;
                insert_rev_sorted(&mut rev, reverse)?;
                for i in 0..rows.len() {
                    let u = keys.unique_of(i);
                    out.push(match before[u] {
                        Some(bound) => BatchBinding {
                            surrogate: Surrogate::new(bound),
                            inserted: false,
                        },
                        None => BatchBinding {
                            surrogate: Surrogate::new(carried(u)),
                            inserted: keys.first(u) == i,
                        },
                    });
                }
            }
            if let Some(hwm) = hwm {
                let mut table = txn
                    .open_table(SURROGATE_HWM)
                    .map_err(|e| catalog_err("open surrogate_hwm", e))?;
                table
                    .insert(HWM_KEY, hwm)
                    .map_err(|e| catalog_err("insert surrogate_hwm", e))?;
            }
        }
        txn.commit()
            .map_err(|e| catalog_err("surrogate_pk batch commit", e))?;
        Ok(out)
    }

    /// Insert or overwrite many bindings of one collection in one write
    /// transaction. A later row for a key replaces an earlier one. A key that
    /// moves to a new surrogate loses the reverse row of its old one. Used
    /// where the caller's bindings are authoritative, such as a Raft snapshot
    /// install.
    pub fn overwrite_surrogates(
        &self,
        key: CollectionKey<'_>,
        tenant_id: TenantId,
        rows: &[(&[u8], Surrogate)],
    ) -> crate::Result<()> {
        if rows.is_empty() {
            return Ok(());
        }
        let txn = self
            .db
            .begin_write()
            .map_err(|e| catalog_err("surrogate_pk overwrite txn", e))?;
        {
            let scope = scope_or_create(&txn, key, tenant_id)?;
            let keys = SortedKeys::new(scope, rows.iter().map(|&(pk, _)| pk));
            // The last occurrence of a key is its authoritative surrogate.
            let mut last: Vec<u32> = vec![0; keys.len()];
            for (i, &(_, surrogate)) in rows.iter().enumerate() {
                last[keys.unique_of(i)] = surrogate.as_u32();
            }
            let mut stale: Vec<u128> = Vec::new();
            {
                let mut fwd = txn
                    .open_table(SURROGATE_PK)
                    .map_err(|e| catalog_err("open surrogate_pk", e))?;
                for (u, &surrogate) in last.iter().enumerate() {
                    let old = fwd
                        .insert(keys.key(u), surrogate)
                        .map_err(|e| catalog_err("insert surrogate_pk", e))?
                        .map(|v| v.value());
                    if let Some(old) = old.filter(|&old| old != surrogate) {
                        stale.push(rev_key(scope, old));
                    }
                }
            }
            let mut rev = txn
                .open_table(SURROGATE_PK_REV)
                .map_err(|e| catalog_err("open surrogate_pk_rev", e))?;
            for old in stale {
                rev.remove(old)
                    .map_err(|e| catalog_err("remove surrogate_pk_rev", e))?;
            }
            let reverse: Vec<(u128, &[u8])> = last
                .iter()
                .enumerate()
                .map(|(u, &surrogate)| (rev_key(scope, surrogate), keys.pk(u)))
                .collect();
            insert_rev_sorted(&mut rev, reverse)?;
        }
        txn.commit()
            .map_err(|e| catalog_err("surrogate_pk overwrite commit", e))
    }

    /// [`Self::overwrite_surrogates`] for bindings across collections: one
    /// write transaction per `(database, tenant, collection)` the entries name.
    pub fn overwrite_surrogate_entries(&self, entries: &[SurrogateBindEntry]) -> crate::Result<()> {
        let mut groups: Vec<(u64, u64, &str)> = Vec::new();
        for e in entries {
            let group = (e.database_id, e.tenant_id, e.collection.as_str());
            if !groups.contains(&group) {
                groups.push(group);
            }
        }
        for (database_id, tenant_id, collection) in groups {
            let rows: Vec<(&[u8], Surrogate)> = entries
                .iter()
                .filter(|e| {
                    e.database_id == database_id
                        && e.tenant_id == tenant_id
                        && e.collection == collection
                })
                .map(|e| (e.pk.as_slice(), Surrogate::new(e.surrogate)))
                .collect();
            self.overwrite_surrogates(
                CollectionKey::from_bare(DatabaseId::new(database_id), collection),
                TenantId::new(tenant_id),
                &rows,
            )?;
        }
        Ok(())
    }

    /// The surrogate bound to each of `pks` in one collection, in `pks` order,
    /// read in one read transaction. `None` for a key with no binding.
    pub fn get_surrogates_for_pks(
        &self,
        key: CollectionKey<'_>,
        tenant_id: TenantId,
        pks: &[&[u8]],
    ) -> crate::Result<Vec<Option<Surrogate>>> {
        if pks.is_empty() {
            return Ok(Vec::new());
        }
        let txn = self
            .db
            .begin_read()
            .map_err(|e| catalog_err("surrogate_pk batch read txn", e))?;
        let Some(scope) = read_scope(&txn, key, tenant_id)? else {
            return Ok(vec![None; pks.len()]);
        };
        let table = txn
            .open_table(SURROGATE_PK)
            .map_err(|e| catalog_err("open surrogate_pk", e))?;
        let keys = SortedKeys::new(scope, pks.iter().copied());
        let found = probe(&table, &keys)?;
        Ok((0..pks.len())
            .map(|i| found[keys.unique_of(i)].map(Surrogate::new))
            .collect())
    }
}

#[cfg(test)]
#[path = "surrogate_pk_batch_tests.rs"]
mod tests;
