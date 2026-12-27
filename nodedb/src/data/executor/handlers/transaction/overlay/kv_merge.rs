// SPDX-License-Identifier: BUSL-1.1

//! Fold a transaction's staging overlay into a KV scan, one base row at a
//! time, so an in-transaction KV `SCAN` sees the transaction's own
//! uncommitted writes (read-your-own-writes).
//!
//! A KV row's overlay identity is its raw key, hex encoded by
//! `kv_row_identity`. [`KvOverlayView::resolve_base`] answers what the
//! transaction sees in place of one base row. [`KvOverlayView::for_each_addition`]
//! then yields the staged puts whose key the base walk never visited.
//!
//! A caller can resolve base rows while it reads them and stop early. It
//! then skips the additions, because the rows it holds already answer it.
//! A caller that reads every base row runs the additions after the walk.

use std::collections::HashSet;

use nodedb_types::{RowIdentity, Surrogate};

use super::super::stage_write::{kv_row_identity, unhex_key};
use super::{Staged, StagedTtl, TxnOverlay};
use crate::data::executor::core_loop::CoreLoop;
use crate::types::{DatabaseId, TenantId, TxnId};

/// What a transaction sees in place of one base KV row.
pub(in crate::data::executor) enum KvBaseRow {
    /// A staged delete, a staged past expiry or a truncate hides the row.
    Hidden,
    /// No staged write touches the row, so the base value stands.
    Base,
    /// A staged put replaces the base value.
    Staged(Vec<u8>),
}

/// One transaction's staged KV writes for one collection, read row by row.
pub(in crate::data::executor) struct KvOverlayView<'a> {
    overlay: &'a TxnOverlay,
    coll_key: &'a (DatabaseId, TenantId, String),
    now_ms: u64,
    base_visible: bool,
    /// The identities of the base rows resolved so far. An addition with
    /// one of them is a replacement the base walk already applied.
    seen: HashSet<RowIdentity>,
}

impl<'a> KvOverlayView<'a> {
    /// What the transaction sees in place of base row `key`. Marks the key
    /// seen, so [`Self::for_each_addition`] skips it.
    pub(in crate::data::executor) fn resolve_base(
        &mut self,
        key: &[u8],
    ) -> crate::Result<KvBaseRow> {
        let doc_id = kv_row_identity(key);
        let resolved = if self.staged_expired(&doc_id)? {
            // A staged EXPIRE with a past instant hides the row whether or
            // not its value is staged too. An `Expire` on a base-only row
            // stages the TTL delta alone.
            KvBaseRow::Hidden
        } else {
            match self
                .overlay
                .get_by_doc_id(self.coll_key, &doc_id)?
                .as_deref()
            {
                Some(Staged::Tombstone) => KvBaseRow::Hidden,
                Some(Staged::Put(staged)) => KvBaseRow::Staged(staged.clone()),
                None if self.base_visible => KvBaseRow::Base,
                None => KvBaseRow::Hidden,
            }
        };
        self.seen.insert(doc_id);
        Ok(resolved)
    }

    /// Pass each staged put whose key no [`Self::resolve_base`] call named
    /// to `f(key, value)`, in overlay order. A staged put past its staged
    /// expiry is left out. `f` answers whether to go on.
    pub(in crate::data::executor) fn for_each_addition<E, F>(&self, mut f: F) -> Result<(), E>
    where
        E: From<crate::Error>,
        F: FnMut(Vec<u8>, Vec<u8>) -> Result<bool, E>,
    {
        for item in self.overlay.iter_doc_entries_for_collection(self.coll_key) {
            let (doc_id, staged) = item?;
            if self.seen.contains(&doc_id) {
                continue;
            }
            let Staged::Put(value) = &*staged else {
                continue;
            };
            if self.staged_expired(&doc_id)? {
                continue;
            }
            let Some(key) = unhex_key(doc_id.as_str()) else {
                continue;
            };
            if !f(key, value.clone())? {
                return Ok(());
            }
        }
        Ok(())
    }

    /// The surrogate the staged row under `key` commits with. `None` when no
    /// staged write names the key, or the row is bound to none.
    pub(in crate::data::executor) fn staged_surrogate(
        &self,
        key: &[u8],
    ) -> crate::Result<Option<Surrogate>> {
        let Some(slot) = self
            .overlay
            .surrogate_for_doc_id(self.coll_key, &kv_row_identity(key))?
        else {
            return Ok(None);
        };
        let durable = self.overlay.wal_surrogate(self.coll_key, slot)?;
        Ok(Some(Surrogate::new(durable)).filter(|s| *s != Surrogate::ZERO))
    }

    fn staged_expired(&self, doc_id: &RowIdentity) -> crate::Result<bool> {
        Ok(matches!(
            self.overlay.get_ttl_by_doc_id(self.coll_key, doc_id)?,
            Some(StagedTtl::ExpireAt(t)) if t <= self.now_ms
        ))
    }
}

impl CoreLoop {
    /// The staged KV writes of `txn_id` for `coll_key`. `None` when the
    /// transaction staged nothing for the collection, so every base row
    /// stands and no row is added.
    pub(in crate::data::executor) fn kv_overlay_view<'a>(
        &'a self,
        txn_id: TxnId,
        coll_key: &'a (DatabaseId, TenantId, String),
    ) -> Option<KvOverlayView<'a>> {
        // Read-your-own-writes refreshes the lease (see the reaper).
        self.touch_overlay(txn_id);
        let overlay = self.txn_overlays.get(&txn_id)?;
        if !overlay.stages_collection(coll_key) {
            return None;
        }
        Some(KvOverlayView {
            overlay,
            coll_key,
            now_ms: self.kv_read_now_ms(),
            base_visible: overlay.base_visible(coll_key),
            seen: HashSet::new(),
        })
    }

    /// Fold the staging overlay of `txn_id` into a whole KV scan result of
    /// `(key, value)` pairs.
    ///
    /// A staged tombstone or past expiry hides its base row. A staged put
    /// replaces the base value and is kept only when `matches` accepts it.
    /// A staged put for a key absent from `rows` is appended when `matches`
    /// accepts it. `matches` is the predicate the base scan applied, on
    /// `(raw key, value)`: a KV row folds its key in as its `key` field.
    pub(in crate::data::executor) fn merge_kv_overlay_into_scan(
        &self,
        txn_id: TxnId,
        coll_key: &(DatabaseId, TenantId, String),
        rows: &mut Vec<(Vec<u8>, Vec<u8>)>,
        matches: &dyn Fn(&[u8], &[u8]) -> bool,
    ) -> crate::Result<()> {
        let Some(mut view) = self.kv_overlay_view(txn_id, coll_key) else {
            return Ok(());
        };
        let mut kept = Vec::with_capacity(rows.len());
        for (key, value) in rows.drain(..) {
            match view.resolve_base(&key)? {
                KvBaseRow::Hidden => {}
                KvBaseRow::Base => kept.push((key, value)),
                KvBaseRow::Staged(staged) => {
                    if matches(&key, &staged) {
                        kept.push((key, staged));
                    }
                }
            }
        }
        view.for_each_addition(|key, value| -> crate::Result<bool> {
            if matches(&key, &value) {
                kept.push((key, value));
            }
            Ok(true)
        })?;
        *rows = kept;
        Ok(())
    }
}
