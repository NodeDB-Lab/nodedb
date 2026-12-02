// SPDX-License-Identifier: BUSL-1.1

//! Fold a transaction's staging overlay into a document scan, one base row at
//! a time, so an in-transaction document scan sees the transaction's own
//! uncommitted writes (read-your-own-writes).
//!
//! A document row's overlay identity is its surrogate.
//! [`DocOverlayView::resolve_base`] answers what the transaction sees in place
//! of one base row. [`DocOverlayView::for_each_addition`] then yields the
//! staged puts whose row the base walk never visited.
//!
//! A caller resolves each base row before its filter runs, so a staged delete
//! or a filter-failing staged put never counts toward a row bound. A caller
//! that stops early skips the additions, because the rows it holds already
//! answer it. A caller that reads every base row runs the additions after the
//! walk.
//!
//! The KV scan has the same shape in `kv_merge`. The two stay separate: a KV
//! row is keyed by its raw key and carries a staged TTL, and a document row
//! is keyed by surrogate and carries a staged valid interval.

use std::collections::HashSet;

use nodedb_types::{StorageKey, Surrogate};

use super::{Staged, TxnOverlay};
use crate::data::executor::core_loop::CoreLoop;
use crate::types::{DatabaseId, TenantId, TxnId};

/// What a transaction sees in place of one base document row.
pub(in crate::data::executor) enum DocBaseRow {
    /// A staged delete, a truncate, or a staged put whose valid interval
    /// excludes the read's instant hides the row.
    Hidden,
    /// No staged write touches the row, so the base body stands.
    Base,
    /// A staged put replaces the base body. The bytes are the staged body as
    /// the overlay holds it.
    Staged(Vec<u8>),
}

/// One transaction's staged document writes for one collection, read row by
/// row.
pub(in crate::data::executor) struct DocOverlayView<'a> {
    overlay: &'a TxnOverlay,
    coll_key: &'a (DatabaseId, TenantId, String),
    base_visible: bool,
    /// The valid-time instant the read selects. A staged put is the newest
    /// version of its row. One whose interval excludes the instant hides the
    /// row, as the read does after COMMIT.
    valid_at_ms: Option<i64>,
    /// The surrogates of the base rows resolved so far. An addition with one
    /// of them is a replacement the base walk already applied.
    seen: HashSet<u32>,
}

impl DocOverlayView<'_> {
    /// What the transaction sees in place of base row `key`. Marks the row
    /// seen, so [`Self::for_each_addition`] skips it.
    pub(in crate::data::executor) fn resolve_base(
        &mut self,
        key: &StorageKey,
    ) -> crate::Result<DocBaseRow> {
        let surrogate = key.surrogate().as_u32();
        self.seen.insert(surrogate);
        Ok(
            match self.overlay.get(self.coll_key, surrogate)?.as_deref() {
                Some(Staged::Tombstone) => DocBaseRow::Hidden,
                Some(Staged::Put(staged)) => {
                    if self.excludes(surrogate)? {
                        DocBaseRow::Hidden
                    } else {
                        DocBaseRow::Staged(staged.clone())
                    }
                }
                None if self.base_visible => DocBaseRow::Base,
                None => DocBaseRow::Hidden,
            },
        )
    }

    /// Pass each staged put whose row no [`Self::resolve_base`] call named to
    /// `f(key, staged body)`, in overlay order. A staged put whose interval
    /// excludes the read's instant is left out. `f` answers whether to go on.
    pub(in crate::data::executor) fn for_each_addition<E, F>(&self, mut f: F) -> Result<(), E>
    where
        E: From<crate::Error>,
        F: FnMut(StorageKey, &[u8]) -> Result<bool, E>,
    {
        for item in self.overlay.iter_for_collection(self.coll_key) {
            let (surrogate, staged) = item?;
            if self.seen.contains(&surrogate) {
                continue;
            }
            let Staged::Put(body) = &*staged else {
                continue;
            };
            if self.excludes(surrogate)? {
                continue;
            }
            if !f(StorageKey::for_surrogate(Surrogate::new(surrogate)), body)? {
                return Ok(());
            }
        }
        Ok(())
    }

    /// True when the staged put of `surrogate` excludes the read's instant.
    fn excludes(&self, surrogate: u32) -> crate::Result<bool> {
        match self.valid_at_ms {
            None => Ok(false),
            Some(at_ms) => self
                .overlay
                .staged_put_excludes(self.coll_key, surrogate, at_ms),
        }
    }
}

impl CoreLoop {
    /// The staged document writes of `txn_id` for `coll_key`, judged at the
    /// valid-time instant `valid_at_ms`. `None` when the transaction staged
    /// nothing for the collection, so every base row stands and no row is
    /// added.
    pub(in crate::data::executor) fn doc_overlay_view<'a>(
        &'a self,
        txn_id: TxnId,
        coll_key: &'a (DatabaseId, TenantId, String),
        valid_at_ms: Option<i64>,
    ) -> Option<DocOverlayView<'a>> {
        // Read-your-own-writes refreshes the lease (see the reaper).
        self.touch_overlay(txn_id);
        let overlay = self.txn_overlays.get(&txn_id)?;
        if !overlay.stages_collection(coll_key) {
            return None;
        }
        Some(DocOverlayView {
            overlay,
            coll_key,
            base_visible: overlay.base_visible(coll_key),
            valid_at_ms,
            seen: HashSet::new(),
        })
    }
}

#[cfg(test)]
mod tests {
    use nodedb_physical::physical_plan::ValidTimeBounds;
    use nodedb_types::RowIdentity;

    use super::*;

    fn key() -> (DatabaseId, TenantId, String) {
        (DatabaseId::DEFAULT, TenantId::new(1), "docs".to_string())
    }

    fn sk(surrogate: u32) -> StorageKey {
        StorageKey::for_surrogate(Surrogate::new(surrogate))
    }

    fn view<'a>(
        overlay: &'a TxnOverlay,
        coll_key: &'a (DatabaseId, TenantId, String),
        valid_at_ms: Option<i64>,
    ) -> DocOverlayView<'a> {
        DocOverlayView {
            overlay,
            coll_key,
            base_visible: overlay.base_visible(coll_key),
            valid_at_ms,
            seen: HashSet::new(),
        }
    }

    fn additions(view: &DocOverlayView<'_>) -> Vec<(u32, Vec<u8>)> {
        let mut out = Vec::new();
        view.for_each_addition(|key, body| -> crate::Result<bool> {
            out.push((key.surrogate().as_u32(), body.to_vec()));
            Ok(true)
        })
        .expect("additions");
        out
    }

    /// A staged delete hides its base row, a staged put replaces it, an
    /// untouched row stands, and only unvisited staged puts are additions.
    #[test]
    fn base_rows_resolve_against_the_staged_writes() {
        let coll = key();
        let mut overlay = TxnOverlay::new();
        overlay
            .insert_put(coll.clone(), 1, &RowIdentity::from_user_key("a"), vec![1])
            .expect("stage");
        overlay
            .insert_tombstone(coll.clone(), 2, &RowIdentity::from_user_key("b"))
            .expect("stage");
        overlay
            .insert_put(coll.clone(), 4, &RowIdentity::from_user_key("d"), vec![4])
            .expect("stage");
        let mut view = view(&overlay, &coll, None);
        assert!(matches!(
            view.resolve_base(&sk(1)).expect("resolve"),
            DocBaseRow::Staged(body) if body == vec![1]
        ));
        assert!(matches!(
            view.resolve_base(&sk(2)).expect("resolve"),
            DocBaseRow::Hidden
        ));
        assert!(matches!(
            view.resolve_base(&sk(3)).expect("resolve"),
            DocBaseRow::Base
        ));
        assert_eq!(additions(&view), vec![(4, vec![4])]);
    }

    /// A staged put whose interval excludes the read's instant hides its
    /// base row and adds nothing.
    #[test]
    fn an_excluding_staged_put_hides_its_row() {
        let coll = key();
        let mut overlay = TxnOverlay::new();
        let early = ValidTimeBounds {
            from_ms: 0,
            until_ms: 10,
        };
        overlay
            .insert_put_valid(
                coll.clone(),
                1,
                &RowIdentity::from_user_key("a"),
                vec![1],
                early,
            )
            .expect("stage");
        overlay
            .insert_put_valid(
                coll.clone(),
                2,
                &RowIdentity::from_user_key("b"),
                vec![2],
                early,
            )
            .expect("stage");
        let mut late = view(&overlay, &coll, Some(20));
        assert!(matches!(
            late.resolve_base(&sk(1)).expect("resolve"),
            DocBaseRow::Hidden
        ));
        assert!(additions(&late).is_empty());
        let mut inside = view(&overlay, &coll, Some(5));
        assert!(matches!(
            inside.resolve_base(&sk(1)).expect("resolve"),
            DocBaseRow::Staged(_)
        ));
        assert_eq!(additions(&inside), vec![(2, vec![2])]);
    }

    /// A truncate hides every untouched base row.
    #[test]
    fn a_truncate_hides_untouched_base_rows() {
        let coll = key();
        let mut overlay = TxnOverlay::new();
        overlay.mark_truncated(coll.clone()).expect("truncate");
        let mut view = view(&overlay, &coll, None);
        assert!(matches!(
            view.resolve_base(&sk(9)).expect("resolve"),
            DocBaseRow::Hidden
        ));
    }
}
