// SPDX-License-Identifier: BUSL-1.1

//! The valid interval of each staged document put.
//!
//! A staged put records its interval in `valid_by_surrogate` at the journal
//! position of its body, so a savepoint rollback rewinds both as one. A
//! later statement of the transaction resolves its own valid-time change
//! over the staged interval. COMMIT resolve stamps the redo version with it.

use std::borrow::Cow;

use nodedb_physical::physical_plan::ValidTimeBounds;
use nodedb_types::RowIdentity;

use super::staged::{CollKey, Staged, TxnOverlay};
use crate::data::executor::handlers::spill::tiered::SpillWeight;

impl SpillWeight for ValidTimeBounds {
    fn spill_weight(&self) -> usize {
        std::mem::size_of::<ValidTimeBounds>()
    }
}

/// What the overlay holds for one row's valid interval.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum StagedValidity {
    /// A staged put with its interval.
    Interval(ValidTimeBounds),
    /// A staged delete, or a base row a staged TRUNCATE hides. The row has
    /// no current version, so a write to it starts from all time.
    Deleted,
    /// Nothing staged for the row's interval. The committed version holds
    /// it.
    Unstaged,
}

impl TxnOverlay {
    /// Stage a document put for `surrogate` with the valid interval `valid`.
    /// The body and the interval take one journal position.
    pub fn insert_put_valid(
        &mut self,
        coll_key: CollKey,
        surrogate: u32,
        doc_id: &RowIdentity,
        body: Vec<u8>,
        valid: ValidTimeBounds,
    ) -> crate::Result<()> {
        let seq = self.record_undo(&coll_key, surrogate, doc_id)?;
        let overlay = self.collections.entry(coll_key).or_default();
        overlay
            .by_surrogate
            .insert(surrogate, Staged::Put(body), seq);
        overlay.valid_by_surrogate.insert(surrogate, valid, seq);
        overlay
            .doc_id_to_surrogate
            .insert(doc_id.clone(), surrogate, seq);
        self.spill_past_threshold()
    }

    /// The valid interval the overlay holds for `surrogate`. A staged delete
    /// wins over any interval an earlier put recorded.
    pub fn staged_validity(
        &self,
        coll_key: &CollKey,
        surrogate: u32,
    ) -> crate::Result<StagedValidity> {
        self.guard()?;
        let Some(overlay) = self.collections.get(coll_key) else {
            return Ok(self.unstaged_validity(coll_key));
        };
        let reader = self.space.reader();
        match overlay.by_surrogate.get(&surrogate, reader)?.as_deref() {
            Some(Staged::Tombstone) => Ok(StagedValidity::Deleted),
            Some(Staged::Put(_)) => Ok(
                match overlay
                    .valid_by_surrogate
                    .get(&surrogate, reader)?
                    .map(Cow::into_owned)
                {
                    Some(valid) => StagedValidity::Interval(valid),
                    None => StagedValidity::Unstaged,
                },
            ),
            None => Ok(self.unstaged_validity(coll_key)),
        }
    }

    /// True when `surrogate` holds a staged put whose interval excludes the
    /// valid-time instant `at_ms`.
    ///
    /// A valid-time read walks back past such a version to the newest older
    /// one whose interval holds the instant. The read then sees the committed
    /// row, as it does after COMMIT.
    pub fn staged_put_excludes(
        &self,
        coll_key: &CollKey,
        surrogate: u32,
        at_ms: i64,
    ) -> crate::Result<bool> {
        Ok(matches!(
            self.staged_validity(coll_key, surrogate)?,
            StagedValidity::Interval(valid) if !valid.holds(at_ms)
        ))
    }

    /// The surrogates of `coll_key` whose staged put excludes `at_ms`.
    pub fn staged_puts_excluding(
        &self,
        coll_key: &CollKey,
        at_ms: i64,
    ) -> crate::Result<std::collections::HashSet<u32>> {
        let mut excluded = std::collections::HashSet::new();
        for item in self.iter_for_collection(coll_key) {
            let (surrogate, staged) = item?;
            if matches!(staged.as_ref(), Staged::Put(_))
                && self.staged_put_excludes(coll_key, surrogate, at_ms)?
            {
                excluded.insert(surrogate);
            }
        }
        Ok(excluded)
    }

    /// The validity of a row the overlay stages nothing for: hidden when the
    /// transaction truncated its collection.
    fn unstaged_validity(&self, coll_key: &CollKey) -> StagedValidity {
        if self.is_truncated(coll_key) {
            StagedValidity::Deleted
        } else {
            StagedValidity::Unstaged
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::types::{DatabaseId, TenantId};

    fn key() -> CollKey {
        (DatabaseId::DEFAULT, TenantId::new(1), "docs".to_string())
    }

    fn id() -> RowIdentity {
        RowIdentity::from_user_key("r1")
    }

    fn bounds(from_ms: i64, until_ms: i64) -> ValidTimeBounds {
        ValidTimeBounds::new(from_ms, until_ms).expect("interval")
    }

    #[test]
    fn a_staged_put_holds_its_interval_until_a_delete() {
        let mut overlay = TxnOverlay::new();
        assert_eq!(
            overlay.staged_validity(&key(), 1).expect("read"),
            StagedValidity::Unstaged
        );
        overlay
            .insert_put_valid(key(), 1, &id(), vec![0x80], bounds(10, 20))
            .expect("stage");
        assert_eq!(
            overlay.staged_validity(&key(), 1).expect("read"),
            StagedValidity::Interval(bounds(10, 20))
        );
        overlay.insert_tombstone(key(), 1, &id()).expect("delete");
        assert_eq!(
            overlay.staged_validity(&key(), 1).expect("read"),
            StagedValidity::Deleted
        );
    }

    #[test]
    fn a_savepoint_rollback_restores_the_earlier_interval() {
        let mut overlay = TxnOverlay::new();
        overlay
            .insert_put_valid(key(), 1, &id(), vec![0x80], bounds(10, 20))
            .expect("stage");
        let marker = overlay.journal_len();
        overlay
            .insert_put_valid(key(), 1, &id(), vec![0x80], bounds(10, 15))
            .expect("restage");
        overlay.rollback_to(marker).expect("rollback");
        assert_eq!(
            overlay.staged_validity(&key(), 1).expect("read"),
            StagedValidity::Interval(bounds(10, 20))
        );
    }
}
