// SPDX-License-Identifier: Apache-2.0

//! Versioned writes and reads at a system-time cut (see `history`).

use nodedb_types::BoundingBox;

use super::history::{CutCandidate, EndedEntry, HistoryRows, UNVERSIONED};
use super::node::{EntryId, RTreeEntry};
use super::tree::RTree;

impl RTree {
    /// Insert `entry`, live from ordinal `sys_from`. [`UNVERSIONED`] makes
    /// the entry visible at every cut.
    pub fn insert_at(&mut self, entry: RTreeEntry, sys_from: i64) {
        self.history.record_live(entry.id, sys_from);
        self.insert(entry);
    }

    /// The live entry `id`. A linear walk of the tree.
    pub fn get(&self, id: EntryId) -> Option<&RTreeEntry> {
        self.entries().into_iter().find(|e| e.id == id)
    }

    /// The ordinal live entry `id` starts at. [`UNVERSIONED`] when the entry
    /// is visible at every cut, or when no live entry has the id.
    pub fn live_start(&self, id: EntryId) -> i64 {
        self.history.live_start(id)
    }

    /// Remove live entry `id`, which indexes row `document_id`, and keep it
    /// as history ended at `sys_to`. Returns the removed bbox, `None` when
    /// no live entry has the id.
    ///
    /// An end at [`UNVERSIONED`] keeps no history. An end at the entry's own
    /// start keeps none either: the write that indexed the entry replaced it
    /// at the same ordinal, or a WAL replay re-applies that write.
    pub fn end_at(&mut self, id: EntryId, document_id: &str, sys_to: i64) -> Option<BoundingBox> {
        let bbox = self.get(id)?.bbox;
        let sys_from = self.history.take_live(id);
        self.delete(id);
        if sys_to != UNVERSIONED && sys_from < sys_to {
            let mut history = std::mem::take(&mut self.history);
            history.push_ended(
                self,
                EndedEntry {
                    entry_id: id,
                    document_id: document_id.to_string(),
                    bbox,
                    sys_from,
                    sys_to,
                },
            );
            self.history = history;
        }
        Some(bbox)
    }

    /// Remove live entry `id` with its start: the reversal of an insert.
    /// Returns whether the entry was live.
    pub fn forget(&mut self, id: EntryId) -> bool {
        self.history.take_live(id);
        self.delete(id)
    }

    /// Put entry `id` back live from `sys_from` with `bbox`: the reversal of
    /// an [`Self::end_at`] at `sys_to`. When that end kept no history, every
    /// ended entry stays.
    pub fn reverse_end(&mut self, id: EntryId, bbox: BoundingBox, sys_from: i64, sys_to: i64) {
        if sys_to != UNVERSIONED && sys_from < sys_to {
            self.history.take_ended(id, sys_to);
        }
        self.insert_at(RTreeEntry { id, bbox }, sys_from);
    }

    /// The newest ordinal at which an entry `id` with `bbox` ended, `None`
    /// when the history keeps no such end.
    pub fn newest_end(&self, id: EntryId, bbox: &BoundingBox) -> Option<i64> {
        self.history.newest_end(id, bbox)
    }

    /// The candidates a read at ordinal `at` sees whose bbox meets `query`:
    /// the live entries inserted at or below `at`, then the ended entries
    /// whose interval holds `at`.
    pub fn search_at(&self, query: &BoundingBox, at: i64) -> Vec<CutCandidate<'_>> {
        let mut out: Vec<CutCandidate<'_>> = self
            .search(query)
            .into_iter()
            .filter(|e| self.history.live_visible_at(e.id, at))
            .map(|e| CutCandidate::Live(e.id))
            .collect();
        out.extend(
            self.history
                .ended_at(query, at)
                .into_iter()
                .map(CutCandidate::Ended),
        );
        out
    }

    /// Drop every ended entry no cut at or above `horizon` reads: the
    /// entries ended at or below `horizon`. The entry of each row visible at
    /// the horizon stays. Returns the number of ended entries dropped.
    pub fn purge_versions_below(&mut self, horizon: i64) -> usize {
        self.history.purge_below(horizon)
    }

    /// The number of ended entries the history holds.
    pub fn ended_len(&self) -> usize {
        self.history.ended_len()
    }

    /// Drop the whole history.
    pub fn clear_history(&mut self) {
        self.history.clear();
    }

    /// The history as a checkpoint carries it.
    pub fn history_rows(&self) -> HistoryRows {
        self.history.rows()
    }

    /// Keep one ended `entry` as history. The live entries and the other
    /// ended entries stay. The entry is in the tree's SRID, so it fixes that
    /// SRID as a live entry does.
    pub fn push_ended(&mut self, entry: EndedEntry) {
        self.srid_fixed = true;
        let mut history = std::mem::take(&mut self.history);
        history.push_ended(self, entry);
        self.history = history;
    }

    /// Drop the ended entry `id` that ended at `sys_to`: the reversal of
    /// [`Self::push_ended`]. The live entries stay. Returns whether the
    /// history held it.
    pub fn forget_ended(&mut self, id: EntryId, sys_to: i64) -> bool {
        self.history.take_ended(id, sys_to).is_some()
    }

    /// Install `rows` as the history of a tree restored from a checkpoint.
    pub fn restore_history(&mut self, rows: HistoryRows) {
        // An ended entry is in the tree's SRID.
        if !rows.ended.is_empty() {
            self.srid_fixed = true;
        }
        self.history.clear();
        for start in rows.live {
            self.history.record_live(start.entry_id, start.sys_from);
        }
        let mut history = std::mem::take(&mut self.history);
        for entry in rows.ended {
            history.push_ended(self, entry);
        }
        self.history = history;
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::rtree::TreeSrid;
    use crate::test_support::test_memory;

    fn point(x: f64) -> BoundingBox {
        BoundingBox::from_point(x, 0.0)
    }

    fn everywhere() -> BoundingBox {
        BoundingBox::new(-180.0, -90.0, 180.0, 90.0)
    }

    /// The row ids a read at `at` sees, sorted.
    fn rows_at(tree: &RTree, at: i64) -> Vec<String> {
        let mut rows: Vec<String> = tree
            .search_at(&everywhere(), at)
            .into_iter()
            .map(|c| match c {
                CutCandidate::Live(id) => format!("live:{id}"),
                CutCandidate::Ended(e) => format!("ended:{}@{}", e.entry_id, e.sys_from),
            })
            .collect();
        rows.sort();
        rows
    }

    /// Insert at 10, move at 20, delete at 30, re-insert at 40: each cut
    /// sees the entry visible there, and the current search the live one.
    #[test]
    fn each_cut_sees_the_entry_visible_there() {
        let mut tree = RTree::new(test_memory(), TreeSrid::WGS84);
        tree.insert_at(
            RTreeEntry {
                id: 1,
                bbox: point(1.0),
            },
            10,
        );
        assert_eq!(tree.end_at(1, "d1", 20), Some(point(1.0)));
        tree.insert_at(
            RTreeEntry {
                id: 1,
                bbox: point(2.0),
            },
            20,
        );
        tree.end_at(1, "d1", 30);
        tree.insert_at(
            RTreeEntry {
                id: 1,
                bbox: point(3.0),
            },
            40,
        );

        assert!(rows_at(&tree, 5).is_empty());
        assert_eq!(rows_at(&tree, 15), vec!["ended:1@10"]);
        assert_eq!(rows_at(&tree, 25), vec!["ended:1@20"]);
        assert!(rows_at(&tree, 35).is_empty(), "deleted at 30");
        assert_eq!(rows_at(&tree, 45), vec!["live:1"]);
        assert_eq!(tree.search(&everywhere()).len(), 1);

        let at15 = tree.search_at(&point(1.0), 15);
        assert!(matches!(at15.as_slice(), [CutCandidate::Ended(e)] if e.document_id == "d1"));
        assert!(tree.search_at(&point(2.0), 15).is_empty(), "bbox prunes");
    }

    #[test]
    fn an_end_at_the_entry_start_keeps_no_history() {
        let mut tree = RTree::new(test_memory(), TreeSrid::WGS84);
        tree.insert_at(
            RTreeEntry {
                id: 1,
                bbox: point(1.0),
            },
            10,
        );
        tree.end_at(1, "d1", 10);
        tree.insert_at(
            RTreeEntry {
                id: 2,
                bbox: point(2.0),
            },
            10,
        );
        tree.end_at(2, "d2", UNVERSIONED);
        assert_eq!(tree.ended_len(), 0);
    }

    #[test]
    fn undo_restores_the_entry_and_its_start() {
        let mut tree = RTree::new(test_memory(), TreeSrid::WGS84);
        tree.insert_at(
            RTreeEntry {
                id: 1,
                bbox: point(1.0),
            },
            10,
        );
        tree.end_at(1, "d1", 20);
        tree.insert_at(
            RTreeEntry {
                id: 1,
                bbox: point(2.0),
            },
            20,
        );
        // Roll the update back: forget the new entry, restore the old one.
        assert!(tree.forget(1));
        tree.reverse_end(1, point(1.0), 10, 20);
        assert_eq!(tree.ended_len(), 0);
        assert!(rows_at(&tree, 5).is_empty());
        assert_eq!(rows_at(&tree, 25), vec!["live:1"]);
    }

    /// An end at the entry's own start keeps no history, so its reversal
    /// leaves the older entry that ended at that ordinal in place.
    #[test]
    fn reversing_an_end_at_the_start_keeps_the_older_entry() {
        let mut tree = RTree::new(test_memory(), TreeSrid::WGS84);
        let entry = |x: f64| RTreeEntry {
            id: 1,
            bbox: point(x),
        };
        tree.insert_at(entry(1.0), 1);
        tree.end_at(1, "d1", 5);
        tree.insert_at(entry(2.0), 5);
        let before = tree.history_rows();

        assert_eq!(tree.live_start(1), 5);
        tree.end_at(1, "d1", 5);
        tree.reverse_end(1, point(2.0), 5, 5);

        assert_eq!(tree.history_rows(), before);
        assert_eq!(rows_at(&tree, 3), vec!["ended:1@1"]);
        assert_eq!(rows_at(&tree, 7), vec!["live:1"]);
    }

    #[test]
    fn entries_ending_at_one_ordinal_leave_last_kept_first() {
        let mut tree = RTree::new(test_memory(), TreeSrid::WGS84);
        for sys_from in [5, 10] {
            tree.push_ended(EndedEntry {
                entry_id: 1,
                document_id: "d1".to_string(),
                bbox: point(1.0),
                sys_from,
                sys_to: 20,
            });
        }
        assert!(tree.forget_ended(1, 20));
        assert_eq!(rows_at(&tree, 15), vec!["ended:1@5"]);
        assert!(tree.forget_ended(1, 20));
        assert_eq!(tree.ended_len(), 0);
        assert!(!tree.forget_ended(1, 20));
    }

    /// An ended entry fixes the SRID of a tree with no live entry. The SRID
    /// is free again only once the entry left the history.
    #[test]
    fn an_ended_entry_alone_fixes_the_srid() {
        let mut tree = RTree::new(test_memory(), TreeSrid::WGS84);
        let utm = crate::test_support::utm48n();
        tree.push_ended(EndedEntry {
            entry_id: 1,
            document_id: "d1".to_string(),
            bbox: point(1.0),
            sys_from: 10,
            sys_to: 20,
        });
        assert!(tree.srid_fixed());
        assert!(tree.bind_srid(utm).is_err());
        tree.release_srid();
        assert!(tree.srid_fixed(), "the ended entry holds it");
        assert!(tree.forget_ended(1, 20));
        tree.release_srid();
        assert!(tree.accepts_srid(utm.srid));
    }

    #[test]
    fn a_purge_drops_ended_entries_below_the_horizon() {
        let mut tree = RTree::new(test_memory(), TreeSrid::WGS84);
        tree.insert_at(
            RTreeEntry {
                id: 1,
                bbox: point(1.0),
            },
            10,
        );
        tree.end_at(1, "d1", 20);
        tree.insert_at(
            RTreeEntry {
                id: 1,
                bbox: point(2.0),
            },
            20,
        );
        tree.end_at(1, "d1", 30);
        assert_eq!(tree.purge_versions_below(20), 1);
        assert_eq!(rows_at(&tree, 25), vec!["ended:1@20"]);
        assert_eq!(tree.purge_versions_below(30), 1);
        assert_eq!(tree.ended_len(), 0);
    }

    #[test]
    fn history_rows_round_trip() {
        let mut tree = RTree::new(test_memory(), TreeSrid::WGS84);
        tree.insert_at(
            RTreeEntry {
                id: 1,
                bbox: point(1.0),
            },
            10,
        );
        tree.end_at(1, "d1", 20);
        tree.insert_at(
            RTreeEntry {
                id: 1,
                bbox: point(2.0),
            },
            20,
        );
        let rows = tree.history_rows();

        let mut restored = RTree::new(test_memory(), TreeSrid::WGS84);
        restored.insert(RTreeEntry {
            id: 1,
            bbox: point(2.0),
        });
        restored.restore_history(rows.clone());
        assert_eq!(restored.history_rows(), rows);
        assert_eq!(rows_at(&restored, 15), vec!["ended:1@10"]);
        assert_eq!(rows_at(&restored, 25), vec!["live:1"]);
    }

    /// A tree keeps its SRID while its live entries are gone, and after a
    /// purge removed the history too.
    #[test]
    fn a_purge_never_frees_the_tree_srid() {
        let mut tree = RTree::new(test_memory(), TreeSrid::WGS84);
        tree.insert_at(
            RTreeEntry {
                id: 1,
                bbox: point(1.0),
            },
            10,
        );
        tree.end_at(1, "d1", 20);
        assert!(tree.is_empty());
        let utm = crate::test_support::utm48n();
        assert!(!tree.accepts_srid(utm.srid));
        assert!(tree.bind_srid(utm).is_err());
        tree.purge_versions_below(20);
        assert_eq!(tree.ended_len(), 0);
        assert!(!tree.accepts_srid(utm.srid));
        assert!(tree.bind_srid(utm).is_err());
    }

    /// A forgotten or deleted entry leaves no history, and the tree keeps
    /// its SRID all the same.
    #[test]
    fn the_srid_stays_after_every_entry_is_deleted() {
        let mut tree = RTree::new(test_memory(), TreeSrid::WGS84);
        assert!(!tree.srid_fixed());
        tree.insert(RTreeEntry {
            id: 1,
            bbox: point(1.0),
        });
        assert!(tree.delete(1));
        let utm = crate::test_support::utm48n();
        assert!(tree.srid_fixed());
        assert!(tree.bind_srid(utm).is_err());
        assert!(!tree.emptied().accepts_srid(utm.srid));
    }

    #[test]
    fn a_release_frees_only_a_tree_that_holds_nothing() {
        let mut tree = RTree::new(test_memory(), TreeSrid::WGS84);
        tree.insert(RTreeEntry {
            id: 1,
            bbox: point(1.0),
        });
        let utm = crate::test_support::utm48n();
        tree.release_srid();
        assert!(!tree.accepts_srid(utm.srid), "a live entry holds it");
        assert!(tree.forget(1));
        tree.release_srid();
        assert_eq!(tree.bind_srid(utm), Ok(()));
        assert_eq!(tree.tree_srid(), utm);
    }

    /// History raises the resident bytes, and a purge lowers them again.
    #[test]
    fn resident_bytes_follow_the_history() {
        let mut tree = RTree::new(test_memory(), TreeSrid::WGS84);
        tree.insert_at(
            RTreeEntry {
                id: 1,
                bbox: point(0.0),
            },
            1,
        );
        let live_only = tree.resident_bytes();
        for at in 2..50 {
            tree.end_at(1, "d1", at);
            tree.insert_at(
                RTreeEntry {
                    id: 1,
                    bbox: point(at as f64),
                },
                at,
            );
        }
        let with_history = tree.resident_bytes();
        assert!(with_history > live_only);
        assert_eq!(tree.purge_versions_below(50), 48);
        assert!(tree.resident_bytes() < with_history);
    }
}
