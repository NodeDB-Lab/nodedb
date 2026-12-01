// SPDX-License-Identifier: BUSL-1.1

//! Deterministic lock-key coarsening for large Calvin transactions.
//!
//! Large bulk writes or multi-collection transactions can accumulate thousands
//! of per-row keys across `read_set` and `write_set`. Coarsening replaces
//! per-row sets for oversized collections with [`EngineKeySet::Collection`]
//! while preserving exact participant and write-vShard sets.

use std::collections::{BTreeMap, BTreeSet};

use nodedb_types::id::{CollectionKey, DatabaseId};

use crate::error::CalvinError;

use super::primitives::{EngineKeySet, SortedVec};
use super::read_write_set::ReadWriteSet;
use super::transaction::TxClass;

/// Per-collection and per-transaction caps for lock-key coarsening.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct CoarsenLimits {
    /// Maximum row keys a single collection may retain before coarsening.
    pub per_collection_max_keys: usize,
    /// Maximum estimated row-key bytes a single collection may retain before
    /// coarsening.
    pub per_collection_max_bytes: usize,
    /// Maximum total row keys across the transaction's read and write sets.
    pub txn_max_keys: usize,
    /// Maximum total estimated bytes across the transaction's read and write
    /// sets.
    pub txn_max_bytes: usize,
}

impl Default for CoarsenLimits {
    fn default() -> Self {
        Self {
            per_collection_max_keys: 512,
            per_collection_max_bytes: 32 * 1024,
            txn_max_keys: 4_096,
            txn_max_bytes: 256 * 1024,
        }
    }
}

impl ReadWriteSet {
    /// Total number of row-level lock keys across every key set.
    pub fn row_key_count(&self) -> usize {
        self.0
            .iter()
            .map(key_set_row_key_count)
            .fold(0usize, usize::saturating_add)
    }

    /// Estimated serialized byte size across every key set.
    pub fn estimated_bytes(&self) -> usize {
        self.0
            .iter()
            .map(EngineKeySet::serialized_size_hint)
            .fold(0usize, usize::saturating_add)
    }
}

fn key_set_row_key_count(set: &EngineKeySet) -> usize {
    match set {
        EngineKeySet::Document { surrogates, .. } | EngineKeySet::Vector { surrogates, .. } => {
            surrogates.len()
        }
        EngineKeySet::Kv { keys, .. } => keys.len(),
        EngineKeySet::Edge { edges, .. } => edges.len(),
        EngineKeySet::Unique { values, .. } => values.len(),
        EngineKeySet::Array { .. } | EngineKeySet::Collection { .. } => 0,
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord)]
enum Side {
    Write,
    Read,
}

#[derive(Default)]
struct CollectionGroup {
    sets: Vec<EngineKeySet>,
    empty_edges: Vec<EngineKeySet>,
    has_collection: bool,
    coarsened: bool,
    row_key_count: usize,
    row_key_bytes: usize,
}

struct SideState {
    kept_special: Vec<EngineKeySet>,
    groups: BTreeMap<String, CollectionGroup>,
    changed: bool,
}

impl SideState {
    fn from_sets(sets: &[EngineKeySet]) -> Self {
        let mut kept_special = Vec::new();
        let mut groups: BTreeMap<String, CollectionGroup> = BTreeMap::new();
        for ks in sets {
            if ks.collection().is_empty() || matches!(ks, EngineKeySet::Array { .. }) {
                kept_special.push(ks.clone());
                continue;
            }
            if matches!(ks, EngineKeySet::Edge { edges, .. } if edges.is_empty()) {
                groups
                    .entry(ks.collection().to_owned())
                    .or_default()
                    .empty_edges
                    .push(ks.clone());
                continue;
            }
            let group = groups.entry(ks.collection().to_owned()).or_default();
            if matches!(ks, EngineKeySet::Collection { .. }) {
                group.has_collection = true;
            }
            group.row_key_count = group
                .row_key_count
                .saturating_add(key_set_row_key_count(ks));
            group.row_key_bytes = group
                .row_key_bytes
                .saturating_add(ks.serialized_size_hint());
            group.sets.push(ks.clone());
        }
        Self {
            kept_special,
            groups,
            changed: false,
        }
    }

    fn apply_pass1(
        &mut self,
        database_id: DatabaseId,
        limits: CoarsenLimits,
    ) -> Result<(), CalvinError> {
        for (collection, group) in &mut self.groups {
            if group.sets.is_empty() {
                continue;
            }
            if group.has_collection {
                if group.sets.len() == 1 && group.empty_edges.is_empty() {
                    group.coarsened = true;
                } else if coarsen_group(collection, database_id, group)? {
                    self.changed = true;
                }
                continue;
            }
            if (group.row_key_count > limits.per_collection_max_keys
                || group.row_key_bytes > limits.per_collection_max_bytes)
                && coarsen_group(collection, database_id, group)?
            {
                self.changed = true;
            }
        }
        Ok(())
    }

    fn totals(&self) -> (usize, usize) {
        let special_keys = self
            .kept_special
            .iter()
            .map(key_set_row_key_count)
            .fold(0usize, usize::saturating_add);
        let special_bytes = self
            .kept_special
            .iter()
            .map(EngineKeySet::serialized_size_hint)
            .fold(0usize, usize::saturating_add);
        let group_keys = self
            .groups
            .values()
            .map(|g| g.row_key_count)
            .fold(0usize, usize::saturating_add);
        let group_bytes = self
            .groups
            .values()
            .map(|g| g.row_key_bytes)
            .fold(0usize, usize::saturating_add);
        (
            special_keys.saturating_add(group_keys),
            special_bytes.saturating_add(group_bytes),
        )
    }

    fn into_sorted_vec(self) -> Vec<EngineKeySet> {
        let mut out = self.kept_special;
        for group in self.groups.into_values() {
            out.extend(group.sets);
            out.extend(group.empty_edges);
        }
        out.sort_by(|a, b| sort_key(a).cmp(&sort_key(b)));
        out
    }
}

fn coarsen_group(
    collection: &str,
    database_id: DatabaseId,
    group: &mut CollectionGroup,
) -> Result<bool, CalvinError> {
    let mut has_collection_homed = false;
    let mut has_explicit = false;
    let mut explicit_vshards = BTreeSet::new();

    for ks in group.sets.iter().chain(group.empty_edges.iter()) {
        match ks {
            EngineKeySet::Document { .. }
            | EngineKeySet::Vector { .. }
            | EngineKeySet::Kv { .. }
            | EngineKeySet::Unique { .. } => {
                has_collection_homed = true;
            }
            EngineKeySet::Collection { vshards, .. } => {
                if vshards.is_empty() {
                    has_collection_homed = true;
                } else {
                    has_explicit = true;
                    explicit_vshards.extend(vshards.iter().copied());
                }
            }
            EngineKeySet::Edge { home_vshards, .. } => {
                has_explicit = true;
                explicit_vshards.extend(home_vshards.iter().copied());
            }
            EngineKeySet::Array { .. } => {}
        }
    }

    if has_explicit && explicit_vshards.is_empty() && !has_collection_homed {
        group.coarsened = true;
        return Ok(false);
    }

    let vshards = if !has_explicit {
        SortedVec::new(Vec::new())
    } else {
        if has_collection_homed {
            let coll_vshard = CollectionKey::from_qualified_str(database_id, collection)?
                .vshard()
                .as_u32();
            explicit_vshards.insert(coll_vshard);
        }
        SortedVec::new(explicit_vshards.into_iter().collect())
    };

    let replacement = EngineKeySet::Collection {
        collection: collection.to_owned(),
        vshards,
    };
    let new_bytes = replacement.serialized_size_hint();
    group.sets = vec![replacement];
    group.empty_edges.clear();
    group.has_collection = true;
    group.coarsened = true;
    group.row_key_count = 0;
    group.row_key_bytes = new_bytes;
    Ok(true)
}

fn sort_key(ks: &EngineKeySet) -> (&str, u8, &str) {
    let tag = match ks {
        EngineKeySet::Document { .. } => 0,
        EngineKeySet::Vector { .. } => 1,
        EngineKeySet::Kv { .. } => 2,
        EngineKeySet::Edge { .. } => 3,
        EngineKeySet::Array { .. } => 4,
        EngineKeySet::Collection { .. } => 5,
        EngineKeySet::Unique { .. } => 6,
    };
    let index = match ks {
        EngineKeySet::Unique { index, .. } => index.as_str(),
        EngineKeySet::Document { .. }
        | EngineKeySet::Vector { .. }
        | EngineKeySet::Kv { .. }
        | EngineKeySet::Edge { .. }
        | EngineKeySet::Array { .. }
        | EngineKeySet::Collection { .. } => "",
    };
    (ks.collection(), tag, index)
}

/// Coarsen oversized collections in `tx_class.write_set` and `tx_class.read_set`
/// into [`EngineKeySet::Collection`] entries.
///
/// Returns `Ok(true)` if either set changed, or `Ok(false)` if everything stayed
/// below `limits`. Re-derives `participating_vshards` and `write_vshards` when
/// modified and preserves both sets identically.
pub fn coarsen_tx_class(
    tx_class: &mut TxClass,
    limits: CoarsenLimits,
) -> Result<bool, CalvinError> {
    let database_id = tx_class.database_id;
    let mut write_state = SideState::from_sets(&tx_class.write_set.0);
    let mut read_state = SideState::from_sets(&tx_class.read_set.0);

    write_state.apply_pass1(database_id, limits)?;
    read_state.apply_pass1(database_id, limits)?;

    let (w_keys, w_bytes) = write_state.totals();
    let (r_keys, r_bytes) = read_state.totals();
    let mut total_keys = w_keys.saturating_add(r_keys);
    let mut total_bytes = w_bytes.saturating_add(r_bytes);

    while total_keys > limits.txn_max_keys || total_bytes > limits.txn_max_bytes {
        let best = [(Side::Write, &write_state), (Side::Read, &read_state)]
            .into_iter()
            .flat_map(|(side, state)| {
                state
                    .groups
                    .iter()
                    .filter(|(_, g)| {
                        !g.coarsened
                            && !g.sets.is_empty()
                            && (g.row_key_count > 0 || g.row_key_bytes > 0)
                    })
                    .map(move |(coll, g)| (g.row_key_count, g.row_key_bytes, coll.clone(), side))
            })
            .max();
        let Some((old_keys, old_bytes, coll, side)) = best else {
            break;
        };
        let state = match side {
            Side::Write => &mut write_state,
            Side::Read => &mut read_state,
        };
        let Some(group) = state.groups.get_mut(&coll) else {
            break;
        };
        if coarsen_group(&coll, database_id, group)? {
            state.changed = true;
            total_keys = total_keys.saturating_sub(old_keys);
            total_bytes = total_bytes
                .saturating_sub(old_bytes)
                .saturating_add(group.row_key_bytes);
        }
    }

    if !write_state.changed && !read_state.changed {
        return Ok(false);
    }

    #[cfg(debug_assertions)]
    let before_derived = if tx_class.participating_vshards().is_empty() {
        None
    } else {
        Some((
            tx_class.participating_vshards().to_vec(),
            tx_class.active_vshards().to_vec(),
        ))
    };

    let prev_write = if write_state.changed {
        Some(std::mem::replace(
            &mut tx_class.write_set.0,
            write_state.into_sorted_vec(),
        ))
    } else {
        None
    };
    let prev_read = if read_state.changed {
        Some(std::mem::replace(
            &mut tx_class.read_set.0,
            read_state.into_sorted_vec(),
        ))
    } else {
        None
    };

    if let Err(err) = tx_class.restore_derived() {
        if let Some(w) = prev_write {
            tx_class.write_set.0 = w;
        }
        if let Some(r) = prev_read {
            tx_class.read_set.0 = r;
        }
        return Err(err);
    }

    #[cfg(debug_assertions)]
    if let Some((participants, writes)) = before_derived {
        debug_assert_eq!(tx_class.participating_vshards(), participants.as_slice());
        debug_assert_eq!(tx_class.active_vshards(), writes.as_slice());
    }

    Ok(true)
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::calvin::types::{HomedPair, VersionedReadSet};
    use nodedb_types::TenantId;
    use nodedb_types::id::VShardId;

    fn distinct_collections(count: usize) -> Vec<(String, u32)> {
        let mut seen = BTreeSet::new();
        let mut out = Vec::new();
        for i in 0u32..4096 {
            let name = format!("col_{i:04}");
            let v = CollectionKey::from_bare(DatabaseId::DEFAULT, &name)
                .vshard()
                .as_u32();
            if seen.insert(v) {
                out.push((name, v));
                if out.len() == count {
                    return out;
                }
            }
        }
        panic!("expected {count} distinct-vshard collections");
    }

    fn doc_set(collection: &str, count: u32) -> EngineKeySet {
        EngineKeySet::Document {
            collection: collection.to_owned(),
            surrogates: SortedVec::new((1..=count).collect()),
        }
    }

    fn build_tx(read: Vec<EngineKeySet>, write: Vec<EngineKeySet>) -> TxClass {
        TxClass::new_single_vshard(
            ReadWriteSet::new(read),
            ReadWriteSet::new(write),
            vec![1],
            TenantId::new(1),
            None,
            VersionedReadSet::default(),
        )
        .expect("valid TxClass")
    }

    #[test]
    fn below_threshold_unchanged() {
        let cols = distinct_collections(2);
        let mut tx = build_tx(
            vec![doc_set(&cols[1].0, 4)],
            vec![doc_set(&cols[0].0, 512), doc_set(&cols[1].0, 10)],
        );
        let orig = tx.clone();
        assert!(!coarsen_tx_class(&mut tx, CoarsenLimits::default()).expect("coarsen"));
        assert_eq!(tx, orig);
    }

    #[test]
    fn per_collection_key_and_byte_cap_coarsen() {
        let cols = distinct_collections(3);
        let big_kv = EngineKeySet::Kv {
            collection: cols[1].0.clone(),
            keys: SortedVec::new((0u8..40).map(|i| vec![i; 1024]).collect()),
        };
        let mut tx = build_tx(
            Vec::new(),
            vec![doc_set(&cols[0].0, 513), big_kv, doc_set(&cols[2].0, 5)],
        );
        assert!(coarsen_tx_class(&mut tx, CoarsenLimits::default()).expect("coarsen"));
        assert_eq!(tx.write_set.0.len(), 3);
        assert!(matches!(
            &tx.write_set.0[0],
            EngineKeySet::Collection { collection, vshards }
                if collection == &cols[0].0 && vshards.is_empty()
        ));
        assert!(matches!(
            &tx.write_set.0[1],
            EngineKeySet::Collection { collection, vshards }
                if collection == &cols[1].0 && vshards.is_empty()
        ));
        assert!(matches!(
            &tx.write_set.0[2],
            EngineKeySet::Document { collection, surrogates }
                if collection == &cols[2].0 && surrogates.len() == 5
        ));
    }

    #[test]
    fn subsumption_by_existing_collection() {
        let cols = distinct_collections(3);
        let mut tx = build_tx(
            Vec::new(),
            vec![
                EngineKeySet::Collection {
                    collection: cols[0].0.clone(),
                    vshards: SortedVec::new(Vec::new()),
                },
                doc_set(&cols[0].0, 3),
                EngineKeySet::Unique {
                    collection: cols[0].0.clone(),
                    index: "idx".into(),
                    values: SortedVec::new(vec![b"a".to_vec()]),
                },
                EngineKeySet::Collection {
                    collection: cols[1].0.clone(),
                    vshards: SortedVec::new(vec![1]),
                },
                EngineKeySet::Collection {
                    collection: cols[1].0.clone(),
                    vshards: SortedVec::new(vec![2]),
                },
                doc_set(&cols[2].0, 2),
            ],
        );
        assert!(coarsen_tx_class(&mut tx, CoarsenLimits::default()).expect("coarsen"));
        assert_eq!(
            tx.write_set.0,
            vec![
                EngineKeySet::Collection {
                    collection: cols[0].0.clone(),
                    vshards: SortedVec::new(Vec::new()),
                },
                EngineKeySet::Collection {
                    collection: cols[1].0.clone(),
                    vshards: SortedVec::new(vec![1, 2]),
                },
                doc_set(&cols[2].0, 2),
            ]
        );

        let mut already_single = build_tx(
            Vec::new(),
            vec![EngineKeySet::Collection {
                collection: cols[0].0.clone(),
                vshards: SortedVec::new(Vec::new()),
            }],
        );
        assert!(!coarsen_tx_class(&mut already_single, CoarsenLimits::default()).expect("coarsen"));
    }

    #[test]
    fn mixed_edge_and_collection_vshard_preservation() {
        let db = DatabaseId::new(7);
        let qualified = nodedb_types::QualifiedCollection::new(db, "g").to_string();
        let coll_v = CollectionKey::from_qualified_str(db, &qualified)
            .expect("qualified")
            .vshard()
            .as_u32();
        let mut extra = Vec::new();
        for i in 0u32..512 {
            let v = VShardId::from_key(format!("node_{i}").as_bytes()).as_u32();
            if v != coll_v && !extra.contains(&v) {
                extra.push(v);
                if extra.len() == 2 {
                    break;
                }
            }
        }
        assert_eq!(extra.len(), 2);
        let (v1, v2) = (extra[0], extra[1]);

        let edges: Vec<HomedPair> = (0..300)
            .flat_map(|i| [HomedPair::on(v1, (i, i + 1)), HomedPair::on(v2, (i, i + 1))])
            .collect();
        let edge_only = EngineKeySet::Edge {
            collection: qualified.clone(),
            edges: SortedVec::new(edges.clone()),
            home_vshards: SortedVec::new(vec![v1, v2]),
        };

        let mut tx_edge = TxClass::new_in_database(
            ReadWriteSet::new(Vec::new()),
            ReadWriteSet::new(vec![edge_only.clone()]),
            vec![1],
            TenantId::new(1),
            db,
            None,
            VersionedReadSet::default(),
        )
        .expect("tx");
        assert!(coarsen_tx_class(&mut tx_edge, CoarsenLimits::default()).expect("coarsen"));
        let mut want_edge = vec![v1, v2];
        want_edge.sort_unstable();
        assert_eq!(
            tx_edge.write_set.0,
            vec![EngineKeySet::Collection {
                collection: qualified.clone(),
                vshards: SortedVec::new(want_edge),
            }]
        );

        let mut tx_mixed = TxClass::new_in_database(
            ReadWriteSet::new(Vec::new()),
            ReadWriteSet::new(vec![edge_only, doc_set(&qualified, 2)]),
            vec![1],
            TenantId::new(1),
            db,
            None,
            VersionedReadSet::default(),
        )
        .expect("tx");
        let before_p = tx_mixed.participating_vshards().to_vec();
        let before_w = tx_mixed.active_vshards().to_vec();
        assert!(coarsen_tx_class(&mut tx_mixed, CoarsenLimits::default()).expect("coarsen"));
        let mut want_mixed = vec![v1, v2, coll_v];
        want_mixed.sort_unstable();
        assert_eq!(
            tx_mixed.write_set.0,
            vec![EngineKeySet::Collection {
                collection: qualified,
                vshards: SortedVec::new(want_mixed),
            }]
        );
        assert_eq!(tx_mixed.participating_vshards(), before_p.as_slice());
        assert_eq!(tx_mixed.active_vshards(), before_w.as_slice());
    }

    #[test]
    fn cross_collection_budget_deterministic_tie_breaking() {
        let limits = CoarsenLimits {
            per_collection_max_keys: 100,
            per_collection_max_bytes: 10_000,
            txn_max_keys: 120,
            txn_max_bytes: 10_000,
        };
        let col_a = doc_set("a_col", 50); // 50 keys, 200 bytes
        let col_b = doc_set("b_col", 50); // 50 keys, 200 bytes (beats a_col on name)
        let col_c = EngineKeySet::Kv {
            collection: "c_col".into(),
            keys: SortedVec::new((0..50).map(|i| vec![i as u8; 10]).collect()),
        }; // 50 keys, 500 bytes (beats b_col on bytes)
        let col_d = doc_set("d_col", 60); // 60 keys, 240 bytes (beats all on count)

        let mut tx_fwd = build_tx(
            Vec::new(),
            vec![col_a.clone(), col_b.clone(), col_c.clone(), col_d.clone()],
        );
        let mut tx_rev = build_tx(Vec::new(), vec![col_d, col_c, col_b, col_a]);
        assert!(coarsen_tx_class(&mut tx_fwd, limits).expect("coarsen fwd"));
        assert!(coarsen_tx_class(&mut tx_rev, limits).expect("coarsen rev"));
        assert_eq!(tx_fwd.write_set.0, tx_rev.write_set.0);
        // d_col (60) + c_col (50, 500B) coarsen; a_col + b_col (100 <= 120) stay.
        assert!(matches!(
            &tx_fwd.write_set.0[0],
            EngineKeySet::Document { collection, .. } if collection == "a_col"
        ));
        assert!(matches!(
            &tx_fwd.write_set.0[1],
            EngineKeySet::Document { collection, .. } if collection == "b_col"
        ));
        assert!(matches!(
            &tx_fwd.write_set.0[2],
            EngineKeySet::Collection { collection, .. } if collection == "c_col"
        ));
        assert!(matches!(
            &tx_fwd.write_set.0[3],
            EngineKeySet::Collection { collection, .. } if collection == "d_col"
        ));

        // Exact tie on (count, bytes) picks lexicographically larger collection ("b_tie").
        let tie_limits = CoarsenLimits {
            txn_max_keys: 60,
            ..limits
        };
        let mut tx_tie = build_tx(Vec::new(), vec![doc_set("a_tie", 50), doc_set("b_tie", 50)]);
        assert!(coarsen_tx_class(&mut tx_tie, tie_limits).expect("coarsen tie"));
        assert!(matches!(
            &tx_tie.write_set.0[0],
            EngineKeySet::Document { collection, .. } if collection == "a_tie"
        ));
        assert!(matches!(
            &tx_tie.write_set.0[1],
            EngineKeySet::Collection { collection, .. } if collection == "b_tie"
        ));

        // Cross-collection byte budget triggers Pass 2 even when key count fits.
        let byte_limits = CoarsenLimits {
            per_collection_max_keys: 100,
            per_collection_max_bytes: 1_000,
            txn_max_keys: 1_000,
            txn_max_bytes: 450,
        };
        let mut tx_bytes = build_tx(
            Vec::new(),
            vec![
                doc_set("x_col", 50), // 200 bytes
                doc_set("y_col", 80), // 320 bytes -> 520 > 450, coarsens y_col first
            ],
        );
        assert!(coarsen_tx_class(&mut tx_bytes, byte_limits).expect("coarsen bytes"));
        assert!(matches!(
            &tx_bytes.write_set.0[0],
            EngineKeySet::Document { collection, .. } if collection == "x_col"
        ));
        assert!(matches!(
            &tx_bytes.write_set.0[1],
            EngineKeySet::Collection { collection, .. } if collection == "y_col"
        ));
    }

    #[test]
    fn array_empty_edge_and_participant_invariance() {
        let cols = distinct_collections(3);
        let arr = EngineKeySet::Array {
            collection: cols[0].0.clone(),
            vshards: SortedVec::new(vec![1, 2, 3]),
        };
        let empty_coll_edge = EngineKeySet::Edge {
            collection: String::new(),
            edges: SortedVec::new(Vec::new()),
            home_vshards: SortedVec::new(vec![4]),
        };
        let empty_edges_alone = EngineKeySet::Edge {
            collection: cols[1].0.clone(),
            edges: SortedVec::new(Vec::new()),
            home_vshards: SortedVec::new(vec![5]),
        };
        let empty_edges_merged = EngineKeySet::Edge {
            collection: cols[2].0.clone(),
            edges: SortedVec::new(Vec::new()),
            home_vshards: SortedVec::new(vec![6]),
        };
        let mut tx = build_tx(
            vec![empty_coll_edge.clone(), doc_set(&cols[2].0, 600)],
            vec![
                arr.clone(),
                empty_edges_alone.clone(),
                empty_edges_merged,
                doc_set(&cols[2].0, 600),
            ],
        );
        let before_p = tx.participating_vshards().to_vec();
        let before_w = tx.active_vshards().to_vec();
        let low = CoarsenLimits {
            per_collection_max_keys: 2,
            per_collection_max_bytes: 8,
            txn_max_keys: 2,
            txn_max_bytes: 8,
        };
        assert!(coarsen_tx_class(&mut tx, low).expect("coarsen"));
        assert_eq!(tx.participating_vshards(), before_p.as_slice());
        assert_eq!(tx.active_vshards(), before_w.as_slice());
        assert!(tx.read_set.0.contains(&empty_coll_edge));
        assert!(tx.write_set.0.contains(&arr));
        assert!(tx.write_set.0.contains(&empty_edges_alone));
        let merged = tx
            .write_set
            .0
            .iter()
            .find(|ks| ks.collection() == cols[2].0)
            .expect("merged collection");
        assert!(matches!(
            merged,
            EngineKeySet::Collection { vshards, .. }
                if vshards.as_slice().contains(&6) && vshards.as_slice().contains(&cols[2].1)
        ));
    }
}
