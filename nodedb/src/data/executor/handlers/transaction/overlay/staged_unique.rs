// SPDX-License-Identifier: BUSL-1.1

//! In-memory incremental UNIQUE claim cache inside a [`super::staged::CollectionOverlay`].
//!
//! Avoids O(N^2) full-overlay document decodes during multi-row transactions:
//! the cache builds lazily on the first staged UNIQUE check for a collection
//! and refreshes only surrogates touched since the previous check.

use std::collections::{HashMap, HashSet};

use smallvec::SmallVec;

/// Per-collection cache of UNIQUE index claims currently held by staged rows.
#[derive(Debug, Default)]
pub(in crate::data::executor) struct StagedUniqueCache {
    /// Signature of the judged UNIQUE paths this cache represents.
    pub paths_key: Vec<String>,
    /// `(index_name, encoded_value) -> surrogates currently claiming it`.
    pub claims: HashMap<(String, String), SmallVec<[u32; 1]>>,
    /// Reverse map `surrogate -> Vec<(index_name, encoded_value)>` for O(1) eviction.
    pub by_surrogate: HashMap<u32, Vec<(String, String)>>,
    /// Every surrogate that currently has any staged mutation (`Put` or `Tombstone`),
    /// so committed base owners rewritten or deleted in this txn are ignored in O(1).
    pub staged_surrogates: HashSet<u32>,
    /// Surrogates touched by staged writes or savepoint undo since the last sync.
    pub dirty: HashSet<u32>,
}

impl StagedUniqueCache {
    pub(in crate::data::executor) fn new(paths_key: Vec<String>) -> Self {
        Self {
            paths_key,
            claims: HashMap::new(),
            by_surrogate: HashMap::new(),
            staged_surrogates: HashSet::new(),
            dirty: HashSet::new(),
        }
    }

    /// Remove every claim previously recorded for `surrogate`.
    pub(in crate::data::executor) fn evict(&mut self, surrogate: u32) {
        let Some(entries) = self.by_surrogate.remove(&surrogate) else {
            return;
        };
        for key in entries {
            let remove_key = if let Some(holders) = self.claims.get_mut(&key) {
                holders.retain(|h| *h != surrogate);
                holders.is_empty()
            } else {
                false
            };
            if remove_key {
                self.claims.remove(&key);
            }
        }
    }

    /// Record `entries` as the exact UNIQUE claims held by `surrogate`.
    pub(in crate::data::executor) fn insert(
        &mut self,
        surrogate: u32,
        entries: Vec<(String, String)>,
    ) {
        self.evict(surrogate);
        self.staged_surrogates.insert(surrogate);
        if entries.is_empty() {
            return;
        }
        for key in &entries {
            let holders = self.claims.entry(key.clone()).or_default();
            if !holders.contains(&surrogate) {
                holders.push(surrogate);
            }
        }
        self.by_surrogate.insert(surrogate, entries);
    }

    /// Check whether any surrogate not in `excluded` currently holds `(index_name, needle)`.
    pub(in crate::data::executor) fn has_foreign_holder(
        &self,
        index_name: &str,
        needle: &str,
        excluded: &HashSet<u32>,
    ) -> bool {
        self.claims
            .get(&(index_name.to_owned(), needle.to_owned()))
            .is_some_and(|holders| holders.iter().any(|h| !excluded.contains(h)))
    }
}
