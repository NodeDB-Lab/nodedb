// SPDX-License-Identifier: BUSL-1.1

//! Partition folding: the only path rows take into an aggregate.
//!
//! Every aggregate records the root-source partitions it has folded, by
//! directory name. Folding partition P computes the raw tier's delta from
//! P's rows and rolls it down the chain tier by tier. A tier that lacks P
//! and is in scope merges its delta and records P. A tier that already
//! holds P, or is out of scope, only passes its delta on. Each tier is
//! therefore exact on its own, whatever its upstream holds.
//!
//! When a tier folds depends on its refresh policy:
//!
//! - `OnFlush`, `OnSeal`: at the partition's flush. A partition seals at
//!   its flush. The maintenance tick folds what a flush could not (the tier
//!   was unloaded, or created after the partition).
//! - `Periodic(ms)`, `Manual`: only the partitions a refresh cut names
//!   (`cut.rs`), on the maintenance tick. A `Periodic` tier takes a cut
//!   every `ms`, a `Manual` tier on `REFRESH CONTINUOUS AGGREGATE`. Every
//!   replica applies the same cuts in log order, so every replica serves
//!   the same refresh point.
//!
//! Retention folds a partition into every tier before it removes the
//! partition, whatever the policy, so no aggregate loses rows to raw
//! retention. A cut tier parks the rows of a partition no cut named yet.
//!
//! A read of an `OnFlush` / `OnSeal` aggregate first completes its
//! backfill. A read of a `Periodic` or `Manual` aggregate serves its last
//! completed cut, as a PostgreSQL materialized view serves its last
//! refresh.

use std::collections::{HashMap, HashSet};

use nodedb_types::{CollectionKey, DatabaseId, QualifiedCollection};

use super::cut::folds_at_cuts;
use super::manager::{AggKey, ContinuousAggregateManager};
use super::partial::ColumnLayout;
use super::refresh::{self, Buckets, RefreshSource};
use super::rollup;
use crate::engine::timeseries::columnar_memtable::ColumnarDrainResult;

/// The partition a fold reads, and the root its aggregates hang from.
#[derive(Debug, Clone, Copy)]
pub struct FoldTarget<'a> {
    pub database_id: u64,
    pub tenant_id: u64,
    /// Root raw source collection.
    pub root: &'a str,
    /// Partition directory name.
    pub partition: &'a str,
}

/// Which tiers a fold merges into. Every scope takes only loaded,
/// non-stale tiers that lack the partition.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum FoldScope {
    /// Tiers that fold at flush: `OnFlush` and `OnSeal`.
    AtFlush,
    /// The flush tiers, and every tier whose pending cut names the
    /// partition.
    Tick,
    /// A partition retention is about to remove: every tier. A cut tier
    /// whose pending cut does not name it parks its rows for the next cut.
    Expiring,
}

/// The storage name of `source`, a catalog name. The Data Plane files a
/// collection of a named database under its qualified name, and a root takes
/// that name wherever per-root state and partitions meet.
pub(super) fn storage_root(database_id: u64, source: &str) -> String {
    QualifiedCollection::new(DatabaseId::new(database_id), source)
        .as_str()
        .to_string()
}

/// The catalog name a definition's `source` holds, from a root's storage name.
pub(super) fn source_name(database_id: u64, root: &str) -> &str {
    CollectionKey::from_qualified_str(DatabaseId::new(database_id), root)
        .map_or(root, |key| key.name())
}

/// What one tier does with a partition's delta.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum Take {
    Merge,
    Park,
    Pass,
}

impl ContinuousAggregateManager {
    /// Root raw source of `name`, under the storage name the Data Plane files
    /// its partitions by: the first source in its chain that is not itself a
    /// registered aggregate. `None` when `name` is not registered or its chain
    /// loops.
    pub fn root_of(&self, database_id: u64, tenant_id: u64, name: &str) -> Option<String> {
        let mut current = name.to_string();
        let mut seen = HashSet::new();
        loop {
            if !seen.insert(current.clone()) {
                return None;
            }
            let def = self
                .definitions
                .get(&(database_id, tenant_id, current.clone()))?;
            if !self
                .definitions
                .contains_key(&(database_id, tenant_id, def.source.clone()))
            {
                return Some(storage_root(database_id, &def.source));
            }
            current = def.source.clone();
        }
    }

    /// Root raw source of a chain that reads `source`, under its storage
    /// name: `source` itself when it is no registered aggregate, else the
    /// root of that aggregate. `None` when the chain loops.
    pub fn root_of_source(&self, database_id: u64, tenant_id: u64, source: &str) -> Option<String> {
        if self
            .definitions
            .contains_key(&(database_id, tenant_id, source.to_string()))
        {
            return self.root_of(database_id, tenant_id, source);
        }
        Some(storage_root(database_id, source))
    }

    /// Every root collection with a registered aggregate, sorted.
    pub fn root_sources(&self) -> Vec<AggKey> {
        let mut roots: Vec<AggKey> = self
            .definitions
            .keys()
            .filter_map(|(db, tid, name)| self.root_of(*db, *tid, name).map(|r| (*db, *tid, r)))
            .collect();
        roots.sort();
        roots.dedup();
        roots
    }

    /// Every registered aggregate rooted at `root`, upstream before
    /// downstream.
    pub fn chain(&self, database_id: u64, tenant_id: u64, root: &str) -> Vec<String> {
        let mut order = Vec::new();
        let mut seen = HashSet::new();
        let mut frontier = vec![source_name(database_id, root).to_string()];
        while !frontier.is_empty() {
            let mut next = Vec::new();
            for source in frontier {
                let Some(deps) = self.dependencies.get(&(database_id, tenant_id, source)) else {
                    continue;
                };
                for name in deps {
                    if seen.insert(name.clone()) {
                        order.push(name.clone());
                        next.push(name.clone());
                    }
                }
            }
            frontier = next;
        }
        order
    }

    /// What `key` does with `partition` under `scope`.
    fn take(&self, key: &AggKey, partition: &str, scope: FoldScope) -> Take {
        let Some(def) = self.definitions.get(key) else {
            return Take::Pass;
        };
        if def.stale || !self.loaded.contains(key) || self.has_folded(key, partition) {
            return Take::Pass;
        }
        let at_flush = !folds_at_cuts(&def.refresh_policy);
        match scope {
            FoldScope::AtFlush if at_flush => Take::Merge,
            FoldScope::AtFlush => Take::Pass,
            FoldScope::Tick | FoldScope::Expiring if at_flush || self.cut_folds(key, partition) => {
                Take::Merge
            }
            FoldScope::Tick => Take::Pass,
            FoldScope::Expiring => Take::Park,
        }
    }

    fn has_folded(&self, key: &AggKey, partition: &str) -> bool {
        self.folded
            .get(key)
            .is_some_and(|set| set.contains(partition))
    }

    /// Whether some tier rooted at `root` in `scope` lacks `partition`.
    pub fn needs_fold(
        &self,
        database_id: u64,
        tenant_id: u64,
        root: &str,
        partition: &str,
        scope: FoldScope,
    ) -> bool {
        self.chain(database_id, tenant_id, root)
            .into_iter()
            .any(|name| self.take(&(database_id, tenant_id, name), partition, scope) != Take::Pass)
    }

    /// Fold `target`'s partition, whose rows are `src`, into every tier
    /// rooted at `target.root` that is in `scope` and lacks it. Returns the
    /// tiers that merged or parked it.
    pub fn fold_into_chain(
        &mut self,
        target: FoldTarget<'_>,
        src: &RefreshSource<'_>,
        scope: FoldScope,
        now_ms: i64,
    ) -> Vec<String> {
        let FoldTarget {
            database_id,
            tenant_id,
            root,
            partition,
        } = target;
        let tiers = self.chain(database_id, tenant_id, root);
        let source = source_name(database_id, root);
        let mut deltas: HashMap<String, Buckets> = HashMap::new();
        let mut folded_into = Vec::new();
        let mut rows = 0u64;
        let mut max_ts = i64::MIN;
        let time_kind = src.time_kind();

        for name in &tiers {
            let key = (database_id, tenant_id, name.clone());
            let Some(def) = self.definitions.get(&key) else {
                continue;
            };
            let delta = if def.source == source {
                let result = refresh::refresh_rows(def, src);
                rows = result.rows_processed;
                max_ts = max_ts.max(result.max_ts);
                result.delta
            } else {
                let up_key = (database_id, tenant_id, def.source.clone());
                let (Some(up_def), Some(up_delta)) =
                    (self.definitions.get(&up_key), deltas.get(&def.source))
                else {
                    continue;
                };
                rollup::rollup_delta(up_def, def, up_delta)
            };
            let take = self.take(&key, partition, scope);
            if take != Take::Pass {
                if take == Take::Merge {
                    let layout = ColumnLayout::of(def);
                    refresh::merge_delta(
                        self.materialized.entry(key.clone()).or_default(),
                        &delta,
                        &layout,
                    );
                    self.watermarks
                        .entry(key.clone())
                        .or_default()
                        .advance(max_ts, rows, now_ms);
                } else {
                    self.park_delta(&key, &delta, rows, max_ts);
                }
                // A parked partition counts as folded: its rows are in the
                // parked delta, so no later cut names it again.
                self.folded
                    .entry(key.clone())
                    .or_default()
                    .insert(partition.to_string());
                if let Some(kind) = time_kind {
                    self.time_kinds.insert(key, kind);
                }
                folded_into.push(name.clone());
            }
            deltas.insert(name.clone(), delta);
        }
        if !folded_into.is_empty() {
            self.dirty_images
                .insert((database_id, tenant_id, root.to_string()));
        }
        folded_into
    }

    /// Fold a flushed partition into every loaded `OnFlush` / `OnSeal` tier
    /// rooted at `source`. Returns the tiers that took the fold.
    pub fn on_flush(
        &mut self,
        database_id: u64,
        tenant_id: u64,
        source: &str,
        partition: &str,
        drain: &ColumnarDrainResult,
        now_ms: i64,
    ) -> Vec<String> {
        let bare = source_name(database_id, source);
        if !self
            .dependencies
            .contains_key(&(database_id, tenant_id, bare.to_string()))
        {
            return Vec::new();
        }
        self.fold_into_chain(
            FoldTarget {
                database_id,
                tenant_id,
                root: source,
                partition,
            },
            &RefreshSource::of_drain(drain),
            FoldScope::AtFlush,
            now_ms,
        )
    }

    /// Retention removed these partitions of `root`. The buckets folded
    /// from them stay.
    pub fn forget_partitions(
        &mut self,
        database_id: u64,
        tenant_id: u64,
        root: &str,
        names: &[String],
    ) {
        if names.is_empty() {
            return;
        }
        for name in self.chain(database_id, tenant_id, root) {
            if let Some(set) = self.folded.get_mut(&(database_id, tenant_id, name)) {
                for partition in names {
                    set.remove(partition);
                }
            }
        }
        self.dirty_images
            .insert((database_id, tenant_id, root.to_string()));
    }

    /// Whether a tier rooted at `root` has not read its image yet.
    pub fn has_unloaded(&self, database_id: u64, tenant_id: u64, root: &str) -> bool {
        self.chain(database_id, tenant_id, root)
            .into_iter()
            .any(|name| !self.loaded.contains(&(database_id, tenant_id, name)))
    }

    /// Roots the maintenance tick has work for: a tier that is unloaded, a
    /// backfill mark, or a pending cut of a tier that is not stale.
    pub fn tick_roots(&self) -> Vec<AggKey> {
        let mut roots: HashSet<AggKey> = self.backfill_roots.clone();
        for (key, state) in &self.cuts {
            let folding = self.definitions.get(key).is_some_and(|def| !def.stale);
            if folding
                && !state.pending_ids.is_empty()
                && let Some(root) = self.root_of(key.0, key.1, &key.2)
            {
                roots.insert((key.0, key.1, root));
            }
        }
        for key in self.definitions.keys() {
            if !self.loaded.contains(key)
                && let Some(root) = self.root_of(key.0, key.1, &key.2)
            {
                roots.insert((key.0, key.1, root));
            }
        }
        let mut roots: Vec<AggKey> = roots.into_iter().collect();
        roots.sort();
        roots
    }

    /// Put `root` on the tick's work list until a pass finds nothing left
    /// to fold for it.
    pub fn mark_backfill(&mut self, database_id: u64, tenant_id: u64, root: &str) {
        self.backfill_roots
            .insert((database_id, tenant_id, root.to_string()));
    }

    /// The tick folded every partition of `root` its `Tick` scope names:
    /// drop the backfill mark and complete the pending cuts.
    pub fn finish_tick(&mut self, database_id: u64, tenant_id: u64, root: &str) {
        self.backfill_roots
            .remove(&(database_id, tenant_id, root.to_string()));
        self.complete_cuts(database_id, tenant_id, root);
    }
}

#[cfg(test)]
#[path = "fold_tests.rs"]
mod tests;
