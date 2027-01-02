// SPDX-License-Identifier: BUSL-1.1

//! The read-set entries of a read plan and of every read nested in it.
//!
//! A plan can run child read plans inside its own task: a vector search's
//! prefilter, a hash join's bitmap producers and inputs, an aggregate's
//! input. Each child read records its own entry, with the collection and the
//! read key the child records when it runs alone. The children come from
//! [`children`], the one child walk every whole-plan pass shares.
//!
//! Every entry is homed like the root read: one entry on its collection's
//! vShard, and one more on each other vShard the read's cores reported.

use crate::bridge::envelope::PhysicalPlan;
use crate::control::planner::plan_children::children;
use crate::control::server::shared::plan_util::{
    extract_collection, indexed_read_keys, plan_engine, read_key_of,
};
use crate::types::{DatabaseId, ReadShards, TenantId, VShardId};

use super::read_set::ReadSetEntry;

/// One read plan tree to turn into read-set entries.
pub(super) struct ReadTree<'a> {
    /// The plan the read's task ran.
    pub plan: &'a PhysicalPlan,
    /// The vShards the read's cores reported.
    pub read_vshards: &'a ReadShards,
    /// Whether the root point read observed a present row.
    pub found: bool,
    /// Optional bounded candidate surrogates returned by a document
    /// secondary-index read inside a transaction (`#801`).
    pub read_surrogates: Option<&'a [u32]>,
    pub database_id: DatabaseId,
    pub tenant_id: TenantId,
}

impl ReadTree<'_> {
    /// The entries of the root read, then of every read nested in it.
    /// Duplicate entries are kept once.
    pub(super) fn entries(&self) -> Vec<ReadSetEntry> {
        let mut entries = Vec::new();
        for entry in self.plan_entries(self.plan, self.found, self.read_surrogates) {
            push_distinct(&mut entries, entry);
        }
        self.push_nested(&mut entries);
        entries
    }

    /// The entries of every read nested in the root, without the root's
    /// own. Duplicate entries are kept once.
    pub(super) fn nested_entries(&self) -> Vec<ReadSetEntry> {
        let mut entries = Vec::new();
        self.push_nested(&mut entries);
        entries
    }

    /// Append the entries of every plan below the root, breadth first.
    ///
    /// A nested query operator that names no collection, or an empty one,
    /// records nothing of its own. It either wraps child plans the walk
    /// reaches, or reads rows the Control Plane gathered and captured
    /// already. A nested point read records as a miss: the response's hit
    /// flag describes the root only.
    fn push_nested(&self, entries: &mut Vec<ReadSetEntry>) {
        let mut pending = children(self.plan);
        let mut next = 0;
        while let Some(&child) = pending.get(next) {
            next += 1;
            let rows_of_its_own = !matches!(child, PhysicalPlan::Query(_))
                || extract_collection(child).is_some_and(|collection| !collection.is_empty());
            if rows_of_its_own {
                for entry in self.plan_entries(child, false, None) {
                    push_distinct(entries, entry);
                }
            }
            pending.extend(children(child));
        }
    }

    /// The entries of one plan, as a root read records them.
    ///
    /// A plan of one collection records one entry on the collection's
    /// vShard, and one homed entry per other reported vShard. A plan that
    /// names no collection observed every collection on each reported
    /// vShard: it records one homed entry per reported vShard.
    fn plan_entries(
        &self,
        plan: &PhysicalPlan,
        found: bool,
        read_surrogates: Option<&[u32]>,
    ) -> Vec<ReadSetEntry> {
        let engine = plan_engine(plan);
        let keys = indexed_read_keys(plan, read_surrogates)
            .unwrap_or_else(|| vec![read_key_of(plan, found)]);
        let collection = extract_collection(plan)
            .map(String::from)
            .unwrap_or_default();
        let make_entries = |home: Option<VShardId>| {
            let collection = &collection;
            keys.iter().cloned().map(move |key| ReadSetEntry {
                engine,
                database_id: self.database_id,
                tenant_id: self.tenant_id,
                collection: collection.clone(),
                key,
                // The read ran at the block's snapshot.
                observed_at: None,
                home,
            })
        };
        match nodedb_types::CollectionKey::from_qualified_str(self.database_id, &collection) {
            Ok(collection_key) if !collection.is_empty() => {
                let validation = collection_key.vshard();
                let mut entries: Vec<ReadSetEntry> = make_entries(None).collect();
                for vshard in self
                    .read_vshards
                    .iter()
                    .filter(|vshard| *vshard != validation)
                {
                    entries.extend(make_entries(Some(vshard)));
                }
                entries
            }
            _ => self
                .read_vshards
                .iter()
                .flat_map(|vshard| make_entries(Some(vshard)))
                .collect(),
        }
    }
}

/// Append `entry` unless `entries` holds it already.
fn push_distinct(entries: &mut Vec<ReadSetEntry>, entry: ReadSetEntry) {
    if !entries.contains(&entry) {
        entries.push(entry);
    }
}

#[cfg(test)]
#[path = "read_tree_tests.rs"]
mod tests;
