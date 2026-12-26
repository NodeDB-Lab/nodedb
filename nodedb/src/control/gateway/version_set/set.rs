// SPDX-License-Identifier: BUSL-1.1

//! `GatewayVersionSet` — deterministic ordered set of (collection, version)
//! pairs used as a plan cache key and as the payload for
//! `DescriptorVersionEntry` in `ExecuteRequest`.

use std::hash::{DefaultHasher, Hash, Hasher};

use nodedb_physical::physical_plan::PhysicalPlan;
use nodedb_types::{CollectionKey, DatabaseId};

use super::plan_keys::touched_collections;
use crate::control::planner::descriptor_set::DescriptorStamp;
use crate::control::security::catalog::SystemCatalog;

/// Sort `pairs` by collection name and drop duplicate names (last write
/// wins), the invariant every constructor of [`GatewayVersionSet`] keeps.
fn sorted_deduped(mut pairs: Vec<(String, DescriptorStamp)>) -> Vec<(String, DescriptorStamp)> {
    pairs.sort_by(|a, b| a.0.cmp(&b.0));
    pairs.dedup_by(|a, b| a.0 == b.0);
    pairs
}

/// The catalog key of a collection a plan names: its database and bare name.
///
/// A plan carries a qualified name, `"{database_id}/{name}"` outside the
/// default database. The catalog keys the bare name, and a name with no
/// qualifier lives in `database_id`. A clone read names its source this way,
/// in the source's database. A malformed name is an error.
pub fn catalog_name(database_id: DatabaseId, plan_name: &str) -> crate::Result<(DatabaseId, &str)> {
    if CollectionKey::is_bare_name(plan_name) {
        return Ok((database_id, plan_name));
    }
    let owner = plan_name
        .split_once('/')
        .and_then(|(qualifier, _)| qualifier.parse::<u64>().ok())
        .map_or(database_id, DatabaseId::new);
    Ok((
        owner,
        CollectionKey::from_qualified_str(owner, plan_name)?.name(),
    ))
}

/// The descriptor version of the collection a plan names, `0` when it does
/// not exist.
pub fn collection_version(
    catalog: &SystemCatalog,
    database_id: DatabaseId,
    tenant_id: u64,
    plan_name: &str,
) -> crate::Result<DescriptorStamp> {
    let (owner, name) = catalog_name(database_id, plan_name)?;
    Ok(catalog.get_collection(owner, tenant_id, name)?.map_or(
        DescriptorStamp::version_only(0),
        |collection| {
            DescriptorStamp::new(collection.descriptor_version.max(1), collection.incarnation)
        },
    ))
}

/// Deterministic ordered set of `(collection_name, descriptor_stamp)` pairs.
///
/// - Sorted by `collection_name` for stable equality comparisons.
/// - Duplicate names are de-duped (last write wins — within a single plan
///   the stamp is stable, so duplicates carry the same stamp).
#[derive(Debug, Clone, PartialEq, Eq, Hash)]
pub struct GatewayVersionSet(Vec<(String, DescriptorStamp)>);

impl GatewayVersionSet {
    /// Construct from explicit (name, stamp) pairs.
    pub fn from_pairs(pairs: Vec<(String, DescriptorStamp)>) -> Self {
        Self(sorted_deduped(pairs))
    }

    /// Fold one more `(name, version)` pair into the set, re-sorting and
    /// re-deduping. Used to add the permission-tree / RLS pseudo-entries
    /// alongside the real collection entries `from_plan` already collected.
    pub fn with_extra(mut self, name: String, version: u64) -> Self {
        self.0.push((name, DescriptorStamp::version_only(version)));
        Self(sorted_deduped(self.0))
    }

    /// Re-look-up the current descriptor version for every collection already
    /// in this set, returning a new set with refreshed versions.
    ///
    /// Used to check a cached version set is still current before trusting a
    /// plan-cache hit: if the result equals the original, the cached plan is
    /// still valid. `version_fn` receives a collection name and returns the
    /// current descriptor version, 0 if the collection does not exist. A
    /// lookup error returns here, so a failed read never reads as a missing
    /// collection.
    pub fn reverify(
        &self,
        version_fn: impl Fn(&str) -> crate::Result<DescriptorStamp>,
    ) -> crate::Result<Self> {
        let pairs = self
            .0
            .iter()
            .map(|(name, _)| Ok((name.clone(), version_fn(name)?)))
            .collect::<crate::Result<Vec<(String, DescriptorStamp)>>>()?;
        Ok(Self::from_pairs(pairs))
    }

    /// Collect all collection names touched by a plan with the provided
    /// version lookup function.
    ///
    /// `version_fn` receives a collection name and returns the current
    /// descriptor version, 0 if the collection does not exist. A lookup error
    /// returns here, so a failed read never reads as a missing collection.
    pub fn from_plan(
        plan: &PhysicalPlan,
        version_fn: impl Fn(&str) -> crate::Result<DescriptorStamp>,
    ) -> crate::Result<Self> {
        let pairs = touched_collections(plan)
            .into_iter()
            .map(|name| {
                let stamp = version_fn(&name)?;
                Ok((name, stamp))
            })
            .collect::<crate::Result<Vec<(String, DescriptorStamp)>>>()?;
        Ok(Self(sorted_deduped(pairs)))
    }

    /// Iterate over `(collection, stamp)` pairs.
    pub fn iter(&self) -> impl Iterator<Item = &(String, DescriptorStamp)> {
        self.0.iter()
    }

    /// Returns `true` if the set mentions `name` at any stamp.
    pub fn contains_collection(&self, name: &str) -> bool {
        self.0.iter().any(|(n, _)| names_match(n, name))
    }

    /// Returns `true` if the set mentions `name`, and only at `stamp`. A plan
    /// over two databases can hold one name twice.
    pub fn matches(&self, name: &str, stamp: DescriptorStamp) -> bool {
        let mut held = self
            .0
            .iter()
            .filter(|(n, _)| names_match(n, name))
            .peekable();
        held.peek().is_some() && held.all(|(_, s)| *s == stamp)
    }

    /// Stable u64 hash of this set, used as part of `PlanCacheKey`.
    pub fn stable_hash(&self) -> u64 {
        let mut h = DefaultHasher::new();
        self.hash(&mut h);
        h.finish()
    }

    pub fn is_empty(&self) -> bool {
        self.0.is_empty()
    }

    pub fn len(&self) -> usize {
        self.0.len()
    }
}

/// Whether the set's `held` name is `name`. A set entry outside the default
/// database reads `{database_id}/{name}`, and invalidation passes the bare
/// name. A match in another database only costs a re-plan.
fn names_match(held: &str, name: &str) -> bool {
    held == name
        || held.split_once('/').is_some_and(|(database, bare)| {
            bare == name && !database.is_empty() && database.bytes().all(|b| b.is_ascii_digit())
        })
}

#[cfg(test)]
#[path = "set_tests.rs"]
mod tests;
