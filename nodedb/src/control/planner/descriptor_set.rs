// SPDX-License-Identifier: BUSL-1.1

//! Per-plan descriptor version set — the C.6 plan-cache key.
//!
//! When the planner resolves a collection through
//! [`crate::control::planner::catalog_adapter::OriginCatalog`], it
//! records the descriptor id and version into a
//! [`DescriptorVersionSet`]. The resulting set is handed back
//! alongside the compiled physical tasks and cached. On
//! subsequent lookups the cache validates each recorded
//! `(id, version)` against the current `SystemCatalog` — if any
//! version has bumped, that one entry is evicted and the plan
//! is re-planned. Unrelated DDLs no longer invalidate unrelated
//! cached plans the way a global schema counter would.
//!
//! The set is ordered and de-duped by `(object_type, database_id,
//! tenant_id, name)` so two plans that touch the same descriptors
//! in the same version produce byte-identical cache keys regardless
//! of resolution order.

use nodedb_cluster::DescriptorId;
use nodedb_types::Hlc;

/// Version + incarnation stamp for a catalog descriptor.
///
/// Tracking `incarnation` alongside `version` ensures that `DROP` +
/// same-name recreate (which resets `descriptor_version` to `1` but stamps a
/// fresh `Hlc` incarnation) invalidates cached plans.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub struct DescriptorStamp {
    pub version: u64,
    pub incarnation: Hlc,
}

impl DescriptorStamp {
    pub const fn new(version: u64, incarnation: Hlc) -> Self {
        Self {
            version,
            incarnation,
        }
    }

    pub const fn version_only(version: u64) -> Self {
        Self {
            version,
            incarnation: Hlc::ZERO,
        }
    }
}

/// A stable, de-duped set of `(descriptor_id, stamp)` pairs
/// the planner read while compiling a plan.
///
/// Stable == entries are sorted by the
/// `(kind, database_id, tenant_id, name)` tuple so equality
/// comparisons between two sets are insertion-order independent. De-duped
/// == a second insertion of the same descriptor id with the
/// same version is a no-op; a second insertion with a
/// different version keeps the lower stamp so cache
/// validation conservatively evicts a plan compiled across
/// two different catalog versions.
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct DescriptorVersionSet {
    /// Sorted by `(kind, database_id, tenant_id, name)`.
    entries: Vec<(DescriptorId, DescriptorStamp)>,
    /// Descriptors the plan read without a lease, at their catalog content
    /// stamp. Same order. An array is one: its lease version is fixed,
    /// so only this entry changes when an ALTER changes the schema a plan
    /// embeds. Lease admission never sees these.
    unleased: Vec<(DescriptorId, DescriptorStamp)>,
    /// The tenant's permission-tree version observed at plan-build time.
    /// `0` when no permission cache was consulted. Compared in
    /// [`Self::all_fresh`] alongside the descriptor entries so a revoked
    /// grant evicts the plan exactly like a bumped descriptor does.
    permission_tree_version: u64,
    /// The tenant's RLS policy-store version observed at plan-build time.
    rls_version: u64,
    /// The redaction policy-store version the plan's column reads were
    /// checked against.
    redaction_version: u64,
}

impl DescriptorVersionSet {
    pub fn new() -> Self {
        Self::default()
    }

    /// Record the permission-tree version this plan was built against.
    pub fn set_permission_tree_version(&mut self, version: u64) {
        self.permission_tree_version = version;
    }

    /// Record the RLS policy-store version this plan was built against.
    pub fn set_rls_version(&mut self, version: u64) {
        self.rls_version = version;
    }

    pub fn permission_tree_version(&self) -> u64 {
        self.permission_tree_version
    }

    pub fn rls_version(&self) -> u64 {
        self.rls_version
    }

    /// Record the redaction policy-store version this plan was checked
    /// against.
    pub fn set_redaction_version(&mut self, version: u64) {
        self.redaction_version = version;
    }

    pub fn redaction_version(&self) -> u64 {
        self.redaction_version
    }

    /// Record a descriptor read at the given version. O(log n)
    /// binary search + O(n) worst-case insert on first
    /// observation; O(log n) no-op on re-observation of the
    /// same `(id, version)`.
    ///
    /// If the same `id` is recorded with a different stamp,
    /// the lower one is retained (and a warning is logged)
    /// so cache freshness checks conservatively evict the plan.
    pub fn record(&mut self, id: DescriptorId, stamp: DescriptorStamp) {
        insert_sorted(&mut self.entries, id, stamp);
    }

    /// Record a descriptor read without a lease at its content `stamp`.
    /// Same ordering and duplicate rules as [`Self::record`]. Only the
    /// freshness check reads it.
    pub fn record_unleased(&mut self, id: DescriptorId, stamp: DescriptorStamp) {
        insert_sorted(&mut self.unleased, id, stamp);
    }

    /// Iterate `(id, version)` pairs in stable order.
    pub fn iter(&self) -> impl Iterator<Item = (&DescriptorId, u64)> {
        self.entries.iter().map(|(id, s)| (id, s.version))
    }

    /// Iterate `(id, stamp)` pairs in stable order.
    pub fn iter_stamps(&self) -> impl Iterator<Item = (&DescriptorId, DescriptorStamp)> {
        self.entries.iter().map(|(id, s)| (id, *s))
    }

    /// Number of distinct descriptors recorded.
    pub fn len(&self) -> usize {
        self.entries.len()
    }

    pub fn is_empty(&self) -> bool {
        self.entries.is_empty()
    }

    /// Validate the recorded versions against a current-version
    /// lookup. Returns `true` iff every `(id, version)` still
    /// matches. Returns `false` on the first mismatch or if any
    /// recorded descriptor no longer exists.
    ///
    /// Used by the plan cache on every hit — a cached plan is
    /// only reusable while every descriptor it was built
    /// against still exists at the same version, AND the
    /// tenant's permission-tree, RLS, and redaction policy state has
    /// not changed since the plan was built.
    pub fn all_fresh<F>(&self, current: F, policies: PolicyVersions) -> bool
    where
        F: Fn(&DescriptorId) -> Option<DescriptorStamp>,
    {
        self.permission_tree_version == policies.permission_tree
            && self.rls_version == policies.rls
            && self.redaction_version == policies.redaction
            && self
                .entries
                .iter()
                .chain(&self.unleased)
                .all(|(id, s)| current(id) == Some(*s))
    }
}

/// Insert `(id, stamp)` into the sorted `entries`. A repeat of the same
/// `id` keeps one entry. On mismatch the lower (incarnation, version) stamp is
/// kept, so cache validation rejects a plan compiled across a version bump.
fn insert_sorted(
    entries: &mut Vec<(DescriptorId, DescriptorStamp)>,
    id: DescriptorId,
    stamp: DescriptorStamp,
) {
    match entries.binary_search_by(|(k, _)| cmp_id(k, &id)) {
        Ok(idx) => {
            let kept = entries[idx].1;
            if kept != stamp {
                tracing::warn!(
                    ?id,
                    earlier = ?kept,
                    later = ?stamp,
                    "planner observed two versions of the same descriptor in one plan; keeping lower version"
                );
                if (stamp.incarnation, stamp.version) < (kept.incarnation, kept.version) {
                    entries[idx].1 = stamp;
                }
            }
        }
        Err(idx) => {
            entries.insert(idx, (id, stamp));
        }
    }
}

/// The policy-store versions a cached plan is compared against.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub struct PolicyVersions {
    pub permission_tree: u64,
    pub rls: u64,
    pub redaction: u64,
}

/// Total-order comparison for `DescriptorId` since the cluster
/// type does not derive `Ord` (only `Hash + Eq`). We define our
/// own by `(kind discriminant, database_id, tenant_id, name)`.
fn cmp_id(a: &DescriptorId, b: &DescriptorId) -> std::cmp::Ordering {
    (a.kind as u8, a.database_id, a.tenant_id, &a.name).cmp(&(
        b.kind as u8,
        b.database_id,
        b.tenant_id,
        &b.name,
    ))
}

#[cfg(test)]
#[path = "descriptor_set_tests.rs"]
mod tests;
