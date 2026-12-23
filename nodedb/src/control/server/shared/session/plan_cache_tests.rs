use super::*;
use crate::bridge::envelope::PhysicalPlan;
use crate::types::{TenantId, VShardId};
use nodedb_cluster::DescriptorKind;
use nodedb_physical::physical_plan::MetaOp;
use nodedb_physical::physical_task::PostSetOp;

fn dummy_tasks() -> Vec<PhysicalTask> {
    vec![PhysicalTask {
        tenant_id: TenantId::new(1),
        vshard_id: VShardId::new(0),
        database_id: crate::types::DatabaseId::DEFAULT,
        plan: PhysicalPlan::Meta(MetaOp::Checkpoint),
        post_set_op: PostSetOp::None,
        txn_id: None,
    }]
}

fn collection_id(name: &str) -> DescriptorId {
    DescriptorId::new(0, 1, DescriptorKind::Collection, name.to_string())
}

fn versions_for(pairs: &[(&str, u64)]) -> DescriptorVersionSet {
    let mut set = DescriptorVersionSet::new();
    for (name, v) in pairs {
        set.record(collection_id(name), DescriptorStamp::version_only(*v));
    }
    set
}

fn always_v(expected: u64) -> impl Fn(&DescriptorId) -> Option<DescriptorStamp> {
    move |_| Some(DescriptorStamp::version_only(expected))
}

fn policies(permission_tree: u64, rls: u64, redaction: u64) -> PolicyVersions {
    PolicyVersions {
        permission_tree,
        rls,
        redaction,
    }
}

const NO_POLICY: PolicyVersions = PolicyVersions {
    permission_tree: 0,
    rls: 0,
    redaction: 0,
};

fn version_map(map: Vec<(&'static str, u64)>) -> impl Fn(&DescriptorId) -> Option<DescriptorStamp> {
    move |id: &DescriptorId| {
        map.iter()
            .find(|(name, _)| *name == id.name)
            .map(|(_, v)| DescriptorStamp::version_only(*v))
    }
}

#[test]
fn cache_hit_same_version() {
    let mut cache = PlanCache::new(10);
    cache.put(
        DatabaseId::DEFAULT,
        nodedb_types::TenantId::new(0),
        "SELECT 1",
        dummy_tasks(),
        versions_for(&[("foo", 1)]),
        OutputSchema::default(),
    );
    assert!(
        cache
            .get(
                DatabaseId::DEFAULT,
                nodedb_types::TenantId::new(0),
                "SELECT 1",
                always_v(1),
                NO_POLICY
            )
            .is_some()
    );
}

#[test]
fn cache_miss_version_bump() {
    let mut cache = PlanCache::new(10);
    cache.put(
        DatabaseId::DEFAULT,
        nodedb_types::TenantId::new(0),
        "SELECT 1",
        dummy_tasks(),
        versions_for(&[("foo", 1)]),
        OutputSchema::default(),
    );
    assert!(
        cache
            .get(
                DatabaseId::DEFAULT,
                nodedb_types::TenantId::new(0),
                "SELECT 1",
                always_v(2),
                NO_POLICY
            )
            .is_none()
    );
    // Re-lookup returns None — the stale entry was evicted.
    assert!(
        cache
            .get(
                DatabaseId::DEFAULT,
                nodedb_types::TenantId::new(0),
                "SELECT 1",
                always_v(1),
                NO_POLICY
            )
            .is_none()
    );
}

#[test]
fn cache_miss_descriptor_dropped() {
    let mut cache = PlanCache::new(10);
    cache.put(
        DatabaseId::DEFAULT,
        nodedb_types::TenantId::new(0),
        "SELECT 1",
        dummy_tasks(),
        versions_for(&[("foo", 1)]),
        OutputSchema::default(),
    );
    assert!(
        cache
            .get(
                DatabaseId::DEFAULT,
                nodedb_types::TenantId::new(0),
                "SELECT 1",
                |_: &DescriptorId| None,
                NO_POLICY
            )
            .is_none()
    );
}

#[test]
fn unrelated_descriptor_bump_does_not_invalidate() {
    let mut cache = PlanCache::new(10);
    cache.put(
        DatabaseId::DEFAULT,
        nodedb_types::TenantId::new(0),
        "SELECT FROM foo",
        dummy_tasks(),
        versions_for(&[("foo", 1)]),
        OutputSchema::default(),
    );
    // bar bumps but we only track foo → cache hit still.
    let lookup = version_map(vec![("foo", 1), ("bar", 99)]);
    assert!(
        cache
            .get(
                DatabaseId::DEFAULT,
                nodedb_types::TenantId::new(0),
                "SELECT FROM foo",
                lookup,
                NO_POLICY
            )
            .is_some()
    );
}

#[test]
fn lru_eviction() {
    let mut cache = PlanCache::new(2);
    cache.put(
        DatabaseId::DEFAULT,
        nodedb_types::TenantId::new(0),
        "SELECT 1",
        dummy_tasks(),
        versions_for(&[("a", 1)]),
        OutputSchema::default(),
    );
    cache.put(
        DatabaseId::DEFAULT,
        nodedb_types::TenantId::new(0),
        "SELECT 2",
        dummy_tasks(),
        versions_for(&[("b", 1)]),
        OutputSchema::default(),
    );
    cache.put(
        DatabaseId::DEFAULT,
        nodedb_types::TenantId::new(0),
        "SELECT 3",
        dummy_tasks(),
        versions_for(&[("c", 1)]),
        OutputSchema::default(),
    );
    assert!(
        cache
            .get(
                DatabaseId::DEFAULT,
                nodedb_types::TenantId::new(0),
                "SELECT 1",
                always_v(1),
                NO_POLICY
            )
            .is_none()
    );
    assert!(
        cache
            .get(
                DatabaseId::DEFAULT,
                nodedb_types::TenantId::new(0),
                "SELECT 2",
                always_v(1),
                NO_POLICY
            )
            .is_some()
    );
    assert!(
        cache
            .get(
                DatabaseId::DEFAULT,
                nodedb_types::TenantId::new(0),
                "SELECT 3",
                always_v(1),
                NO_POLICY
            )
            .is_some()
    );
}

#[test]
fn clear_empties_cache() {
    let mut cache = PlanCache::new(10);
    cache.put(
        DatabaseId::DEFAULT,
        nodedb_types::TenantId::new(0),
        "SELECT 1",
        dummy_tasks(),
        versions_for(&[("foo", 1)]),
        OutputSchema::default(),
    );
    cache.clear();
    assert!(
        cache
            .get(
                DatabaseId::DEFAULT,
                nodedb_types::TenantId::new(0),
                "SELECT 1",
                always_v(1),
                NO_POLICY
            )
            .is_none()
    );
}

/// A revoked permission-tree grant bumps the tenant's permission
/// version; the plan cache must evict rather than replay the filter
/// that was frozen in at build time.
#[test]
fn cache_miss_on_permission_tree_version_bump() {
    let mut cache = PlanCache::new(10);
    let mut versions = versions_for(&[("foo", 1)]);
    versions.set_permission_tree_version(1);
    cache.put(
        DatabaseId::DEFAULT,
        nodedb_types::TenantId::new(0),
        "SELECT 1",
        dummy_tasks(),
        versions,
        OutputSchema::default(),
    );

    // Same permission version — hit.
    assert!(
        cache
            .get(
                DatabaseId::DEFAULT,
                nodedb_types::TenantId::new(0),
                "SELECT 1",
                always_v(1),
                policies(1, 0, 0)
            )
            .is_some()
    );

    // Re-populate, then simulate a REVOKE bumping the tenant version.
    let mut versions = versions_for(&[("foo", 1)]);
    versions.set_permission_tree_version(1);
    cache.put(
        DatabaseId::DEFAULT,
        nodedb_types::TenantId::new(0),
        "SELECT 1",
        dummy_tasks(),
        versions,
        OutputSchema::default(),
    );
    assert!(
        cache
            .get(
                DatabaseId::DEFAULT,
                nodedb_types::TenantId::new(0),
                "SELECT 1",
                always_v(1),
                policies(2, 0, 0)
            )
            .is_none()
    );
    // The stale entry was evicted, not just skipped.
    assert!(
        cache
            .get(
                DatabaseId::DEFAULT,
                nodedb_types::TenantId::new(0),
                "SELECT 1",
                always_v(1),
                policies(1, 0, 0)
            )
            .is_none()
    );
}

/// Same freshness gate for the RLS policy version.
#[test]
fn cache_miss_on_rls_version_bump() {
    let mut cache = PlanCache::new(10);
    let mut versions = versions_for(&[("foo", 1)]);
    versions.set_rls_version(1);
    cache.put(
        DatabaseId::DEFAULT,
        nodedb_types::TenantId::new(0),
        "SELECT 1",
        dummy_tasks(),
        versions,
        OutputSchema::default(),
    );

    assert!(
        cache
            .get(
                DatabaseId::DEFAULT,
                nodedb_types::TenantId::new(0),
                "SELECT 1",
                always_v(1),
                policies(0, 1, 0)
            )
            .is_some()
    );
    assert!(
        cache
            .get(
                DatabaseId::DEFAULT,
                nodedb_types::TenantId::new(0),
                "SELECT 1",
                always_v(1),
                policies(0, 2, 0)
            )
            .is_none()
    );
}

/// Same freshness gate for the redaction policy version.
#[test]
fn cache_miss_on_redaction_version_bump() {
    let mut cache = PlanCache::new(10);
    let mut versions = versions_for(&[("foo", 1)]);
    versions.set_redaction_version(4);
    cache.put(
        DatabaseId::DEFAULT,
        nodedb_types::TenantId::new(0),
        "SELECT 1",
        dummy_tasks(),
        versions,
        OutputSchema::default(),
    );

    assert!(
        cache
            .get(
                DatabaseId::DEFAULT,
                nodedb_types::TenantId::new(0),
                "SELECT 1",
                always_v(1),
                policies(0, 0, 4)
            )
            .is_some()
    );
    assert!(
        cache
            .get(
                DatabaseId::DEFAULT,
                nodedb_types::TenantId::new(0),
                "SELECT 1",
                always_v(1),
                policies(0, 0, 5)
            )
            .is_none()
    );
}

#[test]
fn schema_version_bump() {
    let sv = SchemaVersion::new();
    assert_eq!(sv.current(), 1);
    assert_eq!(sv.bump(), 2);
    assert_eq!(sv.current(), 2);
}
