use super::*;
use crate::control::gateway::version_set::{permission_tree_version_key, rls_version_key};
use nodedb_physical::physical_plan::KvOp;
use nodedb_types::QualifiedCollection;

#[test]
fn with_extra_folds_in_a_pseudo_entry_and_stays_deterministic() {
    let vs = GatewayVersionSet::from_pairs(vec![(
        "orders".into(),
        crate::control::planner::descriptor_set::DescriptorStamp::version_only(4),
    )])
    .with_extra(permission_tree_version_key(7), 2)
    .with_extra(rls_version_key(7), 9);
    assert_eq!(vs.len(), 3);
    assert!(vs.matches(
        &permission_tree_version_key(7),
        crate::control::planner::descriptor_set::DescriptorStamp::version_only(2)
    ));
    assert!(vs.matches(
        &rls_version_key(7),
        crate::control::planner::descriptor_set::DescriptorStamp::version_only(9)
    ));
    assert!(vs.matches(
        "orders",
        crate::control::planner::descriptor_set::DescriptorStamp::version_only(4)
    ));
}

/// The plan-cache key is stale the instant the tenant's stamped
/// permission-tree version diverges from what's live, exactly like a
/// bumped collection descriptor.
#[test]
fn with_extra_pseudo_entry_participates_in_equality() {
    let a = GatewayVersionSet::from_pairs(vec![(
        "orders".into(),
        crate::control::planner::descriptor_set::DescriptorStamp::version_only(4),
    )])
    .with_extra(permission_tree_version_key(7), 1);
    let b = GatewayVersionSet::from_pairs(vec![(
        "orders".into(),
        crate::control::planner::descriptor_set::DescriptorStamp::version_only(4),
    )])
    .with_extra(permission_tree_version_key(7), 2);
    assert_ne!(a, b);
}

#[test]
fn from_plan_kv_get() {
    let plan = PhysicalPlan::Kv(KvOp::Get {
        collection: QualifiedCollection::new(DatabaseId::DEFAULT, "users"),
        key: b"key".to_vec(),
        rls_filters: vec![],
        surrogate_ceiling: None,
        system_time: nodedb_types::SystemTimeScope::Current,
    });
    let vs = GatewayVersionSet::from_plan(&plan, |_| {
        Ok(crate::control::planner::descriptor_set::DescriptorStamp::version_only(5))
    })
    .expect("version set");
    assert_eq!(vs.len(), 1);
    assert!(vs.matches(
        "users",
        crate::control::planner::descriptor_set::DescriptorStamp::version_only(5)
    ));
}

#[test]
fn a_plan_name_resolves_to_its_catalog_name() {
    let db = DatabaseId::new(7);
    assert_eq!(catalog_name(db, "orders").expect("bare"), (db, "orders"));
    assert_eq!(catalog_name(db, "7/orders").expect("own"), (db, "orders"));
    assert_eq!(
        catalog_name(db, "8/orders").expect("a clone's source"),
        (DatabaseId::new(8), "orders")
    );
    assert!(catalog_name(db, "x/orders").is_err(), "malformed");
    assert!(catalog_name(db, "7/a/b").is_err(), "stray separator");
}

/// A qualified plan name must find its row. A miss reads as version 0, and
/// a version 0 entry fences nothing on the non-default database.
#[test]
fn a_qualified_plan_name_reads_its_real_version() {
    let db = DatabaseId::new(7);
    let catalog = SystemCatalog::open_in_memory().expect("catalog");
    let mut stored =
        crate::control::security::catalog::StoredCollection::stamped_for_test(1, "orders", "admin");
    stored.descriptor_version = 4;
    catalog.put_collection(db, &stored).expect("put");
    assert_eq!(
        collection_version(&catalog, db, 1, "7/orders")
            .expect("v")
            .version,
        4
    );
}

/// A catalog read error must not read as version 0, the version of a
/// collection that does not exist.
#[test]
fn a_lookup_error_is_returned_and_never_reads_as_version_zero() {
    let plan = PhysicalPlan::Kv(KvOp::Get {
        collection: QualifiedCollection::new(DatabaseId::DEFAULT, "users"),
        key: b"key".to_vec(),
        rls_filters: vec![],
        surrogate_ceiling: None,
        system_time: nodedb_types::SystemTimeScope::Current,
    });
    let unreadable =
        |_: &str| -> crate::Result<crate::control::planner::descriptor_set::DescriptorStamp> {
            Err(crate::Error::Internal {
                detail: "catalog read".into(),
            })
        };
    assert!(GatewayVersionSet::from_plan(&plan, unreadable).is_err());
    let stored = GatewayVersionSet::from_pairs(vec![(
        "users".into(),
        crate::control::planner::descriptor_set::DescriptorStamp::version_only(5),
    )]);
    assert!(stored.reverify(unreadable).is_err());
}

#[test]
fn from_plan_deterministic_order() {
    let plan = PhysicalPlan::Kv(KvOp::Get {
        collection: QualifiedCollection::new(DatabaseId::DEFAULT, "alpha"),
        key: vec![],
        rls_filters: vec![],
        surrogate_ceiling: None,
        system_time: nodedb_types::SystemTimeScope::Current,
    });
    let vs1 = GatewayVersionSet::from_plan(&plan, |_| {
        Ok(crate::control::planner::descriptor_set::DescriptorStamp::version_only(1))
    })
    .expect("version set");
    let vs2 = GatewayVersionSet::from_plan(&plan, |_| {
        Ok(crate::control::planner::descriptor_set::DescriptorStamp::version_only(1))
    })
    .expect("version set");
    assert_eq!(vs1, vs2);
    assert_eq!(vs1.stable_hash(), vs2.stable_hash());
}

#[test]
fn contains_collection() {
    let vs = GatewayVersionSet::from_pairs(vec![
        (
            "orders".into(),
            crate::control::planner::descriptor_set::DescriptorStamp::version_only(3),
        ),
        (
            "users".into(),
            crate::control::planner::descriptor_set::DescriptorStamp::version_only(7),
        ),
    ]);
    assert!(vs.contains_collection("orders"));
    assert!(vs.contains_collection("users"));
    assert!(!vs.contains_collection("products"));
}

#[test]
fn dedup_on_construction() {
    let vs = GatewayVersionSet::from_pairs(vec![
        (
            "a".into(),
            crate::control::planner::descriptor_set::DescriptorStamp::version_only(1),
        ),
        (
            "a".into(),
            crate::control::planner::descriptor_set::DescriptorStamp::version_only(1),
        ), // duplicate
    ]);
    assert_eq!(vs.len(), 1);
}
