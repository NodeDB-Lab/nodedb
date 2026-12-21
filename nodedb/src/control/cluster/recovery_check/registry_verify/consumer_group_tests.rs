use super::*;
use crate::event::cdc::consumer_group::types::ConsumerGroupDef;
use crate::types::DatabaseId;

fn group(database_id: u64) -> ConsumerGroupDef {
    ConsumerGroupDef {
        database_id: DatabaseId::new(database_id),
        tenant_id: 1,
        name: "workers".into(),
        stream_name: "orders".into(),
        owner: "o".into(),
        created_at: 0,
        modification_hlc: nodedb_types::Hlc::ZERO,
    }
}

/// A group of one name in two databases is two rows. A registry that
/// holds only one of them is missing the other.
#[test]
fn a_group_missing_from_one_database_is_a_divergence() {
    let dir = tempfile::tempdir().expect("tmpdir");
    let catalog = SystemCatalog::open(&dir.path().join("system.redb")).expect("catalog");
    let registry = GroupRegistry::new();
    for database_id in [1, 2] {
        catalog
            .put_consumer_group(&group(database_id))
            .expect("put");
    }
    registry.register(group(1));

    let divergences = verify_consumer_groups(&registry, &catalog).expect("verify");

    assert_eq!(divergences.len(), 1, "{divergences:?}");
}

/// The catalog holds the group in databases 1 and 2, the registry in 1 and 3.
/// Each side lacks one row, so a verifier blind to the database sees none.
#[test]
fn a_group_in_another_database_is_a_divergence() {
    let dir = tempfile::tempdir().expect("tmpdir");
    let catalog = SystemCatalog::open(&dir.path().join("system.redb")).expect("catalog");
    let registry = GroupRegistry::new();
    for database_id in [1, 2] {
        catalog
            .put_consumer_group(&group(database_id))
            .expect("put");
    }
    for database_id in [1, 3] {
        registry.register(group(database_id));
    }

    let divergences = verify_consumer_groups(&registry, &catalog).expect("verify");

    assert_eq!(divergences.len(), 2, "{divergences:?}");
}

/// The same group in both databases, on both sides, is no divergence.
#[test]
fn one_name_in_two_databases_is_no_divergence() {
    let dir = tempfile::tempdir().expect("tmpdir");
    let catalog = SystemCatalog::open(&dir.path().join("system.redb")).expect("catalog");
    let registry = GroupRegistry::new();
    for database_id in [1, 2] {
        catalog
            .put_consumer_group(&group(database_id))
            .expect("put");
        registry.register(group(database_id));
    }

    let divergences = verify_consumer_groups(&registry, &catalog).expect("verify");

    assert!(divergences.is_empty(), "{divergences:?}");
}
