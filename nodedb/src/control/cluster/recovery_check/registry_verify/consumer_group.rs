// SPDX-License-Identifier: BUSL-1.1

//! `GroupRegistry` (CDC consumer group) verifier.
//!
//! Checks that the in-memory `GroupRegistry` is consistent with
//! the `_system.consumer_groups` redb table.
//!
//! **What it checks:**
//! - Every consumer group in redb has a matching entry in memory
//!   (key = `{database_id}|{tenant_id}|{stream_name}|{group_name}`).
//! - Every group in memory has a backing redb row.
//!
//! **What it does NOT check:**
//! - Whether the referenced change stream exists. Cross-entity
//!   referential checks are the responsibility of a future integrity pass.
//! - Whether the per-partition offsets in `OffsetStore` are consistent
//!   with the groups — offset state is separately persisted.

use crate::control::security::catalog::SystemCatalog;
use crate::event::cdc::GroupRegistry;

use super::super::divergence::{Divergence, DivergenceKind};
use super::diff::diff_sorted;

pub fn verify_consumer_groups(
    registry: &GroupRegistry,
    catalog: &SystemCatalog,
) -> crate::Result<Vec<Divergence>> {
    let mut expected: Vec<(String, String)> = catalog
        .load_all_consumer_groups()?
        .into_iter()
        .map(|g| {
            let key = format!(
                "{}|{}|{}|{}",
                g.database_id.as_u64(),
                g.tenant_id,
                g.stream_name,
                g.name
            );
            let value = String::from("present");
            (key, value)
        })
        .collect();
    expected.sort_by(|a, b| a.0.cmp(&b.0));

    let mut actual: Vec<(String, String)> = registry
        .list_all()
        .into_iter()
        .map(|g| {
            let key = format!(
                "{}|{}|{}|{}",
                g.database_id.as_u64(),
                g.tenant_id,
                g.stream_name,
                g.name
            );
            let value = String::from("present");
            (key, value)
        })
        .collect();
    actual.sort_by(|a, b| a.0.cmp(&b.0));

    let diff = diff_sorted(&expected, &actual, |a, b| a == b);
    let mut out = Vec::new();
    for (key, _) in &diff.only_in_expected {
        out.push(Divergence::new(DivergenceKind::MissingInRegistry {
            registry: "consumer_groups",
            key: key.clone(),
        }));
    }
    for (key, _) in &diff.only_in_actual {
        out.push(Divergence::new(DivergenceKind::ExtraInRegistry {
            registry: "consumer_groups",
            key: key.clone(),
        }));
    }
    Ok(out)
}

/// Repair: clear and reload from redb.
pub fn repair_consumer_groups(
    registry: &GroupRegistry,
    catalog: &SystemCatalog,
) -> crate::Result<()> {
    registry.clear_and_reload(catalog)
}

#[cfg(test)]
mod tests {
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
}
