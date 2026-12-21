use super::*;
use crate::control::security::catalog::{StoredCollection, SystemCatalog};
use crate::control::state::config_pin_cache::ConfigPinCache;
use crate::control::wal_replication::{ReplicatedSumTarget, ReplicatedWrite};
use crate::types::DatabaseId;

fn catalog_with(names: &[&str]) -> SystemCatalog {
    let catalog = SystemCatalog::open_in_memory().expect("catalog");
    for name in names {
        catalog
            .put_collection(
                DatabaseId::DEFAULT,
                &StoredCollection::stamped_for_test(1, name, "owner"),
            )
            .expect("put");
    }
    catalog
}

fn put(targets: &[&str]) -> ReplicatedEntry {
    ReplicatedEntry::new(
        1,
        0,
        0,
        ReplicatedWrite::PointPut {
            collection: "entries".into(),
            document_id: "e1".into(),
            value: vec![0x80],
            surrogate: 1,
            resolved_sum_targets: targets
                .iter()
                .map(|target| ReplicatedSumTarget {
                    target_collection: (*target).into(),
                    join_value: "a1".into(),
                    surrogate: 7,
                })
                .collect(),
            returning: None,
            rls_filters: Vec::new(),
            rls_write_check: nodedb_types::RlsWriteCheck::NoPolicyApplies,
            valid_time: Default::default(),
        },
    )
}

fn pinned_names(entry: &ReplicatedEntry) -> Vec<&str> {
    entry
        .config_pins
        .configs
        .iter()
        .map(|pin| pin.key.collection.as_str())
        .collect()
}

#[test]
fn a_document_write_pins_its_collection_and_its_sum_targets() {
    let catalog = catalog_with(&["entries", "accounts"]);
    let mut entry = put(&["accounts"]);
    stamp_config_pins_from(&ConfigPinCache::new(), &catalog, &mut entry).expect("stamp");
    assert!(entry.config_pins.pinned());
    assert_eq!(pinned_names(&entry), vec!["accounts", "entries"]);
    // The stamped entry covers its write on every replica.
    assert!(entry.take_applied_config_pins().expect("covered").is_some());
}

#[test]
fn a_write_that_requires_no_pin_takes_none() {
    let catalog = catalog_with(&["cache"]);
    let mut entry = ReplicatedEntry::new(
        1,
        0,
        0,
        ReplicatedWrite::KvPersist {
            collection: "cache".into(),
            key: b"k".to_vec(),
        },
    );
    stamp_config_pins_from(&ConfigPinCache::new(), &catalog, &mut entry).expect("stamp");
    assert!(entry.config_pins.is_empty());
}

#[test]
fn a_missing_collection_is_refused() {
    let catalog = catalog_with(&["accounts"]);
    let mut entry = put(&["accounts"]);
    let refused =
        stamp_config_pins_from(&ConfigPinCache::new(), &catalog, &mut entry).expect_err("refused");
    assert!(
        matches!(&refused, crate::Error::CollectionNotFound { collection, .. } if collection == "entries"),
        "{refused:?}"
    );
}

#[test]
fn a_missing_sum_target_is_refused() {
    let catalog = catalog_with(&["entries"]);
    let mut entry = put(&["accounts"]);
    let refused =
        stamp_config_pins_from(&ConfigPinCache::new(), &catalog, &mut entry).expect_err("refused");
    assert!(
        matches!(&refused, crate::Error::CollectionNotFound { collection, .. } if collection == "accounts"),
        "{refused:?}"
    );
}

/// A mirror's entry arrives pinned by its source and keeps those pins.
#[test]
fn a_pinned_entry_keeps_its_pins() {
    let source = catalog_with(&["entries"]);
    let mut entry = put(&[]);
    stamp_config_pins_from(&ConfigPinCache::new(), &source, &mut entry).expect("stamp");
    let carried = entry.config_pins.clone();
    // This node's catalog holds no row of the collection, so a restamp
    // refuses.
    let empty = catalog_with(&[]);
    stamp_config_pins_from(&ConfigPinCache::new(), &empty, &mut entry).expect("kept");
    assert_eq!(entry.config_pins, carried);
}
