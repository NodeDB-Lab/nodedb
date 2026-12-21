use nodedb_physical::physical_plan::ResolvedSumTarget;

use super::*;
use crate::control::security::catalog::StoredCollection;

const SCOPE: PinScope = PinScope {
    database_id: DatabaseId::DEFAULT,
    tenant_id: TenantId::new(1),
};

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

/// The pins of a redo whose document rows write `written`.
fn pins(
    catalog: &SystemCatalog,
    written: &[&str],
    sum_targets: &[RedoSumTargets],
) -> crate::Result<RedoPins> {
    let required: Vec<String> = written.iter().map(|name| name.to_string()).collect();
    pins_from_catalog(
        &ConfigPinCache::new(),
        catalog,
        SCOPE,
        PinnedNames {
            written: written.iter().copied(),
            required: &required,
            restored: &[],
            sum_targets,
        },
    )
}

/// The pins of a RESTORE batch that re-issues `restored`.
fn restore_pins(catalog: &SystemCatalog, restored: &[&str]) -> crate::Result<RedoPins> {
    let names: Vec<String> = restored.iter().map(|name| name.to_string()).collect();
    pins_from_catalog(
        &ConfigPinCache::new(),
        catalog,
        SCOPE,
        PinnedNames {
            written: restored.iter().copied(),
            required: &names,
            restored: &names,
            sum_targets: &[],
        },
    )
}

fn catalog_with_dropped(name: &str) -> SystemCatalog {
    let catalog = SystemCatalog::open_in_memory().expect("catalog");
    let mut gone = StoredCollection::stamped_for_test(1, name, "owner");
    gone.is_active = false;
    catalog
        .put_collection(DatabaseId::DEFAULT, &gone)
        .expect("put");
    catalog
}

/// A written collection whose write requires no pin, such as a graph
/// edge collection, is pinned when it has a row and skipped when it has
/// none.
#[test]
fn an_edge_collection_with_no_row_takes_no_pin() {
    let catalog = catalog_with(&["orders", "follows"]);
    let pinned = pins_from_catalog(
        &ConfigPinCache::new(),
        &catalog,
        SCOPE,
        PinnedNames {
            written: ["orders", "social", "follows"].into_iter(),
            required: &["orders".to_string()],
            restored: &[],
            sum_targets: &[],
        },
    )
    .expect("pins");
    let names: Vec<&str> = pinned
        .configs
        .iter()
        .map(|pin| pin.key.collection.as_str())
        .collect();
    assert_eq!(names, vec!["follows", "orders"]);
}

#[test]
fn every_written_collection_with_a_row_is_pinned() {
    let catalog = catalog_with(&["orders", "items"]);
    let pinned = pins(&catalog, &["orders", "items"], &[]).expect("pins");
    assert!(pinned.pinned());
    assert_eq!(pinned.configs.len(), 2);
}

#[test]
fn a_written_collection_with_no_row_is_refused() {
    let catalog = catalog_with(&["orders"]);
    let refused = pins(&catalog, &["orders", "ghost"], &[]).expect_err("refused");
    assert!(
        matches!(&refused, crate::Error::CollectionNotFound { collection, .. } if collection == "ghost"),
        "{refused:?}"
    );
}

#[test]
fn a_dropped_collection_is_refused() {
    let catalog = catalog_with_dropped("gone");
    assert!(matches!(
        pins(&catalog, &["gone"], &[]),
        Err(crate::Error::CollectionNotFound { .. })
    ));
}

/// A RESTORE re-issue into a soft-dropped collection pins from its
/// committed row. The pin's wire bytes hash to its digest.
#[test]
fn a_restore_into_a_dropped_collection_pins() {
    let catalog = catalog_with_dropped("gone");
    let pinned = restore_pins(&catalog, &["gone"]).expect("pins");
    assert!(pinned.pinned());
    assert_eq!(pinned.configs.len(), 1);
    let pin = &pinned.configs[0];
    assert_eq!(pin.key.collection, "gone");
    assert_eq!(
        pin.digest,
        nodedb_physical::physical_plan::pin_digest(&pin.wire)
    );
}

/// A RESTORE into a name with no committed row is refused.
#[test]
fn a_restore_with_no_row_is_refused() {
    let catalog = catalog_with(&["orders"]);
    let refused = restore_pins(&catalog, &["ghost"]).expect_err("refused");
    assert!(
        matches!(&refused, crate::Error::CollectionNotFound { collection, .. } if collection == "ghost"),
        "{refused:?}"
    );
}

#[test]
fn a_sum_target_with_no_row_is_refused() {
    let catalog = catalog_with(&["entries"]);
    let targets = vec![RedoSumTargets {
        collection: "entries".into(),
        resolved: vec![ResolvedSumTarget::new(
            "accounts",
            "a1",
            nodedb_types::Surrogate::new(1),
        )],
    }];
    let refused = pins(&catalog, &["entries"], &targets).expect_err("refused");
    assert!(
        matches!(&refused, crate::Error::CollectionNotFound { collection, .. } if collection == "accounts"),
        "{refused:?}"
    );
}
