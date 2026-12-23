// SPDX-License-Identifier: BUSL-1.1

//! Plans over rows that hold no clock.

use nodedb_cluster::{MetadataEntry, PendingDdlObject};

use super::{plan_reversals, verify_applied};
use crate::control::catalog_entry::incarnation::target::test_rows::{
    clockless_rows, empty_catalog, rls_policy, store, streaming_view,
};
use crate::control::catalog_entry::{CatalogEntry, encode};
use crate::control::security::catalog::{StoredCollection, SystemCatalog};
use crate::types::DatabaseId;

fn wire(entry: &CatalogEntry) -> Box<MetadataEntry> {
    Box::new(MetadataEntry::CatalogDdl {
        payload: encode(entry).expect("encode"),
    })
}

fn created(entry: &CatalogEntry) -> PendingDdlObject {
    PendingDdlObject::Create { entry: wire(entry) }
}

/// `entry`, applied over a stored row `prior`.
fn altered(entry: &CatalogEntry, prior: &CatalogEntry) -> PendingDdlObject {
    PendingDdlObject::Alter {
        entry: wire(entry),
        before_image: encode(prior).expect("encode"),
    }
}

/// The encoded plan, or `None` when it is refused.
fn plan(objects: &[PendingDdlObject], catalog: &SystemCatalog) -> Option<Vec<Vec<u8>>> {
    let reversals = plan_reversals(objects, catalog).ok()?;
    Some(
        reversals
            .iter()
            .map(|entry| encode(entry).expect("encode"))
            .collect(),
    )
}

fn encoded(entry: &CatalogEntry) -> Vec<u8> {
    encode(entry).expect("encode")
}

/// Rejects an empty plan and an error: both leave the created row in place.
#[test]
fn a_created_row_is_removed() {
    for row in clockless_rows() {
        let (catalog, _dir) = empty_catalog();
        store(&row.first, &catalog);
        assert_eq!(
            plan(&[created(&row.first)], &catalog),
            Some(vec![encoded(&row.delete)]),
            "{}",
            row.kind
        );
    }
}

/// Rejects an empty plan: a delete with an image is never skipped.
#[test]
fn a_dropped_row_is_restored() {
    for row in clockless_rows() {
        let (catalog, _dir) = empty_catalog();
        assert_eq!(
            plan(&[altered(&row.delete, &row.first)], &catalog),
            Some(vec![encoded(&row.first)]),
            "{}",
            row.kind
        );
    }
}

/// Rejects two reversals of one name, and rejects a delete of the new row
/// that leaves the old one out.
#[test]
fn a_row_dropped_and_created_again_is_restored_once() {
    for row in clockless_rows() {
        let (catalog, _dir) = empty_catalog();
        store(&row.second, &catalog);
        let objects = [
            altered(&row.delete, &row.first),
            altered(&row.second, &row.first),
        ];
        assert_eq!(
            plan(&objects, &catalog),
            Some(vec![encoded(&row.first)]),
            "{}",
            row.kind
        );
    }
}

/// Rejects a reversal for a row the block both created and dropped.
#[test]
fn a_row_created_and_dropped_needs_no_reversal() {
    for row in clockless_rows() {
        let (catalog, _dir) = empty_catalog();
        assert_eq!(
            plan(&[created(&row.first), created(&row.delete)], &catalog),
            Some(Vec::new()),
            "{}",
            row.kind
        );
    }
}

/// Rejects a plan that removes or overwrites a row another DDL wrote after
/// the finalize.
#[test]
fn a_row_changed_after_the_finalize_is_left_alone() {
    for row in clockless_rows() {
        let (catalog, _dir) = empty_catalog();
        assert_eq!(
            plan(&[created(&row.first)], &catalog),
            None,
            "{}: dropped by another DDL",
            row.kind
        );
        store(&row.second, &catalog);
        assert_eq!(
            plan(&[created(&row.first)], &catalog),
            None,
            "{}: replaced by another DDL",
            row.kind
        );
        assert_eq!(
            plan(&[altered(&row.delete, &row.first)], &catalog),
            None,
            "{}: created again by another DDL",
            row.kind
        );
    }
}

/// Rejects success for a reversal the applier did not apply.
#[test]
fn an_unapplied_reversal_is_reported() {
    for row in clockless_rows() {
        let (catalog, _dir) = empty_catalog();
        assert!(
            verify_applied(&row.delete, &catalog).is_ok(),
            "{}",
            row.kind
        );
        assert!(
            verify_applied(&row.first, &catalog).is_err(),
            "{}",
            row.kind
        );
        store(&row.second, &catalog);
        assert!(
            verify_applied(&row.delete, &catalog).is_err(),
            "{}",
            row.kind
        );
        assert!(
            verify_applied(&row.first, &catalog).is_err(),
            "{}",
            row.kind
        );
        assert!(
            verify_applied(&row.second, &catalog).is_ok(),
            "{}",
            row.kind
        );
    }
}

/// Rejects first-mention order for a policy: it is then installed before the
/// columns its predicate names are back.
#[test]
fn a_policy_is_restored_after_its_collection() {
    let (catalog, _dir) = empty_catalog();
    let policy = rls_policy("x", "a = 1");
    let before = StoredCollection::stamped_for_test(7, "orders", "alice");
    let mut after = before.clone();
    after.descriptor_version += 1;
    catalog
        .put_collection(DatabaseId::DEFAULT, &after)
        .expect("store collection");
    let restored = CatalogEntry::PutCollection(Box::new(before));
    let objects = [
        altered(
            &CatalogEntry::DeleteRlsPolicy {
                tenant_id: 7,
                collection: "3/orders".into(),
                name: "x".into(),
            },
            &policy,
        ),
        altered(&CatalogEntry::PutCollection(Box::new(after)), &restored),
    ];
    assert_eq!(
        plan(&objects, &catalog),
        Some(vec![encoded(&restored), encoded(&policy)])
    );
}

/// Rejects a silent skip of a streaming view.
#[test]
fn a_streaming_view_refuses_the_plan() {
    let (catalog, _dir) = empty_catalog();
    for entry in streaming_view() {
        assert_eq!(plan(&[created(&entry)], &catalog), None);
    }
}
