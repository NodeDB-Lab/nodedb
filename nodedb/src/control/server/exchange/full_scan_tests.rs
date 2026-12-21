use std::sync::Arc;

use super::*;
use crate::bridge::dispatch::Dispatcher;
use crate::control::security::catalog::StoredCollection;
use crate::wal::WalManager;

const TENANT: TenantId = TenantId::new(7);
const DB: DatabaseId = DatabaseId::DEFAULT;

fn test_state() -> (Arc<SharedState>, tempfile::TempDir) {
    let directory = tempfile::tempdir().expect("create full-scan test directory");
    let wal = Arc::new(
        WalManager::open_for_testing(&directory.path().join("full_scan.wal"))
            .expect("open full-scan test WAL"),
    );
    let (dispatcher, _data_sides) = Dispatcher::new(2, 64);
    let state = SharedState::new(dispatcher, wal).expect("construct full-scan state");
    (state, directory)
}

/// A build side resolves straight from the authoritative catalog row, with
/// no planner or cache in between, to an unbounded scan of every row under
/// the side's filters: the gather then reads every vShard.
#[test]
fn build_side_resolves_from_the_catalog_to_a_complete_scan() {
    let (state, _dir) = test_state();
    state
        .credentials
        .catalog()
        .put_collection(
            DB,
            &StoredCollection::stamped_for_test(TENANT.as_u64(), "orders", "tester"),
        )
        .expect("persist collection");
    let plan = require_full_scan_plan(&state, DB, TENANT, ScanSide::join_side("orders", &[], &[]))
        .expect("an existing collection resolves");
    let PhysicalPlan::Document(DocumentOp::Scan {
        collection, limit, ..
    }) = plan
    else {
        panic!("expected a document scan, got {plan:?}");
    };
    assert_eq!(collection.as_str(), "orders");
    assert_eq!(limit, COMPLETE_SCAN);
}

/// A collection the catalog does not hold is a typed error, never a
/// by-name scan of one core's part of it.
#[test]
fn nonexistent_build_side_is_collection_not_found() {
    let (state, _dir) = test_state();
    let error =
        require_full_scan_plan(&state, DB, TENANT, ScanSide::join_side("missing", &[], &[]))
            .expect_err("a missing collection must not resolve");
    assert!(
        matches!(&error, crate::Error::CollectionNotFound { collection, .. } if collection == "missing"),
        "{error:?}"
    );
    // The lenient builder the read-set capture uses still answers `None`.
    assert!(
        full_scan_plan_for_collection(&state, DB, TENANT, ScanSide::read_set_only("missing"))
            .expect("lookup")
            .is_none()
    );
}

/// A read-set capture of a collection the catalog does not hold records
/// an absence read: a document scan of the bare name, never nothing.
#[test]
fn read_set_capture_of_a_missing_collection_is_an_absence_read() {
    let (state, _dir) = test_state();
    let plan = read_set_scan_plan(&state, DB, TENANT, ScanSide::read_set_only("missing"))
        .expect("an absent collection still yields a capture");
    let PhysicalPlan::Document(DocumentOp::Scan { collection, .. }) = &plan else {
        panic!("expected a document scan, got {plan:?}");
    };
    assert_eq!(collection.as_str(), "missing");

    state
        .credentials
        .catalog()
        .put_collection(
            DB,
            &StoredCollection::stamped_for_test(TENANT.as_u64(), "present", "tester"),
        )
        .expect("persist collection");
    let present = read_set_scan_plan(&state, DB, TENANT, ScanSide::read_set_only("present"))
        .expect("an existing collection resolves");
    assert!(matches!(
        present,
        PhysicalPlan::Document(DocumentOp::Scan { .. })
    ));
}

/// A collection dropped after planning is `CollectionDeactivated`, never a
/// scan of its soft-deleted rows.
#[test]
fn soft_deleted_build_side_is_collection_deactivated() {
    let (state, _dir) = test_state();
    let mut dropped = StoredCollection::stamped_for_test(TENANT.as_u64(), "gone", "tester");
    dropped.is_active = false;
    state
        .credentials
        .catalog()
        .put_collection(DB, &dropped)
        .expect("persist collection");
    let error = require_full_scan_plan(&state, DB, TENANT, ScanSide::join_side("gone", &[], &[]))
        .expect_err("a dropped collection must not resolve");
    assert!(
        matches!(
            error,
            crate::Error::CollectionDeactivated {
                retention_expires_at_ns: u64::MAX,
                ..
            }
        ),
        "{error:?}"
    );
}
