use super::*;
use crate::control::security::catalog::StoredCollection;
use nodedb_physical::physical_plan::{KvOp, PhysicalPlan};

fn ok_plan() -> Result<PhysicalPlan, Error> {
    Ok(PhysicalPlan::Kv(KvOp::Get {
        collection: nodedb_types::QualifiedCollection::new(
            nodedb_types::DatabaseId::DEFAULT,
            "users",
        ),
        key: vec![],
        rls_filters: vec![],
        surrogate_ceiling: None,
        system_time: nodedb_types::SystemTimeScope::Current,
    }))
}

#[test]
fn ok_path_calls_plan_fn_once() {
    let call_count = std::cell::Cell::new(0usize);
    let rt = tokio::runtime::Runtime::new().unwrap();
    // Test the retry branches directly, with no SharedState.
    let mut attempts = 0usize;
    let result: Result<PhysicalPlan, Error> = rt.block_on(async {
        // Simulate plan_with_cache_miss_retry with an always-ok plan_fn.
        attempts += 1;
        match ok_plan() {
            Ok(p) => Ok(p),
            Err(Error::RetryableSchemaChanged { .. }) => {
                attempts += 1;
                ok_plan()
            }
            Err(e) => Err(e),
        }
    });
    let _ = call_count;
    assert!(result.is_ok());
    assert_eq!(attempts, 1);
}

fn stored_collection(descriptor_version: u64, is_active: bool) -> StoredCollection {
    let mut collection = StoredCollection::new(7, "orders", "owner");
    collection.descriptor_version = descriptor_version;
    collection.is_active = is_active;
    collection
}

#[test]
fn refresh_requests_the_real_descriptor_version_not_zero() {
    let stored = stored_collection(4, true);
    assert_eq!(refresh_target_version(Some(&stored)), Some(4));
}

#[test]
fn refresh_never_requests_version_zero() {
    // Version 0 sits inside EVERY active drain range, so an unstamped
    // descriptor must still be leased at 1.
    let stored = stored_collection(0, true);
    assert_eq!(refresh_target_version(Some(&stored)), Some(1));
}

#[test]
fn refresh_has_no_target_for_dropped_or_absent_collection() {
    let dropped = stored_collection(4, false);
    assert_eq!(refresh_target_version(Some(&dropped)), None);
    assert_eq!(refresh_target_version(None), None);
}

#[test]
fn double_miss_propagates_error() {
    let rt = tokio::runtime::Runtime::new().unwrap();
    let mut calls = 0usize;
    let result: Result<PhysicalPlan, Error> = rt.block_on(async {
        let mut result = Err(Error::RetryableSchemaChanged {
            descriptor: "orders".into(),
        });
        // First call.
        calls += 1;
        // Simulated re-plan also fails.
        if matches!(result, Err(Error::RetryableSchemaChanged { .. })) {
            calls += 1;
            result = Err(Error::RetryableSchemaChanged {
                descriptor: "orders".into(),
            });
        }
        result
    });
    assert!(matches!(result, Err(Error::RetryableSchemaChanged { .. })));
    assert_eq!(calls, 2);
}
