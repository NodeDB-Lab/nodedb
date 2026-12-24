// SPDX-License-Identifier: BUSL-1.1

use super::*;
use crate::bridge::dispatch::Dispatcher;
use crate::wal::WalManager;

fn shared_state(dir: &tempfile::TempDir) -> Arc<SharedState> {
    let wal =
        Arc::new(WalManager::open_for_testing(&dir.path().join("check-index.wal")).expect("wal"));
    let (dispatcher, _data_sides) = Dispatcher::new(1, 64);
    SharedState::new(dispatcher, wal).expect("state")
}

fn put(state: &SharedState, name: &str, checks: &[(&str, bool)]) {
    let mut stored = StoredCollection::stamped_for_test(1, name, "owner");
    stored.check_constraints = checks
        .iter()
        .enumerate()
        .map(|(at, (check_sql, has_subquery))| CheckConstraintDef {
            name: format!("c{at}"),
            check_sql: (*check_sql).into(),
            has_subquery: *has_subquery,
        })
        .collect();
    state
        .credentials
        .catalog()
        .put_collection(DatabaseId::DEFAULT, &stored)
        .expect("put collection");
}

fn names(state: &SharedState, tenant: u64, collection: &str) -> Vec<String> {
    subquery_checks(
        state,
        DatabaseId::DEFAULT,
        TenantId::new(tenant),
        collection,
    )
    .expect("read")
    .map(|checks| checks.iter().map(|check| check.name.clone()).collect())
    .unwrap_or_default()
}

/// Wrong value: `[c0]`, a simple `CHECK` the Data Plane judges alone.
/// Mutation that turns it red: drop the `has_subquery` filter.
#[test]
fn only_subquery_checks_of_the_tenants_collection_are_listed() {
    let dir = tempfile::tempdir().expect("tempdir");
    let state = shared_state(&dir);
    put(
        &state,
        "orders",
        &[
            ("qty > 0", false),
            ("NEW.code IN (SELECT code FROM refs)", true),
        ],
    );
    put(&state, "plain", &[("qty > 0", false)]);

    assert_eq!(names(&state, 1, "orders"), vec!["c1".to_string()]);
    assert!(names(&state, 1, "plain").is_empty());
    assert!(names(&state, 1, "absent").is_empty());
    assert!(names(&state, 2, "orders").is_empty());
}

/// Wrong value: an empty list after the DDL. Mutation that turns it red:
/// answer the cached set whatever its schema version is.
#[test]
fn a_schema_change_derives_the_set_again() {
    let dir = tempfile::tempdir().expect("tempdir");
    let state = shared_state(&dir);
    put(&state, "orders", &[]);
    assert!(names(&state, 1, "orders").is_empty());

    put(
        &state,
        "orders",
        &[("NEW.code IN (SELECT code FROM refs)", true)],
    );
    state.schema_version.bump();
    assert_eq!(names(&state, 1, "orders"), vec!["c0".to_string()]);
}

/// A stored form no write can judge stays listed with its reason, so its
/// writes are refused. Mutation that turns it red: skip a check that does not
/// lower.
#[test]
fn a_check_that_does_not_lower_stays_listed() {
    let dir = tempfile::tempdir().expect("tempdir");
    let state = shared_state(&dir);
    put(&state, "orders", &[("EXISTS (SELECT 1 FROM refs)", true)]);
    let checks = subquery_checks(&state, DatabaseId::DEFAULT, TenantId::new(1), "orders")
        .expect("read")
        .expect("listed");
    assert!(checks[0].subquery.is_err());
}
