// SPDX-License-Identifier: BUSL-1.1

use super::*;

fn entry() -> CatalogEntry {
    CatalogEntry::DeleteSequence {
        database_id: 0,
        tenant_id: 1,
        name: "plan-create".to_string(),
        target_descriptor_version: 0,
        target_hlc: nodedb_types::Hlc::ZERO,
    }
}

#[test]
fn a_visible_name_plans_no_entry() {
    assert!(matches!(
        plan_create(vec![entry()], || Ok(true)),
        Plan::Taken
    ));
}

#[test]
fn a_free_name_plans_the_entry() {
    assert!(matches!(
        plan_create(vec![entry()], || Ok(false)),
        Plan::Build(_)
    ));
}

#[test]
fn a_failed_check_plans_no_entry_and_keeps_its_error() {
    let plan = plan_create(vec![entry()], || {
        Err(DdlError::new("XX000", "registry read"))
    });
    match plan {
        Plan::Refused(err) => assert_eq!(err.sqlstate, "XX000"),
        other => panic!("expected a refusal, got {other:?}"),
    }
}

fn sequence_entry(name: &str) -> CatalogEntry {
    let def = crate::control::security::catalog::sequence_types::StoredSequence::new(
        0,
        1,
        name.to_string(),
        "create_propose_test".to_string(),
    );
    CatalogEntry::PutSequence(Box::new(def))
}

/// The second create of one name is `Taken`, decided by the check that
/// runs inside the plan, and it leaves the first sequence untouched.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_second_create_of_one_name_is_taken_under_the_lock() {
    let cluster = crate::control::cluster::test_one_node::boot().await;
    let state = &cluster.state;
    let check = || {
        CreateGuard::new("sequence", "taken_seq", |state| {
            Ok(state.sequence_registry.exists(0, 1, "taken_seq"))
        })
    };

    let first = propose_if_free(state, sequence_entry("taken_seq"), check())
        .await
        .expect("first create");
    assert!(
        matches!(first, Created::Proposed(o) if o.is_replicated()),
        "{first:?}"
    );
    assert!(state.sequence_registry.exists(0, 1, "taken_seq"));

    let second = propose_if_free(state, sequence_entry("taken_seq"), check())
        .await
        .expect("second create");
    assert_eq!(second, Created::Taken);
    cluster.shutdown().await;
}

/// A refusal from the check reaches the caller and proposes nothing.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_failed_check_proposes_nothing() {
    let cluster = crate::control::cluster::test_one_node::boot().await;
    let state = &cluster.state;
    let refused = propose_if_free(
        state,
        sequence_entry("refused_seq"),
        CreateGuard::new("sequence", "refused_seq", |_| {
            Err(DdlError::new("XX000", "registry read"))
        }),
    )
    .await
    .expect_err("the check error is returned");
    assert_eq!(refused.sqlstate, "XX000");
    assert!(!state.sequence_registry.exists(0, 1, "refused_seq"));
    cluster.shutdown().await;
}
