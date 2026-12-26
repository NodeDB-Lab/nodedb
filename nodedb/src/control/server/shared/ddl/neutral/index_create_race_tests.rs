// SPDX-License-Identifier: BUSL-1.1

//! Two creates of one index name with different definitions and owners.
//!
//! Both statements pass their early name check before either commits. The
//! record, its owner and the engine state must all belong to the winner.

use std::sync::{Arc, Mutex, PoisonError};

use nodedb_physical::physical_plan::{KvOp, PhysicalPlan, VectorOp};

use crate::control::cluster::test_one_node::{OneNodeCluster, boot_with_core};
use crate::control::security::catalog::IndexKind;
use crate::control::server::shared::ddl::index_registry::propose_index_removal;
use crate::control::state::test_core::acknowledge_and_observe;
use crate::types::{DatabaseId, TenantId};

use super::create_race_tests::{DUPLICATE, race_pair, run};

type Seen = Arc<Mutex<Vec<PhysicalPlan>>>;

/// A one-node cluster whose core records every plan it gets.
async fn recording_cluster() -> (OneNodeCluster, Seen) {
    let seen = Seen::default();
    let sink = Arc::clone(&seen);
    let cluster = boot_with_core(
        |_| {},
        move |state, side| {
            tokio::spawn(acknowledge_and_observe(state, side, move |plan| {
                sink.lock()
                    .unwrap_or_else(PoisonError::into_inner)
                    .push(plan.clone());
            }))
        },
    )
    .await;
    (cluster, seen)
}

/// The winner's position in a pair of outcomes. The loser is a duplicate.
fn winner(outcomes: &(Result<(), String>, Result<(), String>)) -> usize {
    let (index, refused) = match outcomes {
        (Ok(()), Err(refused)) => (0, refused),
        (Err(refused), Ok(())) => (1, refused),
        other => panic!("exactly one create must win: {other:?}"),
    };
    assert!(
        DUPLICATE.iter().any(|code| refused.starts_with(code)),
        "{refused}"
    );
    index
}

fn owner_of(cluster: &OneNodeCluster, kind: IndexKind, name: &str) -> Option<String> {
    cluster.state.permissions.get_owner(
        kind.owner_object_type(),
        DatabaseId::DEFAULT.as_u64(),
        TenantId::new(1),
        name,
    )
}

/// The loser's sort order never reaches the engine, and the owner is the
/// winner.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn the_loser_of_a_sorted_index_race_leaves_the_tree_and_the_owner_alone() {
    let (cluster, seen) = recording_cluster().await;
    let state = Arc::clone(&cluster.state);
    run(
        &state,
        "CREATE COLLECTION race_kv (id TEXT PRIMARY KEY, score INT, age INT) WITH (engine='kv')",
    )
    .await
    .expect("setup");

    let outcomes = race_pair(
        &state,
        (
            "ann",
            "CREATE SORTED INDEX race_r ON race_kv (score DESC) KEY id",
        ),
        (
            "ben",
            "CREATE SORTED INDEX race_r ON race_kv (age ASC) KEY id",
        ),
    )
    .await;
    let index = winner(&outcomes);
    let record = state
        .credentials
        .catalog()
        .get_index_record(DatabaseId::DEFAULT.as_u64(), 1, "race_r")
        .expect("read record")
        .expect("the winner's record");
    let owner = owner_of(&cluster, IndexKind::Sorted, "race_r");
    let registered: Vec<String> = seen
        .lock()
        .unwrap_or_else(PoisonError::into_inner)
        .iter()
        .filter_map(|plan| match plan {
            PhysicalPlan::Kv(KvOp::RegisterSortedIndex { sort_columns, .. }) => {
                Some(sort_columns[0].0.clone())
            }
            _ => None,
        })
        .collect();
    drop(state);
    cluster.shutdown().await;

    let column = ["score", "age"][index];
    assert_eq!(record.fields, [column]);
    assert_eq!(owner.as_deref(), Some(["ann", "ben"][index]));
    assert!(!registered.is_empty(), "the winner builds its tree");
    assert!(
        registered.iter().all(|sorted_by| sorted_by == column),
        "the engine saw {registered:?}, the catalog says {column}"
    );
}

/// The engine ends on the winner's parameters, and the owner is the winner.
/// A loser's parameters can reach the engine before its create is refused.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn the_loser_of_a_vector_index_race_leaves_the_parameters_and_the_owner_alone() {
    let (cluster, seen) = recording_cluster().await;
    let state = Arc::clone(&cluster.state);
    run(
        &state,
        "CREATE COLLECTION race_vec (id TEXT PRIMARY KEY, embedding VECTOR(4))",
    )
    .await
    .expect("setup");

    let outcomes = race_pair(
        &state,
        (
            "ann",
            "CREATE VECTOR INDEX race_vi ON race_vec (embedding) METRIC cosine DIM 4",
        ),
        (
            "ben",
            "CREATE VECTOR INDEX race_vi ON race_vec (embedding) METRIC l2 DIM 4",
        ),
    )
    .await;
    let index = winner(&outcomes);
    let stored = state
        .credentials
        .catalog()
        .get_vector_index_params(DatabaseId::DEFAULT.as_u64(), 1, "race_vec", "embedding")
        .expect("read parameters")
        .expect("the winner's parameters");
    let owner = owner_of(&cluster, IndexKind::Vector, "race_vi");
    let installed: Vec<String> = seen
        .lock()
        .unwrap_or_else(PoisonError::into_inner)
        .iter()
        .filter_map(|plan| match plan {
            PhysicalPlan::Vector(VectorOp::SetParams { metric, .. }) => Some(metric.clone()),
            _ => None,
        })
        .collect();
    drop(state);
    cluster.shutdown().await;

    let metric = ["cosine", "l2"][index];
    assert_eq!(stored.metric, metric);
    assert_eq!(owner.as_deref(), Some(["ann", "ben"][index]));
    assert_eq!(
        installed.last().map(String::as_str),
        Some(metric),
        "the engine saw {installed:?}, the catalog says {metric}"
    );
}

/// A loser that reaches the engine after the winner committed puts the
/// winner's parameters back.
#[cfg(feature = "failpoints")]
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_late_loser_of_a_vector_index_race_restores_the_winners_parameters() {
    use crate::fail_point::{FailAction, FailGuard};

    let (cluster, seen) = recording_cluster().await;
    let state = Arc::clone(&cluster.state);
    run(
        &state,
        "CREATE COLLECTION late_vec (id TEXT PRIMARY KEY, embedding VECTOR(4))",
    )
    .await
    .expect("setup");
    let dir = tempfile::tempdir().expect("create test directory");
    let release = dir.path().join("release");
    let armed = FailGuard::install(
        "ddl::vector_index::before_preflight",
        FailAction::WaitForFile(release.clone()),
    );
    let loser = tokio::spawn({
        let state = Arc::clone(&state);
        async move {
            run(
                &state,
                "CREATE VECTOR INDEX late_vi ON late_vec (embedding) METRIC l2 DIM 4",
            )
            .await
        }
    });
    while !release.with_extension("parked").exists() {
        tokio::time::sleep(std::time::Duration::from_millis(10)).await;
    }
    drop(armed);
    run(
        &state,
        "CREATE VECTOR INDEX late_vi ON late_vec (embedding) METRIC cosine DIM 4",
    )
    .await
    .expect("the winner");
    std::fs::write(&release, b"").expect("release the loser");
    loser
        .await
        .expect("loser task")
        .expect_err("the name is taken");
    let installed: Vec<String> = seen
        .lock()
        .unwrap_or_else(PoisonError::into_inner)
        .iter()
        .filter_map(|plan| match plan {
            PhysicalPlan::Vector(VectorOp::SetParams { metric, .. }) => Some(metric.clone()),
            _ => None,
        })
        .collect();
    drop(state);
    cluster.shutdown().await;

    assert!(
        installed.iter().any(|metric| metric == "l2"),
        "{installed:?}"
    );
    assert_eq!(
        installed.last().map(String::as_str),
        Some("cosine"),
        "the engine saw {installed:?}"
    );
}

/// A drop takes the record and the owner row together, and only while the
/// record is still the index the caller means.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn an_index_removal_takes_the_record_and_its_owner_or_neither() {
    let (cluster, _seen) = recording_cluster().await;
    let state = Arc::clone(&cluster.state);
    for statement in [
        "CREATE COLLECTION race_sp (id TEXT PRIMARY KEY, terms TEXT)",
        "CREATE SPARSE INDEX race_spi ON race_sp(terms)",
    ] {
        run(&state, statement).await.expect("setup");
    }
    let held = || {
        let record = state
            .credentials
            .catalog()
            .get_index_record(DatabaseId::DEFAULT.as_u64(), 1, "race_spi")
            .expect("read record");
        let owner = owner_of(&cluster, IndexKind::Sparse, "race_spi");
        (record.is_some(), owner.is_some())
    };
    let remove = |ours: bool| {
        propose_index_removal(
            &state,
            DatabaseId::DEFAULT,
            TenantId::new(1),
            "race_spi",
            move |_| ours,
        )
    };

    let kept = remove(false).await.expect("removal");
    let after_refusal = held();
    let removed = remove(true).await.expect("removal");
    let after_removal = held();
    drop(state);
    cluster.shutdown().await;

    assert!(!kept);
    assert_eq!(after_refusal, (true, true));
    assert!(removed);
    assert_eq!(after_removal, (false, false));
}
