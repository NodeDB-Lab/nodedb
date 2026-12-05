// SPDX-License-Identifier: BUSL-1.1

//! A detached post-apply core dispatch releases the node state at shutdown.

use std::sync::Arc;
use std::time::Duration;

use crate::bridge::dispatch::{CoreChannelDataSide, Dispatcher};
use crate::control::catalog_entry::entry::CatalogEntry;
use crate::control::security::catalog::StoredContinuousAggregate;
use crate::control::state::SharedState;
use crate::engine::timeseries::continuous_agg::{ContinuousAggregateDef, RefreshPolicy};
use crate::engine::timeseries::retention_policy::types::{RetentionPolicyDef, TierDef};
use crate::wal::WalManager;
use nodedb_types::StoredVectorIndexParams;

use super::{run_post_apply_async_side_effects, vector};

/// A node whose one core takes requests and never answers them. The data
/// sides stay alive so each enqueue succeeds.
fn node_with_a_silent_core(
    dir: &tempfile::TempDir,
) -> (Arc<SharedState>, Vec<CoreChannelDataSide>) {
    let wal = Arc::new(
        WalManager::open_for_testing(&dir.path().join("detached.wal")).expect("open the WAL"),
    );
    let (dispatcher, data_sides) = Dispatcher::new(1, 64);
    let shared = SharedState::new(dispatcher, wal).expect("build shared state");
    (shared, data_sides)
}

fn aggregate_def() -> ContinuousAggregateDef {
    ContinuousAggregateDef {
        database_id: 0,
        name: "hourly".into(),
        source: "metrics".into(),
        bucket_interval: "1h".into(),
        bucket_interval_ms: 3_600_000,
        group_by: Vec::new(),
        aggregates: Vec::new(),
        refresh_policy: RefreshPolicy::OnFlush,
        retention_period_ms: 0,
        stale: false,
        incarnation: nodedb_types::Hlc::ZERO,
    }
}

fn put_aggregate_entry() -> CatalogEntry {
    let def = aggregate_def();
    CatalogEntry::PutContinuousAggregate(Box::new(StoredContinuousAggregate {
        database_id: 0,
        tenant_id: 1,
        name: def.name.clone(),
        source: def.source.clone(),
        def_bytes: zerompk::to_msgpack_vec(&def).expect("encode the definition"),
        owner: "owner".into(),
        created_at: 0,
        descriptor_version: 1,
        modification_hlc: nodedb_types::Hlc::ZERO,
    }))
}

/// The dispatch holds the node state while the node runs, and releases it
/// once shutdown is signalled.
async fn assert_released_at_shutdown(shared: &Arc<SharedState>) {
    tokio::time::sleep(Duration::from_millis(50)).await;
    assert!(
        Arc::strong_count(shared) > 1,
        "the dispatch waits for the core's answer while the node runs"
    );
    shared.shutdown.signal();
    let released = tokio::time::timeout(Duration::from_secs(5), async {
        loop {
            if Arc::strong_count(shared) == 1 {
                break;
            }
            tokio::time::sleep(Duration::from_millis(5)).await;
        }
    })
    .await;
    assert!(
        released.is_ok(),
        "{} strong refs after shutdown",
        Arc::strong_count(shared)
    );
}

#[tokio::test]
async fn a_pending_aggregate_register_releases_the_node_at_shutdown() {
    let dir = tempfile::tempdir().expect("tempdir");
    let (shared, _data_sides) = node_with_a_silent_core(&dir);
    assert_eq!(Arc::strong_count(&shared), 1);

    run_post_apply_async_side_effects(put_aggregate_entry(), Arc::clone(&shared))
        .await
        .expect("post-apply");

    assert_released_at_shutdown(&shared).await;
}

#[tokio::test]
async fn a_pending_aggregate_unregister_releases_the_node_at_shutdown() {
    let dir = tempfile::tempdir().expect("tempdir");
    let (shared, _data_sides) = node_with_a_silent_core(&dir);

    let entry = CatalogEntry::DeleteContinuousAggregate {
        database_id: 0,
        tenant_id: 1,
        name: "hourly".into(),
        target_descriptor_version: 1,
        target_hlc: nodedb_types::Hlc::ZERO,
    };
    run_post_apply_async_side_effects(entry, Arc::clone(&shared))
        .await
        .expect("post-apply");

    assert_released_at_shutdown(&shared).await;
}

/// A policy with one downsample tier, which registers one aggregate.
fn tiered_policy() -> RetentionPolicyDef {
    let tier = |tier_index, resolution_ms| TierDef {
        tier_index,
        resolution_ms,
        aggregates: Vec::new(),
        retain_ms: 0,
        archive: None,
    };
    RetentionPolicyDef {
        database_id: 0,
        tenant_id: 1,
        name: "keep".into(),
        collection: "metrics".into(),
        tiers: vec![tier(0, 0), tier(1, 60_000)],
        auto_tier: false,
        enabled: true,
        eval_interval_ms: RetentionPolicyDef::DEFAULT_EVAL_INTERVAL_MS,
        owner: "owner".into(),
        created_at: 0,
    }
}

#[tokio::test]
async fn a_pending_tier_register_releases_the_node_at_shutdown() {
    let dir = tempfile::tempdir().expect("tempdir");
    let (shared, _data_sides) = node_with_a_silent_core(&dir);

    super::super::retention_policy::put(&tiered_policy(), &shared);

    assert_released_at_shutdown(&shared).await;
}

#[tokio::test]
async fn a_pending_tier_unregister_releases_the_node_at_shutdown() {
    let dir = tempfile::tempdir().expect("tempdir");
    let (shared, _data_sides) = node_with_a_silent_core(&dir);
    shared.retention_policy_registry.register(tiered_policy());

    super::super::retention_policy::delete(0, 1, "keep", &shared);

    assert_released_at_shutdown(&shared).await;
}

fn vector_params() -> StoredVectorIndexParams {
    StoredVectorIndexParams {
        database_id: 0,
        tenant_id: 1,
        collection: "documents".into(),
        field_name: "embedding".into(),
        dim: 4,
        metric: "l2".into(),
        m: 16,
        ef_construction: 200,
        index_type: "hnsw".into(),
        pq_m: 8,
        ivf_cells: 64,
        ivf_nprobe: 16,
        modification_hlc: nodedb_types::Hlc::ZERO,
    }
}

/// Shutdown arrives while the caller still waits on the first dispatch
/// deadline. The call fails and releases the node.
async fn assert_fails_at_early_shutdown(
    shared: &Arc<SharedState>,
    call: tokio::task::JoinHandle<crate::Result<()>>,
) {
    assert_released_at_shutdown(shared).await;
    let outcome = tokio::time::timeout(Duration::from_secs(5), call)
        .await
        .expect("the call returns before the dispatch deadline")
        .expect("the call does not panic");
    assert!(
        outcome.is_err(),
        "an unanswered change keeps its owed marker"
    );
}

#[tokio::test]
async fn a_vector_install_fails_at_a_shutdown_before_the_deadline() {
    let dir = tempfile::tempdir().expect("tempdir");
    let (shared, _data_sides) = node_with_a_silent_core(&dir);

    let call = tokio::spawn(vector::put_async(vector_params(), Arc::clone(&shared)));

    assert_fails_at_early_shutdown(&shared, call).await;
}

#[tokio::test]
async fn a_vector_drop_fails_at_a_shutdown_before_the_deadline() {
    let dir = tempfile::tempdir().expect("tempdir");
    let (shared, _data_sides) = node_with_a_silent_core(&dir);

    let call = tokio::spawn(vector::delete_async(
        0,
        1,
        "documents".into(),
        "embedding".into(),
        Arc::clone(&shared),
    ));

    assert_fails_at_early_shutdown(&shared, call).await;
}

/// The install outlives the dispatch deadline and waits for a silent core. The
/// clock is paused, so the deadline passes at once.
#[tokio::test(start_paused = true)]
async fn a_pending_vector_install_releases_the_node_at_shutdown() {
    let dir = tempfile::tempdir().expect("tempdir");
    let (shared, _data_sides) = node_with_a_silent_core(&dir);

    vector::put_async(vector_params(), Arc::clone(&shared))
        .await
        .expect("handed off after the deadline");

    assert_released_at_shutdown(&shared).await;
}

#[tokio::test(start_paused = true)]
async fn a_pending_vector_drop_releases_the_node_at_shutdown() {
    let dir = tempfile::tempdir().expect("tempdir");
    let (shared, _data_sides) = node_with_a_silent_core(&dir);

    vector::delete_async(
        0,
        1,
        "documents".into(),
        "embedding".into(),
        Arc::clone(&shared),
    )
    .await
    .expect("handed off after the deadline");

    assert_released_at_shutdown(&shared).await;
}
