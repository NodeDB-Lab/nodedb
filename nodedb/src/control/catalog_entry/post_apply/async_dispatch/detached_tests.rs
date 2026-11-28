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

use super::run_post_apply_async_side_effects;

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

#[tokio::test]
async fn a_pending_tier_register_releases_the_node_at_shutdown() {
    let dir = tempfile::tempdir().expect("tempdir");
    let (shared, _data_sides) = node_with_a_silent_core(&dir);

    let tier = |tier_index, resolution_ms| TierDef {
        tier_index,
        resolution_ms,
        aggregates: Vec::new(),
        retain_ms: 0,
        archive: None,
    };
    let policy = RetentionPolicyDef {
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
    };
    super::super::retention_policy::put(&policy, &shared);

    assert_released_at_shutdown(&shared).await;
}
