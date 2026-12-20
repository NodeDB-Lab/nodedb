// SPDX-License-Identifier: BUSL-1.1

// Library code propagates errors; tests may unwrap.
#![cfg_attr(not(test), deny(clippy::unwrap_used))]

//! Shared helpers for integration tests.

pub mod array_sync;
pub mod booted_state;
pub mod calvin_resolve;
pub mod catalog_fixtures;
pub mod cluster_harness;
pub mod core_loop_runner;
#[cfg(feature = "failpoints")]
pub mod fail_point;
pub mod ilp_client;
pub mod insert_returning_engines;
pub mod jwks_fixture;
pub mod kv_rows;
pub mod native_harness;
pub mod occ_shuffle;
pub mod pgwire_auth_helpers;
pub mod pgwire_harness;
pub mod single_node;
pub mod sync_client;
mod sync_client_envelope;
mod sync_client_signed;
pub mod test_tracing;
pub mod tx_batch_helpers;
pub mod tx_commit;

use nodedb::event::cdc::event::CdcEvent;
use nodedb_types::DatabaseId;

/// Current time in milliseconds since UNIX epoch.
pub fn now_ms() -> u64 {
    std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .unwrap_or_default()
        .as_millis() as u64
}

/// Create a [`CdcEvent`] with sensible test defaults.
pub fn make_cdc_event(
    database_id: DatabaseId,
    seq: u64,
    partition: u32,
    collection: &str,
    op: &str,
) -> CdcEvent {
    CdcEvent {
        sequence: seq,
        partition,
        collection: collection.into(),
        op: op.into(),
        row_id: format!("r-{seq}"),
        event_time: now_ms(),
        lsn: seq * 10,
        index: seq * 10,
        epoch: 0,
        database_id,
        tenant_id: 1,
        new_value: Some(serde_json::json!({"id": seq})),
        old_value: None,
        new_value_mp: Default::default(),
        old_value_mp: Default::default(),
        schema_version: 0,
        field_diffs: None,
        system_time_ms: None,
        valid_time_ms: None,
        source: nodedb::event::EventSource::User,
    }
}
