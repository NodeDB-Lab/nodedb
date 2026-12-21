use nodedb_array::sync::hlc::MAX_PHYSICAL_MS;
use nodedb_array::sync::replica_id::ReplicaId;

use super::*;
use crate::bridge::dispatch::Dispatcher;
use crate::control::security::identity::{AuthMethod, AuthenticatedIdentity, Role};
use crate::wal::WalManager;

#[tokio::test]
async fn handle_schema_with_out_of_range_hlc_draws_shape_invalid() {
    let dir = tempfile::tempdir().expect("tmpdir");
    let wal = Arc::new(WalManager::open_for_testing(&dir.path().join("schema.wal")).expect("wal"));
    let (dispatcher, _data_sides) = Dispatcher::new(1, 64);
    let shared = SharedState::new(dispatcher, wal).expect("shared state");
    let identity = AuthenticatedIdentity::new_regular(
        1,
        "schema-writer",
        TenantId::new(7),
        AuthMethod::Trust,
        vec![Role::ReadWrite],
        Some(DatabaseId::DEFAULT),
        AuthenticatedIdentity::default_database_set(false),
    );
    let engine = Arc::new(OriginApplyEngine::new(
        Arc::clone(&shared.array_sync_schemas),
        Arc::clone(&shared.array_sync_op_log),
    ));
    let inbound = OriginArrayInbound::new(
        engine,
        Arc::clone(&shared.array_sync_schemas),
        shared,
        identity,
    );
    let invalid_hlc = Hlc {
        physical_ms: MAX_PHYSICAL_MS + 1,
        logical: 0,
        replica_id: ReplicaId(1),
    };
    let msg = ArraySchemaSyncMsg {
        array: "arr".to_owned(),
        replica_id: 1,
        schema_hlc_bytes: invalid_hlc.to_bytes(),
        snapshot_payload: Vec::new(),
    };
    let reject = inbound
        .handle_schema(&msg)
        .await
        .expect_err("invalid schema HLC must reject");
    assert_eq!(reject.reason, ArrayRejectReason::ShapeInvalid);
}
