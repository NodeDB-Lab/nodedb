use std::sync::Arc;
use std::sync::atomic::Ordering;

use nodedb_types::sync::wire::ack_status::AckStatus;

use super::*;
use crate::bridge::dispatch::Dispatcher;
use crate::control::array_sync::OriginApplyEngine;
use crate::control::security::identity::{AuthMethod, AuthenticatedIdentity, Permission};
use crate::control::state::SharedState;
use crate::types::{DatabaseId, TenantId};
use crate::wal::WalManager;

const ARRAY: &str = "advisory-array";
const TENANT: u64 = 7;

fn inbound_with_opposite_permission(
    permission: Permission,
) -> (OriginArrayInbound, Arc<SharedState>, tempfile::TempDir) {
    let directory = tempfile::tempdir().expect("create advisory test directory");
    let wal = Arc::new(
        WalManager::open_for_testing(&directory.path().join("advisory.wal"))
            .expect("open advisory test WAL"),
    );
    let (dispatcher, _data_sides) = Dispatcher::new(1, 64);
    let shared = SharedState::new(dispatcher, wal).expect("construct advisory test state");
    let identity = AuthenticatedIdentity::new_regular(
        1,
        "advisory-user",
        TenantId::new(TENANT),
        AuthMethod::Trust,
        vec![],
        Some(DatabaseId::DEFAULT),
        AuthenticatedIdentity::default_database_set(false),
    );
    shared
        .permissions
        .grant(
            &format!("collection:0:{TENANT}:{ARRAY}"),
            "user:advisory-user",
            permission,
            "test",
            None,
        )
        .expect("grant opposite advisory permission");
    let engine = Arc::new(OriginApplyEngine::new(
        Arc::clone(&shared.array_sync_schemas),
        Arc::clone(&shared.array_sync_op_log),
    ));
    let inbound = OriginArrayInbound::new(
        engine,
        Arc::clone(&shared.array_sync_schemas),
        Arc::clone(&shared),
        identity,
    );
    (inbound, shared, directory)
}

#[tokio::test]
async fn ack_with_only_read_permission_rejects_before_ack_registry_mutation() {
    let (inbound, shared, _directory) = inbound_with_opposite_permission(Permission::Read);
    let msg = ArrayAckMsg {
        array: ARRAY.to_owned(),
        replica_id: 42,
        ack_hlc_bytes: Hlc::ZERO.to_bytes(),
        applied_seq: 0,
        status: AckStatus::Applied,
    };

    let rejection = inbound
        .handle_ack(&msg)
        .expect_err("read permission must not authorize ack mutation");

    assert_eq!(
        rejection.reason,
        nodedb_types::sync::wire::array::ArrayRejectReason::PermissionDenied
    );
    assert_eq!(rejection.request, ArrayAdvisoryKind::Ack);
    assert_eq!(rejection.array, ARRAY);
    assert_eq!(rejection.request_id, None);
    assert_eq!(
        shared
            .array_ack_registry
            .min_ack_hlc_in_database(DatabaseId::DEFAULT, TENANT, ARRAY,),
        None,
        "denied ack must not populate the persistent ack cache"
    );
}

#[tokio::test]
async fn catchup_with_only_write_permission_rejects_before_cursor_or_delivery_changes() {
    let (inbound, shared, _directory) = inbound_with_opposite_permission(Permission::Write);
    let session_id = "denied-catchup";
    let mut delivery = shared.array_delivery.register(session_id.to_owned());
    let sessions_registered = shared
        .array_delivery
        .sessions_registered
        .load(Ordering::Relaxed);
    let frames_dropped = shared.array_delivery.frames_dropped.load(Ordering::Relaxed);
    let msg = ArrayCatchupRequestMsg {
        array: ARRAY.to_owned(),
        from_hlc_bytes: Hlc::ZERO.to_bytes(),
        request_id: 77,
    };

    let rejection = inbound
        .handle_catchup_request(&msg, session_id)
        .expect_err("write permission must not authorize catchup reads");

    assert_eq!(
        rejection.reason,
        nodedb_types::sync::wire::array::ArrayRejectReason::PermissionDenied
    );
    assert_eq!(rejection.request, ArrayAdvisoryKind::CatchupRequest);
    assert_eq!(rejection.array, ARRAY);
    assert_eq!(rejection.request_id, Some(77));
    assert!(
        shared
            .array_subscriber_cursors
            .get_in_database(session_id, DatabaseId::DEFAULT, TENANT, ARRAY)
            .is_none(),
        "denied catchup must not register a subscriber cursor"
    );
    assert!(
        delivery.try_recv().is_err(),
        "denied catchup must not enqueue delivery"
    );
    assert_eq!(
        shared
            .array_delivery
            .sessions_registered
            .load(Ordering::Relaxed),
        sessions_registered,
        "denied catchup must not alter delivery registration"
    );
    assert_eq!(
        shared.array_delivery.frames_dropped.load(Ordering::Relaxed),
        frames_dropped,
        "denied catchup must not alter delivery backpressure state"
    );
}

#[tokio::test]
async fn catchup_for_absent_array_returns_advisory_refusal_with_request_id() {
    let (inbound, shared, _directory) = inbound_with_opposite_permission(Permission::Read);
    let session_id = "absent-catchup";
    let mut delivery = shared.array_delivery.register(session_id.to_owned());
    let msg = ArrayCatchupRequestMsg {
        array: ARRAY.to_owned(),
        from_hlc_bytes: Hlc::ZERO.to_bytes(),
        request_id: 88,
    };

    let refusal = inbound
        .handle_catchup_request(&msg, session_id)
        .expect_err("absent array must return advisory refusal");

    assert_eq!(refusal.array, ARRAY);
    assert_eq!(refusal.request, ArrayAdvisoryKind::CatchupRequest);
    assert_eq!(refusal.reason, ArrayRejectReason::ArrayUnknown);
    assert_eq!(refusal.request_id, Some(88));
    assert!(delivery.try_recv().is_err());
}

#[test]
fn ack_with_out_of_range_hlc_draws_shape_invalid() {
    let (inbound, _shared, _directory) = inbound_with_opposite_permission(Permission::Write);
    let invalid_hlc = Hlc {
        physical_ms: nodedb_array::sync::hlc::MAX_PHYSICAL_MS + 1,
        logical: 0,
        replica_id: nodedb_array::sync::replica_id::ReplicaId(1),
    };
    let msg = ArrayAckMsg {
        array: ARRAY.to_owned(),
        replica_id: 1,
        ack_hlc_bytes: invalid_hlc.to_bytes(),
        applied_seq: 0,
        status: AckStatus::Applied,
    };
    let refusal = inbound
        .handle_ack(&msg)
        .expect_err("invalid ack HLC must draw refusal");
    assert_eq!(refusal.reason, ArrayRejectReason::ShapeInvalid);
    assert_eq!(refusal.request, ArrayAdvisoryKind::Ack);
}

#[test]
fn catchup_with_out_of_range_hlc_draws_shape_invalid() {
    let (inbound, _shared, _directory) = inbound_with_opposite_permission(Permission::Read);
    let invalid_hlc = Hlc {
        physical_ms: nodedb_array::sync::hlc::MAX_PHYSICAL_MS + 1,
        logical: 0,
        replica_id: nodedb_array::sync::replica_id::ReplicaId(1),
    };
    let msg = ArrayCatchupRequestMsg {
        array: ARRAY.to_owned(),
        from_hlc_bytes: invalid_hlc.to_bytes(),
        request_id: 99,
    };
    let refusal = inbound
        .handle_catchup_request(&msg, "invalid-hlc-session")
        .expect_err("invalid from_hlc must draw refusal");
    assert_eq!(refusal.reason, ArrayRejectReason::ShapeInvalid);
    assert_eq!(refusal.request, ArrayAdvisoryKind::CatchupRequest);
    assert_eq!(refusal.request_id, Some(99));
}
