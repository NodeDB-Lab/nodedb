use super::*;

use crate::bridge::dispatch::Dispatcher;
use crate::control::security::identity::{AuthMethod, AuthenticatedIdentity};
use crate::wal::WalManager;

/// An authenticated session on the default database.
fn array_session() -> SyncSession {
    let mut session = SyncSession::new("s".into());
    session.authenticated = true;
    session
        .tenant_id
        .get_or_insert(crate::types::TenantId::new(1));
    session
}

/// A frame naming another database, a stray `/`, or no array never reaches
/// the inbound engine. An ordinary name does.
#[tokio::test]
async fn an_array_frame_with_a_refused_name_is_rejected_before_the_engine() {
    let dir = tempfile::tempdir().expect("tmpdir");
    let (_shared, inbound) = reject_fixture::writer(dir.path(), reject_fixture::refuse_all());
    for array in ["", "7/grid", "a/b", "0/grid"] {
        let delta = SyncFrame::try_encode(
            SyncMessageType::ArrayDelta,
            &ArrayDeltaMsg {
                array: array.into(),
                // Not an op: only the name check can answer without a decode error.
                op_payload: vec![0xc1],
                producer_id: 0,
                epoch: 0,
                seq: 1,
            },
        )
        .expect("encode delta");
        let reply = dispatch_array_frame(&delta, &inbound, &array_session())
            .await
            .expect("a refused name must be answered");
        let body: ArrayRejectMsg = reply.decode_body().expect("decode reject");
        assert_eq!(body.reason, ArrayRejectReason::ShapeInvalid, "{array}");
        assert!(!body.detail.contains("decode error"), "{}", body.detail);

        let ack = SyncFrame::try_encode(
            SyncMessageType::ArrayAck,
            &ArrayAckMsg {
                array: array.into(),
                replica_id: 1,
                ack_hlc_bytes: [0; 18],
                applied_seq: 0,
                status: Default::default(),
            },
        )
        .expect("encode ack");
        let reply = dispatch_array_frame(&ack, &inbound, &array_session())
            .await
            .expect("a refused name must be answered");
        assert_eq!(reply.msg_type, SyncMessageType::ArrayAdvisoryRefused);
        let body: ArrayAdvisoryRefusedMsg = reply.decode_body().expect("decode refusal");
        assert_eq!(body.request, ArrayAdvisoryKind::Ack);
        assert_eq!(body.request_id, None);

        let catchup = SyncFrame::try_encode(
            SyncMessageType::ArrayCatchupRequest,
            &ArrayCatchupRequestMsg {
                array: array.into(),
                from_hlc_bytes: [0; 18],
                request_id: 12,
            },
        )
        .expect("encode catch-up");
        let reply = dispatch_array_frame(&catchup, &inbound, &array_session())
            .await
            .expect("a refused name must be answered");
        assert_eq!(reply.msg_type, SyncMessageType::ArrayAdvisoryRefused);
        let body: ArrayAdvisoryRefusedMsg = reply.decode_body().expect("decode refusal");
        assert_eq!(body.request, ArrayAdvisoryKind::CatchupRequest);
        assert_eq!(body.request_id, Some(12));
    }

    let unauthenticated = SyncSession::new("s".into());
    assert!(array_entry_refusal(&unauthenticated, "grid").is_some());
    assert!(array_entry_refusal(&array_session(), "Grid").is_none());
}

/// Regression guard for the tenant-isolation bug: `build_array_inbound`
/// must bind the inbound array engine to the tenant it is GIVEN, never a
/// hardcoded placeholder. The engine's tenant flows into every replicated
/// array write (`ReplicatedEntry`) and into
/// `ArrayId::in_database(tenant, database, array)`,
/// so a reverted-to-0 tenant here silently routes one tenant's array
/// writes under another. Building a real `SharedState` (no cluster) is
/// enough — the tenant threading is entirely local to this function.
#[tokio::test]
async fn build_array_inbound_binds_given_tenant_not_placeholder() {
    let dir = tempfile::tempdir().expect("tmpdir");
    let wal = Arc::new(
        WalManager::open_for_testing(&dir.path().join("test.wal")).expect("open test wal"),
    );
    let (dispatcher, _data_sides) = Dispatcher::new(1, 64);
    let shared = SharedState::new(dispatcher, wal).unwrap();

    // A deliberately non-zero, non-default tenant so a placeholder-0
    // regression is unmistakable.
    let tenant = crate::types::TenantId::new(7);
    let identity = AuthenticatedIdentity::new_regular(
        7,
        "array-writer",
        tenant,
        AuthMethod::ApiKey,
        Vec::new(),
        None,
        AuthenticatedIdentity::default_database_set(false),
    );
    let inbound = build_array_inbound(&Some(shared), identity.clone())
        .expect("SharedState present => engine built");
    assert_eq!(
        inbound.tenant_id(),
        tenant,
        "inbound array engine must bind the session tenant, not a placeholder"
    );
    assert_eq!(
        inbound.database_id(),
        crate::types::DatabaseId::DEFAULT,
        "an identity without an explicit database remains compatible with default"
    );

    // No SharedState (the no-op listener path) => no engine.
    assert!(build_array_inbound(&None, identity).is_none());

    drop(dir);
}

#[tokio::test]
async fn build_array_inbound_binds_non_default_session_database() {
    let dir = tempfile::tempdir().expect("tmpdir");
    let wal = Arc::new(
        WalManager::open_for_testing(&dir.path().join("test.wal")).expect("open test wal"),
    );
    let (dispatcher, _data_sides) = Dispatcher::new(1, 64);
    let shared = SharedState::new(dispatcher, wal).expect("shared state");
    let database_id = crate::types::DatabaseId::new(4_096);
    let identity = AuthenticatedIdentity::new_regular(
        8,
        "non-default-array-writer",
        crate::types::TenantId::new(8),
        AuthMethod::ApiKey,
        Vec::new(),
        Some(database_id),
        crate::control::security::identity::DatabaseSet::Some(smallvec::smallvec![database_id]),
    );

    let inbound =
        build_array_inbound(&Some(shared), identity).expect("SharedState present => engine built");
    assert_eq!(inbound.database_id(), database_id);
}

#[test]
fn unauthenticated_array_schema_and_delta_are_rejected_before_inbound_dispatch() {
    let delta = SyncFrame::try_encode(
        SyncMessageType::ArrayDelta,
        &ArrayDeltaMsg {
            array: "never-dispatched".into(),
            op_payload: vec![1, 2, 3],
            producer_id: 1,
            epoch: 1,
            seq: 1,
        },
    )
    .expect("encode delta");
    let schema = SyncFrame::try_encode(
        SyncMessageType::ArraySchema,
        &ArraySchemaSyncMsg {
            array: "never-dispatched".into(),
            replica_id: 1,
            schema_hlc_bytes: [1; 18],
            snapshot_payload: vec![1],
        },
    )
    .expect("encode schema");

    for frame in [&delta, &schema] {
        for (authenticated, identity_present) in [(false, false), (true, false)] {
            let reject = unauthenticated_array_reject(frame, authenticated, identity_present)
                .expect("unauthenticated array frame must be rejected before inbound dispatch");
            assert_eq!(reject.msg_type, SyncMessageType::ArrayReject);
            let body: ArrayRejectMsg = reject.decode_body().expect("decode rejection");
            assert_eq!(body.reason, ArrayRejectReason::Unauthenticated);
            assert_eq!(body.detail, "unauthenticated array frame");
            assert!(body.array.is_empty(), "rejection must remain bounded");
        }
        assert!(
            unauthenticated_array_reject(frame, true, true).is_none(),
            "a current authenticated identity must reach normal array dispatch"
        );
    }
}

#[tokio::test]
async fn an_undecodable_array_frame_draws_an_unattributed_shape_reject() {
    let dir = tempfile::tempdir().expect("tmpdir");
    let (_shared, inbound) = reject_fixture::writer(dir.path(), reject_fixture::refuse_all());
    for msg_type in [
        SyncMessageType::ArrayDelta,
        SyncMessageType::ArrayDeltaBatch,
        SyncMessageType::ArraySchema,
    ] {
        // 0xc1 is a reserved MessagePack byte: the frame parses, its body does not.
        let body = [0xc1_u8];
        let mut wire = vec![SyncFrame::FORMAT_VERSION, msg_type as u8];
        wire.extend_from_slice(&(body.len() as u32).to_le_bytes());
        wire.extend_from_slice(&crc32c::crc32c(&body).to_le_bytes());
        wire.extend_from_slice(&body);
        let frame = SyncFrame::from_bytes(&wire).expect("a well-formed frame");
        let reply = dispatch_array_frame(&frame, &inbound, &array_session())
            .await
            .expect("an undecodable frame must be answered");
        assert_eq!(reply.msg_type, SyncMessageType::ArrayReject);
        let body: ArrayRejectMsg = reply.decode_body().expect("decode reject");
        assert_eq!(body.reason, ArrayRejectReason::ShapeInvalid);
        assert_eq!(body.op_hlc_bytes, [0; 18]);
        assert!(body.array.is_empty());
    }
}

#[tokio::test]
async fn a_capacity_refused_delta_is_rejected_as_transient() {
    use nodedb_types::sync::wire::array::ArrayRejectClass;

    let dir = tempfile::tempdir().expect("tmpdir");
    let (_shared, inbound) = reject_fixture::writer(dir.path(), reject_fixture::refuse_all());
    let op = reject_fixture::delete_op(reject_fixture::ARRAY, 1, Hlc::ZERO);
    let frame = SyncFrame::try_encode(
        SyncMessageType::ArrayDelta,
        &ArrayDeltaMsg {
            array: reject_fixture::ARRAY.into(),
            op_payload: op_codec::encode_op(&op).expect("encode op"),
            producer_id: 0,
            epoch: 0,
            seq: 1,
        },
    )
    .expect("encode delta");

    let reply = dispatch_array_frame(&frame, &inbound, &array_session())
        .await
        .expect("a refused delta must be answered");
    assert_eq!(reply.msg_type, SyncMessageType::ArrayReject);
    let body: ArrayRejectMsg = reply.decode_body().expect("decode reject");
    assert_eq!(body.reason, ArrayRejectReason::EngineUnavailable);
    assert_eq!(body.class(), ArrayRejectClass::Transient);
    assert_eq!(body.op_hlc_bytes, op.header.hlc.to_bytes());
    assert_eq!(body.array, reject_fixture::ARRAY);
}

#[tokio::test]
async fn a_batch_reports_every_op_in_order_and_keeps_applying_after_a_reject() {
    use nodedb_types::sync::wire::array::{ArrayOpOutcome, ArrayOpResultsMsg};

    let dir = tempfile::tempdir().expect("tmpdir");
    let (_shared, inbound) =
        reject_fixture::writer(dir.path(), reject_fixture::admit_first_then_refuse());
    let applied = reject_fixture::delete_op(reject_fixture::ARRAY, 2, Hlc::ZERO);
    let unknown = reject_fixture::delete_op("no-such-array", 3, Hlc::ZERO);
    let refused = reject_fixture::delete_op(reject_fixture::ARRAY, 4, Hlc::ZERO);
    let too_new_schema =
        Hlc::new(nodedb_array::sync::hlc::MAX_PHYSICAL_MS, 0, ReplicaId(9)).expect("max hlc");
    let too_new = reject_fixture::delete_op(reject_fixture::ARRAY, 5, too_new_schema);
    let encode = |op: &ArrayOp| op_codec::encode_op(op).expect("encode op");
    let frame = SyncFrame::try_encode(
        SyncMessageType::ArrayDeltaBatch,
        &ArrayDeltaBatchMsg {
            array: reject_fixture::ARRAY.into(),
            op_payloads: vec![
                vec![0xc1],
                encode(&applied),
                encode(&unknown),
                encode(&refused),
                encode(&too_new),
            ],
        },
    )
    .expect("encode batch");

    let reply = dispatch_array_frame(&frame, &inbound, &array_session())
        .await
        .expect("a batch is always answered");
    assert_eq!(reply.msg_type, SyncMessageType::ArrayOpResults);
    let body: ArrayOpResultsMsg = reply.decode_body().expect("decode results");
    assert_eq!(body.array, reject_fixture::ARRAY);

    let observed: Vec<([u8; 18], Option<ArrayRejectReason>)> = body
        .results
        .iter()
        .map(|result| {
            let reason = match &result.outcome {
                ArrayOpOutcome::Applied | ArrayOpOutcome::Duplicate => None,
                ArrayOpOutcome::Rejected { reason, .. } => Some(*reason),
            };
            (result.op_hlc_bytes, reason)
        })
        .collect();
    assert_eq!(
        observed,
        vec![
            ([0; 18], Some(ArrayRejectReason::ShapeInvalid)),
            (applied.header.hlc.to_bytes(), None),
            // An op that names another array than its frame is malformed.
            (
                unknown.header.hlc.to_bytes(),
                Some(ArrayRejectReason::ShapeInvalid)
            ),
            (
                refused.header.hlc.to_bytes(),
                Some(ArrayRejectReason::EngineUnavailable)
            ),
            (
                too_new.header.hlc.to_bytes(),
                Some(ArrayRejectReason::SchemaTooNew)
            ),
        ]
    );
    assert_eq!(body.results[1].outcome, ArrayOpOutcome::Applied);
}

#[tokio::test]
async fn a_denied_ack_and_catch_up_draw_a_typed_advisory_refusal() {
    use nodedb_types::sync::wire::AckStatus;
    use nodedb_types::sync::wire::array::ArrayRejectClass;

    let dir = tempfile::tempdir().expect("tmpdir");
    let (_shared, inbound) = reject_fixture::no_permission(dir.path());
    let ack = SyncFrame::try_encode(
        SyncMessageType::ArrayAck,
        &ArrayAckMsg {
            array: reject_fixture::ARRAY.into(),
            replica_id: 3,
            ack_hlc_bytes: [0; 18],
            applied_seq: 0,
            status: AckStatus::Applied,
        },
    )
    .expect("encode ack");
    let catch_up = SyncFrame::try_encode(
        SyncMessageType::ArrayCatchupRequest,
        &ArrayCatchupRequestMsg {
            array: reject_fixture::ARRAY.into(),
            from_hlc_bytes: [0; 18],
            request_id: 55,
        },
    )
    .expect("encode catch-up");

    for (frame, request, expected_request_id) in [
        (&ack, ArrayAdvisoryKind::Ack, None),
        (&catch_up, ArrayAdvisoryKind::CatchupRequest, Some(55)),
    ] {
        let reply = dispatch_array_frame(frame, &inbound, &array_session())
            .await
            .expect("a denied advisory request must be answered");
        assert_eq!(
            reply.msg_type,
            SyncMessageType::ArrayAdvisoryRefused,
            "an advisory denial never travels as an ArrayReject"
        );
        let body: ArrayAdvisoryRefusedMsg = reply.decode_body().expect("decode refusal");
        assert_eq!(body.request, request);
        assert_eq!(body.array, reject_fixture::ARRAY);
        assert_eq!(body.reason, ArrayRejectReason::PermissionDenied);
        assert_eq!(body.request_id, expected_request_id);
        assert_eq!(body.class(), ArrayRejectClass::Permanent);
    }
}

#[tokio::test]
async fn a_catch_up_for_an_unknown_array_draws_a_schema_refusal() {
    let dir = tempfile::tempdir().expect("tmpdir");
    let (_shared, inbound) = reject_fixture::writer(dir.path(), reject_fixture::refuse_all());
    let frame = SyncFrame::try_encode(
        SyncMessageType::ArrayCatchupRequest,
        &ArrayCatchupRequestMsg {
            array: "no-such-array".into(),
            from_hlc_bytes: [0; 18],
            request_id: 88,
        },
    )
    .expect("encode catch-up");
    let reply = dispatch_array_frame(&frame, &inbound, &array_session())
        .await
        .expect("an unknown-array catch-up must be answered");
    assert_eq!(reply.msg_type, SyncMessageType::ArrayAdvisoryRefused);
    let body: ArrayAdvisoryRefusedMsg = reply.decode_body().expect("decode refusal");
    assert_eq!(body.request, ArrayAdvisoryKind::CatchupRequest);
    assert_eq!(body.reason, ArrayRejectReason::ArrayUnknown);
    assert_eq!(body.request_id, Some(88));
}

#[test]
fn an_unauthenticated_advisory_frame_draws_an_advisory_refusal() {
    let ack = SyncFrame::try_encode(
        SyncMessageType::ArrayAck,
        &ArrayAckMsg {
            array: "a".into(),
            replica_id: 1,
            ack_hlc_bytes: [0; 18],
            applied_seq: 0,
            status: nodedb_types::sync::wire::AckStatus::Applied,
        },
    )
    .expect("encode ack");
    let reply = unauthenticated_array_reject(&ack, false, false).expect("answered");
    assert_eq!(reply.msg_type, SyncMessageType::ArrayAdvisoryRefused);
    let body: ArrayAdvisoryRefusedMsg = reply.decode_body().expect("decode refusal");
    assert_eq!(body.reason, ArrayRejectReason::Unauthenticated);
    assert_eq!(body.request, ArrayAdvisoryKind::Ack);
    assert_eq!(body.request_id, None);
}

#[tokio::test]
async fn a_full_snapshot_buffer_is_rejected_as_transient() {
    use nodedb_array::sync::snapshot::{CoordRange, SnapshotHeader};
    use nodedb_types::sync::wire::array::ArrayRejectClass;

    let dir = tempfile::tempdir().expect("tmpdir");
    let (_shared, inbound) = reject_fixture::writer(dir.path(), reject_fixture::refuse_all());
    let header_frame = |ms: u64| {
        let header = SnapshotHeader {
            array: reject_fixture::ARRAY.into(),
            coord_range: CoordRange {
                lo: Vec::new(),
                hi: Vec::new(),
            },
            total_chunks: 1,
            snapshot_hlc: Hlc::new(ms, 0, ReplicaId(3)).expect("hlc"),
            schema_hlc: Hlc::ZERO,
        };
        SyncFrame::try_encode(
            SyncMessageType::ArraySnapshot,
            &ArraySnapshotMsg {
                array: reject_fixture::ARRAY.into(),
                header_payload: zerompk::to_msgpack_vec(&header).expect("encode header"),
            },
        )
        .expect("encode snapshot frame")
    };

    let mut ms = 1;
    let reject = loop {
        if let Some(reply) =
            dispatch_array_frame(&header_frame(ms), &inbound, &array_session()).await
        {
            break reply;
        }
        ms += 1;
        assert!(ms < 10_000, "the assembly cap must refuse a header");
    };
    let body: ArrayRejectMsg = reject.decode_body().expect("decode reject");
    assert_eq!(body.reason, ArrayRejectReason::SnapshotCapacity);
    assert_eq!(body.class(), ArrayRejectClass::Transient);
}

use nodedb_array::sync::hlc::Hlc;
use nodedb_array::sync::op::ArrayOp;
use nodedb_array::sync::op_codec;
use nodedb_array::sync::replica_id::ReplicaId;

/// An authenticated array writer whose Raft proposer is a test double.
mod reject_fixture {
    use std::path::Path;
    use std::sync::Arc;
    use std::sync::atomic::{AtomicUsize, Ordering};

    use nodedb_array::schema::ArraySchemaBuilder;
    use nodedb_array::schema::attr_spec::{AttrSpec, AttrType};
    use nodedb_array::schema::dim_spec::{DimSpec, DimType};
    use nodedb_array::sync::SchemaDoc;
    use nodedb_array::sync::hlc::{Hlc, HlcGenerator};
    use nodedb_array::sync::op::{ArrayOp, ArrayOpHeader, ArrayOpKind};
    use nodedb_array::sync::replica_id::ReplicaId;
    use nodedb_array::types::coord::value::CoordValue;
    use nodedb_array::types::domain::{Domain, DomainBound};

    use crate::bridge::dispatch::Dispatcher;
    use crate::control::array_sync::OriginArrayInbound;
    use crate::control::security::identity::{AuthMethod, AuthenticatedIdentity, Role};
    use crate::control::state::SharedState;
    use crate::control::wal_replication::{AppliedOutput, AsyncRaftProposer};
    use crate::types::{DatabaseId, TenantId};
    use crate::wal::WalManager;

    pub(super) const ARRAY: &str = "reject-class-array";
    const TENANT: u64 = 7;

    fn capacity_refusal() -> crate::Error {
        crate::Error::DispatchCapacity {
            scope: crate::DispatchCapacityScope::QueueFull {
                core_id: 0,
                capacity: 8,
            },
        }
    }

    /// A proposer that refuses every write at dispatch capacity.
    pub(super) fn refuse_all() -> Arc<AsyncRaftProposer> {
        Arc::new(|_vshard, _key, _bytes, _deadline| {
            Box::pin(async { Err::<AppliedOutput, _>(capacity_refusal()) })
        })
    }

    /// A proposer that applies the first write and refuses the rest at
    /// dispatch capacity.
    pub(super) fn admit_first_then_refuse() -> Arc<AsyncRaftProposer> {
        let calls = Arc::new(AtomicUsize::new(0));
        Arc::new(move |_vshard, _key, _bytes, _deadline| {
            let first = calls.fetch_add(1, Ordering::SeqCst) == 0;
            Box::pin(async move {
                if first {
                    Ok(AppliedOutput::new(Vec::new()))
                } else {
                    Err(capacity_refusal())
                }
            })
        })
    }

    pub(super) fn delete_op(array: &str, ms: u64, schema_hlc: Hlc) -> ArrayOp {
        ArrayOp {
            header: ArrayOpHeader {
                array: array.into(),
                hlc: Hlc::new(ms, 0, ReplicaId::new(3)).expect("hlc"),
                schema_hlc,
                valid_from_ms: 0,
                valid_until_ms: -1,
                system_from_ms: ms as i64,
            },
            kind: ArrayOpKind::Delete,
            coord: vec![CoordValue::Int64(ms as i64)],
            attrs: None,
        }
    }

    fn import_schema(shared: &SharedState) {
        let schema = ArraySchemaBuilder::new(ARRAY)
            .dim(DimSpec::new(
                "x",
                DimType::Int64,
                Domain::new(DomainBound::Int64(0), DomainBound::Int64(1_023)),
            ))
            .attr(AttrSpec::new("v", AttrType::Int64, true))
            .tile_extents(vec![16])
            .build()
            .expect("schema");
        let hlc_gen = HlcGenerator::new(ReplicaId(7));
        let doc = SchemaDoc::from_schema(ReplicaId(7), &schema, &hlc_gen).expect("doc");
        let snapshot = doc.export_snapshot().expect("snapshot");
        shared
            .array_sync_schemas
            .import_snapshot_in_database(
                DatabaseId::DEFAULT,
                TENANT,
                ARRAY,
                &snapshot,
                doc.schema_hlc(),
            )
            .expect("import schema");
        // A schema import also puts the array's row in the catalog, which
        // routes each synced cell to its tile vShard.
        let entry = crate::control::array_sync::catalog_register::catalog_entry_of(
            crate::types::TenantId::new(TENANT),
            DatabaseId::DEFAULT,
            ARRAY,
            &snapshot,
            doc.schema_hlc(),
        )
        .expect("catalog row");
        shared
            .array_catalog
            .write()
            .expect("array catalog lock")
            .register(entry)
            .expect("register array");
    }

    /// A read-write session on `ARRAY` whose proposer is `proposer`.
    pub(super) fn writer(
        dir: &Path,
        proposer: Arc<AsyncRaftProposer>,
    ) -> (Arc<SharedState>, Arc<OriginArrayInbound>) {
        session(dir, proposer, vec![Role::ReadWrite])
    }

    /// A session on `ARRAY` that holds no role, so every request is denied.
    pub(super) fn no_permission(dir: &Path) -> (Arc<SharedState>, Arc<OriginArrayInbound>) {
        session(dir, refuse_all(), Vec::new())
    }

    fn session(
        dir: &Path,
        proposer: Arc<AsyncRaftProposer>,
        roles: Vec<Role>,
    ) -> (Arc<SharedState>, Arc<OriginArrayInbound>) {
        let wal = Arc::new(WalManager::open_for_testing(&dir.join("reject.wal")).expect("wal"));
        let (dispatcher, _data_sides) = Dispatcher::new(1, 64);
        let shared = SharedState::new(dispatcher, wal).expect("shared state");
        crate::control::vshard_admission::install_async_raft_proposer(
            &shared,
            crate::control::vshard_admission::applying_submit(proposer),
        )
        .expect("install proposer");
        import_schema(&shared);
        let identity = AuthenticatedIdentity::new_regular(
            1,
            "array-writer",
            TenantId::new(TENANT),
            AuthMethod::Trust,
            roles,
            Some(DatabaseId::DEFAULT),
            AuthenticatedIdentity::default_database_set(false),
        );
        let inbound = super::super::build_array_inbound(&Some(Arc::clone(&shared)), identity)
            .expect("inbound engine");
        (shared, inbound)
    }
}
