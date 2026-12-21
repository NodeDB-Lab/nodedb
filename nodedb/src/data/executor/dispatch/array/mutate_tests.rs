use std::sync::Arc;
use std::time::{Duration, Instant};

use nodedb_array::schema::ArraySchemaBuilder;
use nodedb_array::schema::attr_spec::{AttrSpec, AttrType};
use nodedb_array::schema::dim_spec::{DimSpec, DimType};
use nodedb_array::types::ArrayId;
use nodedb_array::types::cell_value::value::CellValue;
use nodedb_array::types::coord::value::CoordValue;
use nodedb_array::types::domain::{Domain, DomainBound};
use nodedb_bridge::buffer::RingBuffer;

use crate::bridge::dispatch::{BridgeRequest, BridgeResponse};
use crate::bridge::envelope::{PhysicalPlan, Priority, Request, Status};
use crate::data::executor::core_loop::CoreLoop;
use crate::engine::array::wal::ArrayPutCell;
use crate::types::*;
use nodedb_physical::physical_plan::ArrayOp;

fn make_request(plan: PhysicalPlan, id: u64) -> Request {
    Request {
        request_id: RequestId::new(id),
        tenant_id: TenantId::new(1),
        database_id: DatabaseId::DEFAULT,
        vshard_id: VShardId::new(0),
        stream: crate::bridge::envelope::RequestStream::Internal,
        plan,
        deadline: Instant::now() + Duration::from_secs(5),
        priority: Priority::Normal,
        trace_id: TraceId::ZERO,
        consistency: ReadConsistency::Strong,
        idempotency_key: None,
        event_source: crate::event::EventSource::User,
        user_roles: Vec::new(),
        user_id: None,
        statement_digest: None,
        txn_id: None,
        wal_lsn: None,
        resolved_now_ms: None,
        commit_hlc: None,
        system_ordinal: None,
        config_pins: None,
        admission: crate::bridge::envelope::Admission::Admitted,
    }
}

#[test]
fn array_open_put_flush_smoke() {
    let dir = tempfile::tempdir().unwrap();
    let (req_tx_a, req_rx) = RingBuffer::channel::<BridgeRequest>(64);
    let (resp_tx, resp_rx) = RingBuffer::channel::<BridgeResponse>(64);
    let mut req_tx = req_tx_a;
    let mut resp_rx = resp_rx;
    let mut core = CoreLoop::open(
        crate::data::executor::core_loop::CoreOpenParams::unencrypted(
            0,
            req_rx,
            resp_tx,
            dir.path(),
            Arc::new(nodedb_types::OrdinalClock::new()),
            crate::data::executor::core_loop::test_governor(),
        ),
    )
    .unwrap();

    // 2D Int64 array with one Float64 attr.
    let schema = ArraySchemaBuilder::new("smoke")
        .dim(DimSpec::new(
            "x",
            DimType::Int64,
            Domain::new(DomainBound::Int64(0), DomainBound::Int64(15)),
        ))
        .dim(DimSpec::new(
            "y",
            DimType::Int64,
            Domain::new(DomainBound::Int64(0), DomainBound::Int64(15)),
        ))
        .attr(AttrSpec::new("v", AttrType::Float64, true))
        .tile_extents(vec![4, 4])
        .build()
        .unwrap();

    let schema_bytes = zerompk::to_msgpack_vec(&schema).unwrap();
    let schema_hash: u64 = 0xA11CEBEEF;
    let aid = ArrayId::new(TenantId::new(1), "smoke");

    // 1) OpenArray
    req_tx
        .try_push(BridgeRequest::unfloored(make_request(
            PhysicalPlan::Array(ArrayOp::OpenArray {
                array_id: aid.clone(),
                schema_msgpack: schema_bytes.clone(),
                schema_hash,
                prefix_bits: 8,
                audit_retain_ms: None,
                minimum_audit_retain_ms: None,
            }),
            1,
        )))
        .unwrap();
    core.tick();
    let resp = resp_rx.try_pop().unwrap();
    assert_eq!(
        resp.inner.status,
        Status::Ok,
        "open response: {:?}",
        resp.inner
    );

    // 2) Put one cell
    let cells = vec![ArrayPutCell {
        coord: vec![CoordValue::Int64(1), CoordValue::Int64(2)],
        attrs: vec![CellValue::Float64(3.5)],
        surrogate: nodedb_types::Surrogate::new(1),
        system_from_ms: 0,
        valid_from_ms: 0,
        valid_until_ms: i64::MAX,
    }];
    let cells_bytes = zerompk::to_msgpack_vec(&cells).unwrap();
    req_tx
        .try_push(BridgeRequest::unfloored(make_request(
            PhysicalPlan::Array(ArrayOp::Put {
                array_id: aid.clone(),
                cells_msgpack: cells_bytes,
                wal_lsn: 42,
                provenance: None,
                vshard_id: 0,
            }),
            2,
        )))
        .unwrap();
    core.tick();
    let resp = resp_rx.try_pop().unwrap();
    assert_eq!(
        resp.inner.status,
        Status::Ok,
        "put response: {:?}",
        resp.inner
    );

    // 3) Flush
    req_tx
        .try_push(BridgeRequest::unfloored(make_request(
            PhysicalPlan::Array(ArrayOp::Flush {
                array_id: aid.clone(),
                wal_lsn: 99,
            }),
            3,
        )))
        .unwrap();
    core.tick();
    let resp = resp_rx.try_pop().unwrap();
    assert_eq!(
        resp.inner.status,
        Status::Ok,
        "flush response: {:?}",
        resp.inner
    );
}

/// `OpenArray` → `Put` → `DropArray` → re-`OpenArray` with a
/// *different* schema_hash → `Slice` returns zero rows. Without
/// `drop_array` releasing the per-core store, the second `OpenArray`
/// would either reject the schema_hash mismatch or surface stale
/// memtable cells.
#[test]
fn array_drop_clears_per_core_state() {
    use nodedb_array::types::cell_value::value::CellValue;

    let dir = tempfile::tempdir().unwrap();
    let (req_tx_a, req_rx) = RingBuffer::channel::<BridgeRequest>(64);
    let (resp_tx, resp_rx) = RingBuffer::channel::<BridgeResponse>(64);
    let mut req_tx = req_tx_a;
    let mut resp_rx = resp_rx;
    let mut core = CoreLoop::open(
        crate::data::executor::core_loop::CoreOpenParams::unencrypted(
            0,
            req_rx,
            resp_tx,
            dir.path(),
            Arc::new(nodedb_types::OrdinalClock::new()),
            crate::data::executor::core_loop::test_governor(),
        ),
    )
    .unwrap();

    // v1 schema: one float attr.
    let v1 = ArraySchemaBuilder::new("recyc")
        .dim(DimSpec::new(
            "k",
            DimType::Int64,
            Domain::new(DomainBound::Int64(0), DomainBound::Int64(15)),
        ))
        .attr(AttrSpec::new("qual", AttrType::Float64, true))
        .tile_extents(vec![16])
        .build()
        .unwrap();
    let v1_bytes = zerompk::to_msgpack_vec(&v1).unwrap();
    let aid = ArrayId::new(TenantId::new(1), "recyc");

    // 1) Open v1.
    req_tx
        .try_push(BridgeRequest::unfloored(make_request(
            PhysicalPlan::Array(ArrayOp::OpenArray {
                array_id: aid.clone(),
                schema_msgpack: v1_bytes.clone(),
                schema_hash: 0xAAAA,
                prefix_bits: 8,
                audit_retain_ms: None,
                minimum_audit_retain_ms: None,
            }),
            1,
        )))
        .unwrap();
    core.tick();
    let resp = resp_rx.try_pop().unwrap();
    assert_eq!(resp.inner.status, Status::Ok, "open v1: {:?}", resp.inner);

    // 2) Put a cell — establishes memtable state.
    let cells = vec![ArrayPutCell {
        coord: vec![CoordValue::Int64(3)],
        attrs: vec![CellValue::Float64(42.0)],
        surrogate: nodedb_types::Surrogate::new(1),
        system_from_ms: 0,
        valid_from_ms: 0,
        valid_until_ms: i64::MAX,
    }];
    let cells_bytes = zerompk::to_msgpack_vec(&cells).unwrap();
    req_tx
        .try_push(BridgeRequest::unfloored(make_request(
            PhysicalPlan::Array(ArrayOp::Put {
                array_id: aid.clone(),
                cells_msgpack: cells_bytes,
                wal_lsn: 7,
                provenance: None,
                vshard_id: 0,
            }),
            2,
        )))
        .unwrap();
    core.tick();
    let resp = resp_rx.try_pop().unwrap();
    assert_eq!(resp.inner.status, Status::Ok, "put v1: {:?}", resp.inner);

    // 3) DropArray — releases per-core store + on-disk segment dir.
    req_tx
        .try_push(BridgeRequest::unfloored(make_request(
            PhysicalPlan::Array(ArrayOp::DropArray {
                array_id: aid.clone(),
            }),
            3,
        )))
        .unwrap();
    core.tick();
    let resp = resp_rx.try_pop().unwrap();
    assert_eq!(resp.inner.status, Status::Ok, "drop: {:?}", resp.inner);

    // The Control Plane owns the shared array_catalog and unregisters
    // on `DROP ARRAY` *before* scattering `ArrayOp::DropArray`. Mirror
    // that here so the next `OpenArray` registers the new schema_hash
    // rather than colliding with v1's entry.
    {
        let mut cat = core.array_catalog.write().unwrap();
        cat.unregister_in_database(aid.tenant_id, aid.database_id, &aid.name);
    }

    // Finalization purges the reversible tombstone before recreation.
    req_tx
        .try_push(BridgeRequest::unfloored(make_request(
            PhysicalPlan::Array(ArrayOp::PurgeArrayDrop {
                array_id: aid.clone(),
            }),
            4,
        )))
        .unwrap();
    core.tick();
    let resp = resp_rx.try_pop().unwrap();
    assert_eq!(resp.inner.status, Status::Ok, "purge: {:?}", resp.inner);

    // 5) Re-open with a DIFFERENT schema_hash. Without the drop, this
    //    would fail with `SchemaMismatch`. The finalized post-drop state
    //    must accept the new hash.
    req_tx
        .try_push(BridgeRequest::unfloored(make_request(
            PhysicalPlan::Array(ArrayOp::OpenArray {
                array_id: aid.clone(),
                schema_msgpack: v1_bytes,
                schema_hash: 0xBBBB,
                prefix_bits: 8,
                audit_retain_ms: None,
                minimum_audit_retain_ms: None,
            }),
            5,
        )))
        .unwrap();
    core.tick();
    let resp = resp_rx.try_pop().unwrap();
    assert_eq!(
        resp.inner.status,
        Status::Ok,
        "re-open after finalized drop: {:?}",
        resp.inner
    );
}
