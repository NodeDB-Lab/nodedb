use std::sync::Arc;
use std::time::{Duration, Instant};

use nodedb_array::schema::ArraySchemaBuilder;
use nodedb_array::schema::attr_spec::{AttrSpec, AttrType};
use nodedb_array::schema::dim_spec::{DimSpec, DimType};
use nodedb_array::types::cell_value::value::CellValue;
use nodedb_array::types::coord::value::CoordValue;
use nodedb_array::types::domain::{Domain, DomainBound};
use nodedb_bridge::buffer::{Consumer, Producer, RingBuffer};
use nodedb_types::{ArrayCell, Surrogate, Value};

use crate::bridge::dispatch::{BridgeRequest, BridgeResponse};
use crate::bridge::envelope::{PhysicalPlan, Priority, Request, Status};
use crate::data::executor::core_loop::CoreLoop;
use crate::engine::array::wal::ArrayPutCell;
use crate::types::*;
use nodedb_physical::physical_plan::ArrayOp;

use super::*;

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

fn schema_2d_f64(name: &str) -> ArraySchema {
    ArraySchemaBuilder::new(name)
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
        .unwrap()
}

struct Harness {
    core: CoreLoop,
    req_tx: Producer<BridgeRequest>,
    resp_rx: Consumer<BridgeResponse>,
    next_id: u64,
    _dir: tempfile::TempDir,
}

impl Harness {
    fn new() -> Self {
        let dir = tempfile::tempdir().unwrap();
        let (req_tx, req_rx) = RingBuffer::channel::<BridgeRequest>(64);
        let (resp_tx, resp_rx) = RingBuffer::channel::<BridgeResponse>(64);
        let core = CoreLoop::open(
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
        Harness {
            core,
            req_tx,
            resp_rx,
            next_id: 1,
            _dir: dir,
        }
    }

    fn send(&mut self, op: ArrayOp) -> crate::bridge::envelope::Response {
        self.send_plan(PhysicalPlan::Array(op))
    }

    fn send_plan(&mut self, plan: PhysicalPlan) -> crate::bridge::envelope::Response {
        self.send_request(plan, None)
    }

    /// Send `plan` as a write that stamps `system_ordinal`, or as a
    /// local request that stamps a fresh ordinal when it is `None`.
    fn send_request(
        &mut self,
        plan: PhysicalPlan,
        system_ordinal: Option<i64>,
    ) -> crate::bridge::envelope::Response {
        let id = self.next_id;
        self.next_id += 1;
        let mut request = make_request(plan, id);
        request.system_ordinal = system_ordinal;
        self.req_tx
            .try_push(BridgeRequest::unfloored(request))
            .unwrap();
        self.core.tick();
        let resp = self.resp_rx.try_pop().unwrap();
        resp.inner
    }

    fn open(&mut self, aid: &ArrayId, schema: &ArraySchema, schema_hash: u64) {
        let bytes = zerompk::to_msgpack_vec(schema).unwrap();
        let r = self.send(ArrayOp::OpenArray {
            array_id: aid.clone(),
            schema_msgpack: bytes,
            schema_hash,
            prefix_bits: 8,
            audit_retain_ms: None,
            minimum_audit_retain_ms: None,
        });
        assert_eq!(r.status, Status::Ok, "open failed: {r:?}");
    }

    /// The apply stamps the write's ordinal. A test cell's nonzero
    /// `system_from_ms` names a millisecond: the put stamps that
    /// millisecond's first ordinal, as a replicated entry's leader
    /// assigns it, so `AS OF` reads and audit rows see that millisecond. A zero `system_from_ms` applies as a local
    /// write that stamps a fresh ordinal.
    fn put(&mut self, aid: &ArrayId, cells: Vec<ArrayPutCell>, lsn: u64) {
        let stamp_ms = cells.first().map_or(0, |c| c.system_from_ms);
        let system_ordinal = (stamp_ms != 0).then(|| stamp_ms * nodedb_types::NANOS_PER_MS);
        let bytes = zerompk::to_msgpack_vec(&cells).unwrap();
        let r = self.send_request(
            PhysicalPlan::Array(ArrayOp::Put {
                array_id: aid.clone(),
                cells_msgpack: bytes,
                wal_lsn: lsn,
                provenance: None,
                vshard_id: 0,
            }),
            system_ordinal,
        );
        assert_eq!(r.status, Status::Ok, "put failed: {r:?}");
    }

    fn flush(&mut self, aid: &ArrayId) {
        let r = self.send(ArrayOp::Flush {
            array_id: aid.clone(),
            wal_lsn: 0,
        });
        assert_eq!(r.status, Status::Ok, "flush failed: {r:?}");
    }
}

fn cell(x: i64, y: i64, v: f64) -> ArrayPutCell {
    ArrayPutCell {
        coord: vec![CoordValue::Int64(x), CoordValue::Int64(y)],
        attrs: vec![CellValue::Float64(v)],
        surrogate: nodedb_types::Surrogate::new((x * 100 + y + 1) as u32),
        system_from_ms: 0,
        valid_from_ms: 0,
        valid_until_ms: i64::MAX,
    }
}

fn cell_sur(x: i64, y: i64, v: f64, sur: u32) -> ArrayPutCell {
    ArrayPutCell {
        coord: vec![CoordValue::Int64(x), CoordValue::Int64(y)],
        attrs: vec![CellValue::Float64(v)],
        surrogate: Surrogate(sur),
        system_from_ms: 0,
        valid_from_ms: 0,
        valid_until_ms: i64::MAX,
    }
}

fn decode_value_vec(bytes: &[u8]) -> Vec<Value> {
    // Plain msgpack array of `value_to_msgpack`-encoded values (elementwise).
    let json = nodedb_types::msgpack_to_json_string(bytes).expect("payload msgpack→json");
    let arr: serde_json::Value = serde_json::from_str(&json).expect("payload json parse");
    let arr = arr.as_array().expect("rows are an array").clone();
    arr.into_iter().map(json_to_value).collect()
}

fn json_to_value(v: serde_json::Value) -> Value {
    match v {
        serde_json::Value::Object(map)
            if map.contains_key("coords") && map.contains_key("attrs") =>
        {
            let coords = map["coords"]
                .as_array()
                .expect("coords array")
                .iter()
                .cloned()
                .map(json_to_value)
                .collect();
            let attrs = map["attrs"]
                .as_array()
                .expect("attrs array")
                .iter()
                .cloned()
                .map(json_to_value)
                .collect();
            Value::ArrayCell(ArrayCell {
                coords,
                attrs,
                system_time: None,
            })
        }
        serde_json::Value::Number(n) => {
            if let Some(i) = n.as_i64() {
                Value::Integer(i)
            } else if let Some(f) = n.as_f64() {
                Value::Float(f)
            } else {
                Value::Null
            }
        }
        serde_json::Value::String(s) => Value::String(s),
        serde_json::Value::Bool(b) => Value::Bool(b),
        serde_json::Value::Null => Value::Null,
        serde_json::Value::Array(a) => Value::Array(a.into_iter().map(json_to_value).collect()),
        serde_json::Value::Object(_) => Value::Null,
    }
}

#[test]
fn elementwise_add_two_arrays() {
    let mut h = Harness::new();
    let s = schema_2d_f64("t6_ew");
    let left = ArrayId::new(TenantId::new(1), "t6_ew_l");
    let right = ArrayId::new(TenantId::new(1), "t6_ew_r");
    h.open(&left, &s, 0xA4);
    h.open(&right, &s, 0xA4);
    h.put(&left, vec![cell(0, 0, 1.0), cell(1, 1, 2.0)], 1);
    h.put(&right, vec![cell(0, 0, 10.0), cell(1, 1, 20.0)], 2);
    h.flush(&left);
    h.flush(&right);

    let r = h.send(ArrayOp::Elementwise {
        left: left.clone(),
        right: right.clone(),
        op: ArrayBinaryOp::Add,
        attr_idx: 0,
        cell_filter: None,
        shard_bucket: None,
        system_time: nodedb_types::SystemTimeScope::Current,
        valid_at_ms: None,
    });
    assert_eq!(r.status, Status::Ok, "ew failed: {r:?}");
    let rows = decode_value_vec(r.payload.as_ref());
    assert_eq!(rows.len(), 2);
    let mut total = 0.0;
    for v in rows {
        match v {
            Value::ArrayCell(ArrayCell { attrs, .. }) => match &attrs[0] {
                Value::Float(f) => total += f,
                Value::Integer(i) => total += *i as f64,
                other => panic!("attr not numeric: {other:?}"),
            },
            other => panic!("row not ArrayCell: {other:?}"),
        }
    }
    assert!((total - 33.0).abs() < 1e-9);
}

#[test]
fn elementwise_cell_filter_excludes_non_member_surrogates() {
    let mut h = Harness::new();
    let s = schema_2d_f64("t6_sf_ew");
    let left = ArrayId::new(TenantId::new(1), "t6_sf_ew_l");
    let right = ArrayId::new(TenantId::new(1), "t6_sf_ew_r");
    h.open(&left, &s, 0xC3);
    h.open(&right, &s, 0xC3);
    // Two cells per array; surrogates 1 and 2 on left.
    h.put(
        &left,
        vec![cell_sur(0, 0, 1.0, 1), cell_sur(1, 1, 2.0, 2)],
        1,
    );
    h.put(
        &right,
        vec![cell_sur(0, 0, 10.0, 1), cell_sur(1, 1, 20.0, 2)],
        2,
    );
    h.flush(&left);
    h.flush(&right);

    // Allow only surrogate 1 on left — only (0,0) participates: 1+10=11.
    let mut bm = nodedb_types::SurrogateBitmap::new();
    bm.insert(Surrogate(1));

    let r = h.send(ArrayOp::Elementwise {
        left: left.clone(),
        right: right.clone(),
        op: ArrayBinaryOp::Add,
        attr_idx: 0,
        cell_filter: Some(bm),
        shard_bucket: None,
        system_time: nodedb_types::SystemTimeScope::Current,
        valid_at_ms: None,
    });
    assert_eq!(r.status, Status::Ok, "ew+filter failed: {r:?}");
    let rows = decode_value_vec(r.payload.as_ref());
    // After filtering left to surrogate 1 only, elementwise outer-join
    // with right yields one matching coord (0,0).
    assert_eq!(rows.len(), 1, "expected 1 cell, got {rows:?}");
    match &rows[0] {
        Value::ArrayCell(ArrayCell { attrs, .. }) => match &attrs[0] {
            Value::Float(f) => assert!((*f - 11.0).abs() < 1e-9, "add got {f}"),
            Value::Integer(i) => assert!((*i as f64 - 11.0).abs() < 1e-9, "add got {i}"),
            other => panic!("attr not numeric: {other:?}"),
        },
        other => panic!("row not ArrayCell: {other:?}"),
    }
}

#[test]
fn elementwise_schema_hash_mismatch_errors() {
    let mut h = Harness::new();
    let s = schema_2d_f64("t6_ew_mis");
    let left = ArrayId::new(TenantId::new(1), "t6_ew_mis_l");
    let right = ArrayId::new(TenantId::new(1), "t6_ew_mis_r");
    h.open(&left, &s, 0xB1);
    h.open(&right, &s, 0xB2); // different hash
    let r = h.send(ArrayOp::Elementwise {
        left,
        right,
        op: ArrayBinaryOp::Add,
        attr_idx: 0,
        cell_filter: None,
        shard_bucket: None,
        system_time: nodedb_types::SystemTimeScope::Current,
        valid_at_ms: None,
    });
    assert_ne!(r.status, Status::Ok);
}

/// The `Add` results of one elementwise call, by `(x, y)`.
fn sums_by_coord(h: &mut Harness, op: ArrayOp) -> Vec<((i64, i64), f64)> {
    let r = h.send(op);
    assert_eq!(r.status, Status::Ok, "ew failed: {r:?}");
    let mut out: Vec<((i64, i64), f64)> = decode_value_vec(r.payload.as_ref())
        .into_iter()
        .map(|v| match v {
            Value::ArrayCell(ArrayCell { coords, attrs, .. }) => {
                let int = |v: &Value| match v {
                    Value::Integer(i) => *i,
                    other => panic!("coord not an integer: {other:?}"),
                };
                let num = match &attrs[0] {
                    Value::Float(f) => *f,
                    Value::Integer(i) => *i as f64,
                    other => panic!("attr not numeric: {other:?}"),
                };
                ((int(&coords[0]), int(&coords[1])), num)
            }
            other => panic!("row not ArrayCell: {other:?}"),
        })
        .collect();
    out.sort_by_key(|(c, _)| *c);
    out
}

fn add(left: &ArrayId, right: &ArrayId, shard_bucket: Option<ShardBucket>) -> ArrayOp {
    ArrayOp::Elementwise {
        left: left.clone(),
        right: right.clone(),
        op: ArrayBinaryOp::Add,
        attr_idx: 0,
        cell_filter: None,
        shard_bucket,
        system_time: nodedb_types::SystemTimeScope::Current,
        valid_at_ms: None,
    }
}

/// A cell overwritten in a later segment takes part once, at its newest
/// value, on either side.
#[test]
fn an_overwritten_cell_pairs_once_at_its_newest_value() {
    let mut h = Harness::new();
    let s = schema_2d_f64("ew_ow");
    let left = ArrayId::new(TenantId::new(1), "ew_ow_l");
    let right = ArrayId::new(TenantId::new(1), "ew_ow_r");
    h.open(&left, &s, 0xD1);
    h.open(&right, &s, 0xD1);
    let at = |x: i64, y: i64, v: f64, sys: i64| ArrayPutCell {
        system_from_ms: sys,
        ..cell(x, y, v)
    };
    h.put(&left, vec![at(0, 0, 1.0, 100)], 1);
    h.flush(&left);
    h.put(&left, vec![at(0, 0, 5.0, 200)], 2);
    h.flush(&left);
    h.put(&right, vec![at(0, 0, 10.0, 100)], 3);
    h.flush(&right);

    assert_eq!(
        sums_by_coord(&mut h, add(&left, &right, None)),
        vec![((0, 0), 15.0)]
    );
}

/// Each bucket pairs only its own cells, and the buckets together pair
/// every cell once.
#[test]
fn the_buckets_partition_the_pairs() {
    let mut h = Harness::new();
    let s = schema_2d_f64("ew_bk");
    let left = ArrayId::new(TenantId::new(1), "ew_bk_l");
    let right = ArrayId::new(TenantId::new(1), "ew_bk_r");
    h.open(&left, &s, 0xD2);
    h.open(&right, &s, 0xD2);
    let coords: Vec<(i64, i64)> = (0..4)
        .flat_map(|x| (0..4).map(move |y| (x * 4, y * 4)))
        .collect();
    h.put(
        &left,
        coords.iter().map(|&(x, y)| cell(x, y, 1.0)).collect(),
        1,
    );
    h.put(
        &right,
        coords.iter().map(|&(x, y)| cell(x, y, 2.0)).collect(),
        2,
    );
    h.flush(&left);
    h.flush(&right);

    let whole = sums_by_coord(&mut h, add(&left, &right, None));
    assert_eq!(whole.len(), coords.len());
    let mut parts = Vec::new();
    for bucket in 0..4u32 {
        let b = ShardBucket {
            bucket,
            prefix_bits: 2,
        };
        for (coord, sum) in sums_by_coord(&mut h, add(&left, &right, Some(b))) {
            let key = nodedb_array::tile::cell_tile_prefix(
                &s,
                &[CoordValue::Int64(coord.0), CoordValue::Int64(coord.1)],
            )
            .expect("tile key");
            assert!(b.contains(key), "{coord:?} paired outside bucket {bucket}");
            parts.push((coord, sum));
        }
    }
    parts.sort_by_key(|(c, _)| *c);
    assert_eq!(parts, whole, "the buckets together pair every cell once");
    assert!(whole.iter().all(|(_, sum)| *sum == 3.0));
}

/// The `attrs` of every row of one elementwise call, and the summary
/// row's below-horizon flag when the call appends one.
fn attrs_and_horizon(h: &mut Harness, op: ArrayOp) -> (Vec<Vec<Value>>, Option<bool>) {
    let r = h.send(op);
    assert_eq!(r.status, Status::Ok, "ew failed: {r:?}");
    let json = nodedb_types::msgpack_to_json_string(r.payload.as_ref()).expect("json");
    let rows: serde_json::Value = serde_json::from_str(&json).expect("parse");
    let mut attrs = Vec::new();
    let mut horizon = None;
    for row in rows.as_array().expect("rows are an array") {
        if let Some(flag) = row.get("truncated_before_horizon") {
            horizon = Some(flag.as_bool().expect("flag is a bool"));
            continue;
        }
        match json_to_value(row.clone()) {
            Value::ArrayCell(ArrayCell { attrs: a, .. }) => attrs.push(a),
            other => panic!("row not ArrayCell: {other:?}"),
        }
    }
    (attrs, horizon)
}

/// An `Add` on attr `attr_idx` at system-time cutoff `system_as_of`.
fn add_at(left: &ArrayId, right: &ArrayId, attr_idx: u32, system_as_of: Option<i64>) -> ArrayOp {
    ArrayOp::Elementwise {
        left: left.clone(),
        right: right.clone(),
        op: ArrayBinaryOp::Add,
        attr_idx,
        cell_filter: None,
        shard_bucket: None,
        system_time: system_as_of.map_or(
            nodedb_types::SystemTimeScope::Current,
            nodedb_types::SystemTimeScope::AsOf,
        ),
        valid_at_ms: None,
    }
}

fn number(v: &Value) -> f64 {
    match v {
        Value::Float(f) => *f,
        Value::Integer(i) => *i as f64,
        other => panic!("attr not numeric: {other:?}"),
    }
}

/// The op reads the named attr of a two-attr array, and each row holds
/// that one result.
#[test]
fn the_op_reads_the_named_attr() {
    let mut h = Harness::new();
    let s = ArraySchemaBuilder::new("ew_two")
        .dim(DimSpec::new(
            "x",
            DimType::Int64,
            Domain::new(DomainBound::Int64(0), DomainBound::Int64(15)),
        ))
        .attr(AttrSpec::new("a", AttrType::Float64, true))
        .attr(AttrSpec::new("b", AttrType::Float64, true))
        .tile_extents(vec![4])
        .build()
        .unwrap();
    let left = ArrayId::new(TenantId::new(1), "ew_two_l");
    let right = ArrayId::new(TenantId::new(1), "ew_two_r");
    h.open(&left, &s, 0xE1);
    h.open(&right, &s, 0xE1);
    let two = |a: f64, b: f64, sur: u32| ArrayPutCell {
        coord: vec![CoordValue::Int64(3)],
        attrs: vec![CellValue::Float64(a), CellValue::Float64(b)],
        surrogate: Surrogate(sur),
        system_from_ms: 0,
        valid_from_ms: 0,
        valid_until_ms: i64::MAX,
    };
    h.put(&left, vec![two(1.0, 2.0, 1)], 1);
    h.put(&right, vec![two(10.0, 20.0, 2)], 2);

    for (attr_idx, want) in [(0u32, 11.0), (1, 22.0)] {
        let (rows, horizon) = attrs_and_horizon(&mut h, add_at(&left, &right, attr_idx, None));
        assert_eq!(horizon, None, "a live read appends no summary row");
        assert_eq!(rows.len(), 1, "attr {attr_idx}: {rows:?}");
        assert_eq!(rows[0].len(), 1, "one result per row: {rows:?}");
        assert_eq!(number(&rows[0][0]), want, "attr {attr_idx}");
    }
}

/// `AS OF SYSTEM TIME` reads both sides at the cutoff and appends the
/// below-horizon summary row.
#[test]
fn as_of_system_time_reads_both_sides_at_the_cutoff() {
    let mut h = Harness::new();
    let s = schema_2d_f64("ew_asof");
    let left = ArrayId::new(TenantId::new(1), "ew_asof_l");
    let right = ArrayId::new(TenantId::new(1), "ew_asof_r");
    h.open(&left, &s, 0xE2);
    h.open(&right, &s, 0xE2);
    let at = |v: f64, sys: i64| ArrayPutCell {
        system_from_ms: sys,
        ..cell(0, 0, v)
    };
    h.put(&left, vec![at(1.0, 100)], 1);
    h.put(&right, vec![at(10.0, 100)], 2);
    h.flush(&left);
    h.flush(&right);
    h.put(&left, vec![at(5.0, 200)], 3);
    h.put(&right, vec![at(50.0, 200)], 4);
    h.flush(&left);
    h.flush(&right);

    let as_of = |t: i64| add_at(&left, &right, 0, Some(t));
    let (rows, horizon) = attrs_and_horizon(&mut h, as_of(150));
    assert_eq!(horizon, Some(false));
    assert_eq!(rows.len(), 1);
    assert_eq!(
        number(&rows[0][0]),
        11.0,
        "both sides at their first version"
    );

    let (rows, _) = attrs_and_horizon(&mut h, as_of(250));
    assert_eq!(
        number(&rows[0][0]),
        55.0,
        "both sides at their second version"
    );

    let (live, horizon) = attrs_and_horizon(&mut h, add(&left, &right, None));
    assert_eq!(horizon, None);
    assert_eq!(number(&live[0][0]), 55.0);
}
