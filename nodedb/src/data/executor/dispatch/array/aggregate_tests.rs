use std::sync::Arc;
use std::time::{Duration, Instant};

use nodedb_array::query::region::{PolygonZone, ZonePolygon};
use nodedb_array::query::slice::{DimRange, Slice};
use nodedb_array::schema::ArraySchemaBuilder;
use nodedb_array::schema::attr_spec::{AttrSpec, AttrType};
use nodedb_array::schema::dim_spec::{DimSpec, DimType};
use nodedb_array::types::cell_value::value::CellValue;
use nodedb_array::types::domain::{Domain, DomainBound};
use nodedb_bridge::buffer::{Consumer, Producer, RingBuffer};
use nodedb_types::Surrogate;

use crate::bridge::dispatch::{BridgeRequest, BridgeResponse};
use crate::bridge::envelope::{PhysicalPlan, Priority, Request, Status};
use crate::data::executor::core_loop::CoreLoop;
use crate::engine::array::wal::ArrayPutCell;
use crate::types::*;
use nodedb_physical::physical_plan::{ArrayOp, ArrayReducer};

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

fn decode_agg_rows(bytes: &[u8]) -> Vec<std::collections::BTreeMap<String, serde_json::Value>> {
    // Aggregate payloads are zerompk maps; transcode to JSON via the
    // shared msgpack→JSON streamer (same path pgwire uses), then parse.
    let json = nodedb_types::msgpack_to_json_string(bytes).expect("agg msgpack→json");
    serde_json::from_str(&json).expect("agg json parse")
}

#[test]
fn aggregate_sum_scalar_across_multiple_tiles() {
    let mut h = Harness::new();
    let s = schema_2d_f64("t6_agg");
    let aid = ArrayId::new(TenantId::new(1), "t6_agg");
    h.open(&aid, &s, 0xA2);

    // Two batches forced into separate sealed segments via Flush.
    h.put(&aid, vec![cell(0, 0, 1.0), cell(1, 1, 2.0)], 1);
    h.flush(&aid);
    h.put(&aid, vec![cell(2, 2, 3.0), cell(3, 3, 4.0)], 2);
    h.flush(&aid);

    let r = h.send(ArrayOp::Aggregate {
        array_id: aid.clone(),
        attr_idx: 0,
        reducer: ArrayReducer::Sum,
        group_by_dim: -1,
        cell_filter: None,
        return_partial: false,
        shard_bucket: None,
        system_time: nodedb_types::SystemTimeScope::Current,
        valid_at_ms: None,
        region_msgpack: Vec::new(),
        physical: false,
    });
    assert_eq!(r.status, Status::Ok, "agg failed: {r:?}");
    let rows = decode_agg_rows(r.payload.as_ref());
    assert_eq!(rows.len(), 1);
    let f = rows[0]
        .get("result")
        .and_then(|v| v.as_f64())
        .expect("result f64");
    assert!((f - 10.0).abs() < 1e-9, "sum got {f}");
}

#[test]
fn aggregate_return_partial_emits_tuple_wire_shape() {
    // Distributed shard aggregates set `return_partial = true`. The Data Plane
    // MUST emit the `(partials, truncated_before_horizon)` tuple — the same
    // shape the bitemporal path uses — so the cluster `exec_agg` (which always
    // decodes a tuple) can read non-temporal aggregates too. A bare `Vec` here
    // (the old `encode_partials` shape) would fail that decode.
    let mut h = Harness::new();
    let s = schema_2d_f64("t6_partial");
    let aid = ArrayId::new(TenantId::new(1), "t6_partial");
    h.open(&aid, &s, 0xA9);
    h.put(&aid, vec![cell(0, 0, 1.0), cell(1, 1, 2.0)], 1);

    let r = h.send(ArrayOp::Aggregate {
        array_id: aid.clone(),
        attr_idx: 0,
        reducer: ArrayReducer::Sum,
        group_by_dim: -1,
        cell_filter: None,
        return_partial: true,
        shard_bucket: None,
        system_time: nodedb_types::SystemTimeScope::Current,
        valid_at_ms: None,
        region_msgpack: Vec::new(),
        physical: false,
    });
    assert_eq!(r.status, Status::Ok, "agg failed: {r:?}");

    // Must decode as a 2-tuple (partials, flag), NOT a bare Vec.
    let (partials, truncated): (
        Vec<nodedb_cluster::distributed_array::merge::ArrayAggPartial>,
        bool,
    ) = zerompk::from_msgpack(r.payload.as_ref())
        .expect("return_partial payload must be a (Vec<ArrayAggPartial>, bool) tuple");
    assert_eq!(partials.len(), 1);
    assert!(
        (partials[0].sum.as_f64() - 3.0).abs() < 1e-9,
        "sum got {:?}",
        partials[0].sum
    );
    assert!(
        !truncated,
        "non-temporal current-state read is never below-horizon"
    );
}

#[test]
fn aggregate_temporal_appends_horizon_summary_row() {
    // Temporal aggregates surface the below-horizon signal as a trailing
    // {"truncated_before_horizon": bool} summary row — the same shape the
    // cluster `finalize_agg_partials` produces. Non-temporal aggregates (tested
    // above) carry no such row, so the two modes stay distinguishable.
    let mut h = Harness::new();
    let s = schema_2d_f64("t6_agg_ts");
    let aid = ArrayId::new(TenantId::new(1), "t6_agg_ts");
    h.open(&aid, &s, 0xAB);
    let mk = |x: i64, y: i64, v: f64, sys: i64| ArrayPutCell {
        coord: vec![CoordValue::Int64(x), CoordValue::Int64(y)],
        attrs: vec![CellValue::Float64(v)],
        surrogate: Surrogate::new((x * 100 + y + 1) as u32),
        system_from_ms: sys,
        valid_from_ms: 0,
        valid_until_ms: i64::MAX,
    };
    h.put(&aid, vec![mk(0, 0, 10.0, 100), mk(1, 1, 20.0, 100)], 1);
    h.flush(&aid);

    // AS OF after the writes: both cells visible, not below horizon.
    let r = h.send(ArrayOp::Aggregate {
        array_id: aid.clone(),
        attr_idx: 0,
        reducer: ArrayReducer::Sum,
        group_by_dim: -1,
        cell_filter: None,
        return_partial: false,
        shard_bucket: None,
        system_time: nodedb_types::SystemTimeScope::AsOf(150),
        valid_at_ms: None,
        region_msgpack: Vec::new(),
        physical: false,
    });
    assert_eq!(r.status, Status::Ok, "temporal agg failed: {r:?}");
    let rows = decode_agg_rows(r.payload.as_ref());
    assert_eq!(
        rows.len(),
        2,
        "temporal scalar agg = result row + summary row"
    );
    let sum = rows[0]
        .get("result")
        .and_then(|v| v.as_f64())
        .expect("result");
    assert!((sum - 30.0).abs() < 1e-9, "sum got {sum}");
    assert_eq!(
        rows[1]
            .get("truncated_before_horizon")
            .and_then(|v| v.as_bool()),
        Some(false),
        "cutoff after all data is not below-horizon"
    );

    // AS OF before the writes: below horizon → trailing flag is true.
    let r2 = h.send(ArrayOp::Aggregate {
        array_id: aid.clone(),
        attr_idx: 0,
        reducer: ArrayReducer::Sum,
        group_by_dim: -1,
        cell_filter: None,
        return_partial: false,
        shard_bucket: None,
        system_time: nodedb_types::SystemTimeScope::AsOf(50),
        valid_at_ms: None,
        region_msgpack: Vec::new(),
        physical: false,
    });
    assert_eq!(r2.status, Status::Ok, "below-horizon agg failed: {r2:?}");
    let rows2 = decode_agg_rows(r2.payload.as_ref());
    assert_eq!(
        rows2
            .last()
            .and_then(|row| row.get("truncated_before_horizon"))
            .and_then(|v| v.as_bool()),
        Some(true),
        "cutoff before all data must report below-horizon"
    );
}

#[test]
fn aggregate_group_by_dim_buckets_per_x() {
    let mut h = Harness::new();
    let s = schema_2d_f64("t6_grp");
    let aid = ArrayId::new(TenantId::new(1), "t6_grp");
    h.open(&aid, &s, 0xA3);
    // Two cells per x-row across two tiles.
    h.put(&aid, vec![cell(0, 0, 1.0), cell(0, 1, 2.0)], 1);
    h.flush(&aid);
    h.put(&aid, vec![cell(1, 0, 10.0), cell(1, 1, 20.0)], 2);
    h.flush(&aid);

    let r = h.send(ArrayOp::Aggregate {
        array_id: aid.clone(),
        attr_idx: 0,
        reducer: ArrayReducer::Sum,
        group_by_dim: 0,
        cell_filter: None,
        return_partial: false,
        shard_bucket: None,
        system_time: nodedb_types::SystemTimeScope::Current,
        valid_at_ms: None,
        region_msgpack: Vec::new(),
        physical: false,
    });
    assert_eq!(r.status, Status::Ok, "group agg failed: {r:?}");
    let rows = decode_agg_rows(r.payload.as_ref());
    assert_eq!(rows.len(), 2);
    let mut totals: std::collections::HashMap<i64, f64> = std::collections::HashMap::new();
    for row in rows {
        let g = row
            .get("group")
            .and_then(|v| v.as_i64())
            .expect("group i64");
        let r = row
            .get("result")
            .and_then(|v| v.as_f64())
            .expect("result f64");
        totals.insert(g, r);
    }
    assert!((totals[&0] - 3.0).abs() < 1e-9);
    assert!((totals[&1] - 30.0).abs() < 1e-9);
}

#[test]
fn aggregate_cell_filter_excludes_non_member_surrogates() {
    let mut h = Harness::new();
    let s = schema_2d_f64("t6_sf_agg");
    let aid = ArrayId::new(TenantId::new(1), "t6_sf_agg");
    h.open(&aid, &s, 0xC2);
    // Four cells; surrogates 1..=4.
    h.put(
        &aid,
        vec![
            cell_sur(0, 0, 1.0, 1),
            cell_sur(1, 1, 2.0, 2),
            cell_sur(2, 2, 4.0, 3),
            cell_sur(3, 3, 8.0, 4),
        ],
        1,
    );
    h.flush(&aid);

    // Allow only surrogates 1 and 4 — sum should be 1+8=9, not 15.
    let mut bm = SurrogateBitmap::new();
    bm.insert(Surrogate(1));
    bm.insert(Surrogate(4));

    let r = h.send(ArrayOp::Aggregate {
        array_id: aid.clone(),
        attr_idx: 0,
        reducer: ArrayReducer::Sum,
        group_by_dim: -1,
        cell_filter: Some(bm),
        return_partial: false,
        shard_bucket: None,
        system_time: nodedb_types::SystemTimeScope::Current,
        valid_at_ms: None,
        region_msgpack: Vec::new(),
        physical: false,
    });
    assert_eq!(r.status, Status::Ok, "agg+filter failed: {r:?}");
    let rows = decode_agg_rows(r.payload.as_ref());
    assert_eq!(rows.len(), 1);
    let f = rows[0]
        .get("result")
        .and_then(|v| v.as_f64())
        .expect("result f64");
    assert!((f - 9.0).abs() < 1e-9, "filtered sum got {f}");
}

/// `x` in `[x0, x1]` and `y` in `[y0, y1]`.
fn int_box(x0: i64, x1: i64, y0: i64, y1: i64) -> Slice {
    let r = |lo, hi| {
        Some(DimRange::new(
            DomainBound::Int64(lo),
            DomainBound::Int64(hi),
        ))
    };
    Slice::new(vec![r(x0, x1), r(y0, y1)])
}

fn square(lo: f64, hi: f64) -> Vec<[f64; 2]> {
    vec![[lo, lo], [hi, lo], [hi, hi], [lo, hi], [lo, lo]]
}

/// A zone over dims `x` then `y` holding one polygon.
fn zone_region(exterior: Vec<[f64; 2]>, holes: Vec<Vec<[f64; 2]>>) -> ArrayRegion {
    ArrayRegion::new(
        Slice::default(),
        Some(PolygonZone {
            x_dim: 0,
            y_dim: 1,
            polygons: vec![ZonePolygon { exterior, holes }],
            frame: None,
        }),
    )
}

struct RegionAgg<'a> {
    aid: &'a ArrayId,
    reducer: ArrayReducer,
    group_by_dim: i32,
    region: &'a ArrayRegion,
    system_as_of: Option<i64>,
    return_partial: bool,
}

impl RegionAgg<'_> {
    fn op(&self) -> ArrayOp {
        ArrayOp::Aggregate {
            array_id: self.aid.clone(),
            attr_idx: 0,
            reducer: self.reducer,
            group_by_dim: self.group_by_dim,
            cell_filter: None,
            return_partial: self.return_partial,
            shard_bucket: None,
            system_time: self.system_as_of.map_or(
                nodedb_types::SystemTimeScope::Current,
                nodedb_types::SystemTimeScope::AsOf,
            ),
            valid_at_ms: None,
            region_msgpack: zerompk::to_msgpack_vec(self.region).unwrap(),
            physical: false,
        }
    }
}

fn scalar(aid: &ArrayId, reducer: ArrayReducer, region: &ArrayRegion) -> ArrayOp {
    RegionAgg {
        aid,
        reducer,
        group_by_dim: -1,
        region,
        system_as_of: None,
        return_partial: false,
    }
    .op()
}

fn result_of(h: &mut Harness, op: ArrayOp) -> serde_json::Value {
    let r = h.send(op);
    assert_eq!(r.status, Status::Ok, "agg failed: {r:?}");
    let rows = decode_agg_rows(r.payload.as_ref());
    rows[0].get("result").cloned().expect("result column")
}

/// The box keeps the cells inside it, across a flushed segment and the
/// memtable.
#[test]
fn a_box_aggregates_only_its_cells() {
    let mut h = Harness::new();
    let s = schema_2d_f64("rg_box");
    let aid = ArrayId::new(TenantId::new(1), "rg_box");
    h.open(&aid, &s, 0xB1);
    h.put(&aid, vec![cell(0, 0, 1.0), cell(1, 1, 2.0)], 1);
    h.flush(&aid);
    h.put(&aid, vec![cell(2, 2, 3.0), cell(9, 9, 100.0)], 2);

    let region = ArrayRegion::new(int_box(0, 2, 0, 2), None);
    let mean = result_of(&mut h, scalar(&aid, ArrayReducer::Mean, &region));
    assert_eq!(mean.as_f64(), Some(2.0));
}

/// A cell on a polygon's minimum edge is in, one on its maximum edge is
/// out.
#[test]
fn a_polygon_keeps_its_minimum_edges_and_drops_its_maximum_edges() {
    let mut h = Harness::new();
    let s = schema_2d_f64("rg_poly");
    let aid = ArrayId::new(TenantId::new(1), "rg_poly");
    h.open(&aid, &s, 0xB2);
    h.put(
        &aid,
        vec![
            cell(0, 1, 2.0),
            cell(2, 2, 4.0),
            cell(1, 0, 8.0),
            cell(4, 2, 100.0),
            cell(2, 4, 200.0),
        ],
        1,
    );
    h.flush(&aid);

    let region = zone_region(square(0.0, 4.0), Vec::new());
    let mean = result_of(&mut h, scalar(&aid, ArrayReducer::Mean, &region))
        .as_f64()
        .expect("mean");
    assert!((mean - 14.0 / 3.0).abs() < 1e-9, "mean got {mean}");
}

#[test]
fn a_hole_excludes_its_cells() {
    let mut h = Harness::new();
    let s = schema_2d_f64("rg_hole");
    let aid = ArrayId::new(TenantId::new(1), "rg_hole");
    h.open(&aid, &s, 0xB3);
    h.put(
        &aid,
        vec![cell(1, 1, 1.0), cell(4, 4, 50.0), cell(6, 6, 3.0)],
        1,
    );
    h.flush(&aid);

    let region = zone_region(square(0.0, 8.0), vec![square(3.0, 5.0)]);
    let sum = result_of(&mut h, scalar(&aid, ArrayReducer::Sum, &region));
    assert_eq!(sum.as_f64(), Some(4.0));
}

/// A region that holds no cell answers NULL for every reducer, count
/// included, as an aggregate over an empty array does.
#[test]
fn an_empty_region_answers_null() {
    let mut h = Harness::new();
    let s = schema_2d_f64("rg_empty");
    let aid = ArrayId::new(TenantId::new(1), "rg_empty");
    h.open(&aid, &s, 0xB4);
    h.put(&aid, vec![cell(0, 0, 1.0), cell(1, 1, 2.0)], 1);
    h.flush(&aid);

    let region = ArrayRegion::new(int_box(12, 15, 12, 15), None);
    for reducer in [
        ArrayReducer::Sum,
        ArrayReducer::Count,
        ArrayReducer::Min,
        ArrayReducer::Max,
        ArrayReducer::Mean,
    ] {
        let v = result_of(&mut h, scalar(&aid, reducer, &region));
        assert!(v.is_null(), "{reducer:?} over an empty region got {v}");
    }
}

#[test]
fn a_grouped_aggregate_reads_only_the_box() {
    let mut h = Harness::new();
    let s = schema_2d_f64("rg_grp");
    let aid = ArrayId::new(TenantId::new(1), "rg_grp");
    h.open(&aid, &s, 0xB5);
    h.put(
        &aid,
        vec![
            cell(0, 0, 1.0),
            cell(0, 1, 2.0),
            cell(1, 0, 10.0),
            cell(5, 5, 99.0),
        ],
        1,
    );
    h.flush(&aid);

    let region = ArrayRegion::new(int_box(0, 1, 0, 15), None);
    let r = h.send(
        RegionAgg {
            aid: &aid,
            reducer: ArrayReducer::Sum,
            group_by_dim: 0,
            region: &region,
            system_as_of: None,
            return_partial: false,
        }
        .op(),
    );
    assert_eq!(r.status, Status::Ok, "group agg failed: {r:?}");
    let mut totals: Vec<(i64, f64)> = decode_agg_rows(r.payload.as_ref())
        .iter()
        .map(|row| {
            (
                row["group"].as_i64().expect("group"),
                row["result"].as_f64().expect("result"),
            )
        })
        .collect();
    totals.sort_by_key(|(g, _)| *g);
    assert_eq!(totals, vec![(0, 3.0), (1, 10.0)]);
}

/// `AS OF SYSTEM TIME` reads the region at the cutoff, and a cell
/// overwritten across segments counts once at its version.
#[test]
fn a_region_reads_each_cell_once_at_the_cutoff() {
    let mut h = Harness::new();
    let s = schema_2d_f64("rg_asof");
    let aid = ArrayId::new(TenantId::new(1), "rg_asof");
    h.open(&aid, &s, 0xB6);
    let at = |x: i64, y: i64, v: f64, sys: i64| ArrayPutCell {
        system_from_ms: sys,
        ..cell(x, y, v)
    };
    h.put(&aid, vec![at(1, 1, 5.0, 100), at(2, 2, 1.0, 100)], 1);
    h.flush(&aid);
    h.put(&aid, vec![at(1, 1, 7.0, 200)], 2);
    h.flush(&aid);

    let region = ArrayRegion::new(int_box(0, 3, 0, 3), None);
    let count = result_of(&mut h, scalar(&aid, ArrayReducer::Count, &region));
    assert_eq!(
        count.as_f64(),
        Some(2.0),
        "the overwritten cell counts once"
    );
    let live = result_of(&mut h, scalar(&aid, ArrayReducer::Sum, &region));
    assert_eq!(live.as_f64(), Some(8.0));

    let as_of = RegionAgg {
        aid: &aid,
        reducer: ArrayReducer::Sum,
        group_by_dim: -1,
        region: &region,
        system_as_of: Some(150),
        return_partial: false,
    };
    let old = result_of(&mut h, as_of.op());
    assert_eq!(old.as_f64(), Some(6.0), "AS OF reads the first version");
}

/// A distributed partial grouped by a Float64 dim carries the dim value
/// itself as its key, not its bit pattern.
#[test]
fn a_float_group_partial_carries_the_typed_key() {
    let mut h = Harness::new();
    let s = ArraySchemaBuilder::new("rg_lon")
        .dim(DimSpec::new(
            "lon",
            DimType::Float64,
            Domain::new(DomainBound::Float64(0.0), DomainBound::Float64(16.0)),
        ))
        .dim(DimSpec::new(
            "lat",
            DimType::Float64,
            Domain::new(DomainBound::Float64(0.0), DomainBound::Float64(16.0)),
        ))
        .attr(AttrSpec::new("v", AttrType::Float64, true))
        .tile_extents(vec![4, 4])
        .build()
        .unwrap();
    let aid = ArrayId::new(TenantId::new(1), "rg_lon");
    h.open(&aid, &s, 0xB7);
    let at = |lon: f64, lat: f64, v: f64, sur: u32| ArrayPutCell {
        coord: vec![CoordValue::Float64(lon), CoordValue::Float64(lat)],
        attrs: vec![CellValue::Float64(v)],
        surrogate: Surrogate(sur),
        system_from_ms: 0,
        valid_from_ms: 0,
        valid_until_ms: i64::MAX,
    };
    h.put(
        &aid,
        vec![
            at(1.5, 1.0, 1.0, 1),
            at(1.5, 2.0, 2.0, 2),
            at(2.5, 1.0, 4.0, 3),
            at(9.5, 9.0, 8.0, 4),
        ],
        1,
    );

    let region = zone_region(square(0.0, 5.0), Vec::new());
    let r = h.send(
        RegionAgg {
            aid: &aid,
            reducer: ArrayReducer::Sum,
            group_by_dim: 0,
            region: &region,
            system_as_of: None,
            return_partial: true,
        }
        .op(),
    );
    assert_eq!(r.status, Status::Ok, "partial agg failed: {r:?}");
    let (mut partials, _): (Vec<ArrayAggPartial>, bool) =
        zerompk::from_msgpack(r.payload.as_ref()).expect("partial tuple");
    partials.sort_by(|a, b| a.group_key.cmp(&b.group_key));
    let got: Vec<(ArrayAggGroupKey, f64)> = partials
        .iter()
        .map(|p| (p.group_key.clone(), p.sum.as_f64()))
        .collect();
    assert_eq!(
        got,
        vec![
            (ArrayAggGroupKey::Float64(1.5), 3.0),
            (ArrayAggGroupKey::Float64(2.5), 4.0),
        ]
    );
}

#[test]
fn aggregate_out_of_range_group_by_dim_errors() {
    let mut h = Harness::new();
    let s = schema_2d_f64("t6_bad_dim");
    let aid = ArrayId::new(TenantId::new(1), "t6_bad_dim");
    h.open(&aid, &s, 0xAD);
    h.put(&aid, vec![cell(0, 0, 1.0)], 1);

    let r = h.send(ArrayOp::Aggregate {
        array_id: aid,
        attr_idx: 0,
        reducer: ArrayReducer::Sum,
        group_by_dim: 2,
        cell_filter: None,
        return_partial: false,
        shard_bucket: None,
        system_time: nodedb_types::SystemTimeScope::Current,
        valid_at_ms: None,
        region_msgpack: Vec::new(),
        physical: false,
    });
    assert_eq!(r.status, Status::Error);
    assert!(matches!(
        r.error_code.as_deref(),
        Some(ErrorCode::Internal { detail }) if detail.contains("group_by_dim 2 of 2 dims")
    ));
}
