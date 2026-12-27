use std::sync::Arc;
use std::time::{Duration, Instant};

use nodedb_array::query::slice::{DimRange, Slice as ArraySlice};
use nodedb_array::schema::ArraySchema;
use nodedb_array::schema::ArraySchemaBuilder;
use nodedb_array::schema::attr_spec::{AttrSpec, AttrType};
use nodedb_array::schema::dim_spec::{DimSpec, DimType};
use nodedb_array::types::cell_value::value::CellValue;
use nodedb_array::types::coord::value::CoordValue;
use nodedb_array::types::domain::{Domain, DomainBound};
use nodedb_bridge::buffer::{Consumer, Producer, RingBuffer};

use nodedb_types::{Surrogate, SurrogateBitmap};

use crate::bridge::dispatch::{BridgeRequest, BridgeResponse};
use crate::bridge::envelope::{ErrorCode, PhysicalPlan, Priority, Request, Status};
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

/// The named rows of a slice response, one `{x, y, v}` map per cell.
fn decode_slice_rows(bytes: &[u8]) -> Vec<serde_json::Map<String, serde_json::Value>> {
    // Slice responses are wrapped in `ArraySliceResponse { rows_msgpack, truncated_before_horizon }`.
    use crate::data::executor::response_codec::ArraySliceResponse;
    let envelope: ArraySliceResponse =
        zerompk::from_msgpack(bytes).expect("ArraySliceResponse envelope decode");
    let json = nodedb_types::msgpack_to_json_string(&envelope.rows_msgpack)
        .expect("slice rows msgpack→json");
    let rows: Vec<serde_json::Value> = serde_json::from_str(&json).expect("slice rows json parse");
    rows.into_iter()
        .map(|row| match row {
            serde_json::Value::Object(map) => map,
            other => panic!("slice row is not a map: {other}"),
        })
        .collect()
}

fn row_v(row: &serde_json::Map<String, serde_json::Value>) -> f64 {
    row.get("v")
        .and_then(serde_json::Value::as_f64)
        .unwrap_or_else(|| panic!("row has no float `v`: {row:?}"))
}

#[test]
fn slice_returns_only_cells_in_range() {
    let mut h = Harness::new();
    let s = schema_2d_f64("t6_slice");
    let aid = ArrayId::new(TenantId::new(1), "t6_slice");
    h.open(&aid, &s, 0xA1);
    h.put(
        &aid,
        vec![
            cell(0, 0, 1.0),
            cell(1, 1, 2.0),
            cell(5, 5, 3.0),
            cell(7, 7, 4.0),
        ],
        100,
    );
    h.flush(&aid);

    // Slice x in [4, 9]: expects (5,5)=3 and (7,7)=4.
    let slice = ArraySlice::new(vec![
        Some(DimRange::new(DomainBound::Int64(4), DomainBound::Int64(9))),
        None,
    ]);
    let slice_bytes = zerompk::to_msgpack_vec(&slice).unwrap();
    let r = h.send(ArrayOp::Slice {
        array_id: aid.clone(),
        slice_msgpack: slice_bytes,
        attr_projection: vec![],
        limit: None,
        cell_filter: None,
        shard_bucket: None,
        system_time: nodedb_types::SystemTimeScope::Current,
        valid_at_ms: None,
        zone_msgpack: Vec::new(),
        physical: false,
    });
    assert_eq!(r.status, Status::Ok, "slice failed: {r:?}");
    let rows = decode_slice_rows(r.payload.as_ref());
    assert_eq!(rows.len(), 2, "expected two cells, got {rows:?}");
    let mut coords: Vec<(i64, i64)> = rows
        .iter()
        .map(|row| (row["x"].as_i64().expect("x"), row["y"].as_i64().expect("y")))
        .collect();
    coords.sort();
    assert_eq!(coords, vec![(5, 5), (7, 7)]);
    let sums: f64 = rows.iter().map(row_v).sum();
    assert!((sums - 7.0).abs() < 1e-9);
}

#[test]
fn slice_all_versions_emits_audit_log_ascending() {
    let mut h = Harness::new();
    let s = schema_2d_f64("t6_audit");
    let aid = ArrayId::new(TenantId::new(1), "t6_audit");
    h.open(&aid, &s, 0xA7);

    // Three system-time versions of the same cell (0,0), each sealed into
    // its own segment so they are distinct retained tile-versions.
    let mk = |v: f64, sys: i64| ArrayPutCell {
        coord: vec![CoordValue::Int64(0), CoordValue::Int64(0)],
        attrs: vec![CellValue::Float64(v)],
        surrogate: Surrogate::new(1),
        system_from_ms: sys,
        valid_from_ms: 0,
        valid_until_ms: i64::MAX,
    };
    h.put(&aid, vec![mk(1.0, 100)], 1);
    h.flush(&aid);
    h.put(&aid, vec![mk(2.0, 200)], 2);
    h.flush(&aid);
    h.put(&aid, vec![mk(3.0, 300)], 3);
    h.flush(&aid);

    let slice = ArraySlice::new(vec![None, None]);
    let slice_bytes = zerompk::to_msgpack_vec(&slice).unwrap();
    let r = h.send(ArrayOp::Slice {
        array_id: aid.clone(),
        slice_msgpack: slice_bytes,
        attr_projection: vec![],
        limit: None,
        cell_filter: None,
        shard_bucket: None,
        system_time: nodedb_types::SystemTimeScope::AllVersions,
        valid_at_ms: None,
        zone_msgpack: Vec::new(),
        physical: false,
    });
    assert_eq!(r.status, Status::Ok, "all-versions slice failed: {r:?}");

    // Read the envelope directly to check the horizon flag too.
    use crate::data::executor::response_codec::ArraySliceResponse;
    let env: ArraySliceResponse =
        zerompk::from_msgpack(r.payload.as_ref()).expect("ArraySliceResponse envelope");
    assert!(
        !env.truncated_before_horizon,
        "AllVersions applies no system-time horizon"
    );
    let json = nodedb_types::msgpack_to_json_string(&env.rows_msgpack).expect("rows msgpack→json");
    let rows: Vec<serde_json::Value> = serde_json::from_str(&json).expect("rows json parse");

    let got: Vec<(i64, f64)> = rows
        .iter()
        .map(|row| {
            let ts = row
                .get("_ts_system")
                .and_then(|v| v.as_i64())
                .expect("_ts_system column present on audit-log rows");
            let v = row
                .get("v")
                .and_then(|v| v.as_f64())
                .expect("attr `v` value");
            (ts, v)
        })
        .collect();
    assert_eq!(
        got,
        vec![(100, 1.0), (200, 2.0), (300, 3.0)],
        "audit log must return every version ascending by system time"
    );
}

#[test]
fn slice_cell_filter_excludes_non_member_surrogates() {
    let mut h = Harness::new();
    let s = schema_2d_f64("t6_sf_slice");
    let aid = ArrayId::new(TenantId::new(1), "t6_sf_slice");
    h.open(&aid, &s, 0xC1);
    // Three cells in the same tile region; surrogates 1, 2, 3.
    h.put(
        &aid,
        vec![
            cell_sur(0, 0, 10.0, 1),
            cell_sur(1, 1, 20.0, 2),
            cell_sur(2, 2, 30.0, 3),
        ],
        1,
    );
    h.flush(&aid);

    // Filter allows only surrogates 1 and 3 — surrogate 2 must be absent.
    let mut bm = SurrogateBitmap::new();
    bm.insert(Surrogate(1));
    bm.insert(Surrogate(3));

    let slice = nodedb_array::query::slice::Slice::new(vec![None, None]);
    let slice_bytes = zerompk::to_msgpack_vec(&slice).unwrap();
    let r = h.send(ArrayOp::Slice {
        array_id: aid.clone(),
        slice_msgpack: slice_bytes,
        attr_projection: vec![],
        limit: None,
        cell_filter: Some(bm),
        shard_bucket: None,
        system_time: nodedb_types::SystemTimeScope::Current,
        valid_at_ms: None,
        zone_msgpack: Vec::new(),
        physical: false,
    });
    assert_eq!(r.status, Status::Ok, "slice+filter failed: {r:?}");
    let rows = decode_slice_rows(r.payload.as_ref());
    assert_eq!(rows.len(), 2, "expected 2 cells, got {rows:?}");
    let total: f64 = rows.iter().map(row_v).sum();
    // 10.0 + 30.0 = 40.0; 20.0 must have been excluded.
    assert!((total - 40.0).abs() < 1e-9, "total got {total}");
}

fn schema_full_range_2d(name: &str) -> ArraySchema {
    let full = || Domain::new(DomainBound::Int64(i64::MIN), DomainBound::Int64(i64::MAX));
    ArraySchemaBuilder::new(name)
        .dim(DimSpec::new("x", DimType::Int64, full()))
        .dim(DimSpec::new("y", DimType::Int64, full()))
        .attr(AttrSpec::new("v", AttrType::Float64, true))
        .tile_extents(vec![1, 1])
        .build()
        .unwrap()
}

fn slice_in_bucket(
    h: &mut Harness,
    aid: &ArrayId,
    bucket: Option<ShardBucket>,
) -> Vec<serde_json::Map<String, serde_json::Value>> {
    let slice = ArraySlice::new(vec![None, None]);
    let r = h.send(ArrayOp::Slice {
        array_id: aid.clone(),
        slice_msgpack: zerompk::to_msgpack_vec(&slice).unwrap(),
        attr_projection: vec![],
        limit: None,
        cell_filter: None,
        shard_bucket: bucket,
        system_time: nodedb_types::SystemTimeScope::Current,
        valid_at_ms: None,
        zone_msgpack: Vec::new(),
        physical: false,
    });
    assert_eq!(r.status, Status::Ok, "slice failed: {r:?}");
    decode_slice_rows(r.payload.as_ref())
}

/// A pixel-mode schema over [`schema_2d_f64`]: 1-degree pixels from
/// (100°E, 8°N), x the column, y the row, in WGS 84.
fn georef_schema(name: &str) -> ArraySchema {
    schema_2d_f64(name)
        .with_georef(Some(nodedb_array::schema::ArrayGeoref {
            srid: nodedb_types::geometry::Srid::WGS84,
            x_dim: 0,
            y_dim: 1,
            transform: Some(nodedb_array::schema::GeoTransform([
                100.0, 1.0, 0.0, 8.0, 0.0, -1.0,
            ])),
        }))
        .unwrap()
}

/// A 4326 zone from 101°E to 103°E and 5°N to 7°N, framed over `schema`.
/// It holds the pixels with x in 1..=2 and y in 1..=2.
fn lon_lat_zone(schema: &ArraySchema) -> Vec<u8> {
    use nodedb_array::query::region::ZonePolygon;
    use nodedb_array::query::zone_frame::build_zone_frame;
    let polygons = vec![ZonePolygon {
        exterior: vec![
            [101.0, 5.0],
            [103.0, 5.0],
            [103.0, 7.0],
            [101.0, 7.0],
            [101.0, 5.0],
        ],
        holes: Vec::new(),
    }];
    let frame = build_zone_frame(
        schema,
        nodedb_types::geometry::Srid::WGS84,
        &polygons,
        &nodedb_crs::CrsContext::builtin_only(),
    )
    .expect("frame");
    zerompk::to_msgpack_vec(&PolygonZone {
        x_dim: 0,
        y_dim: 1,
        polygons,
        frame: Some(frame),
    })
    .unwrap()
}

fn sorted_coords(rows: &[serde_json::Map<String, serde_json::Value>]) -> Vec<(i64, i64)> {
    let mut coords: Vec<(i64, i64)> = rows.iter().map(row_coords).collect();
    coords.sort();
    coords
}

#[test]
fn slice_with_a_zone_returns_only_the_cells_inside_it() {
    let mut h = Harness::new();
    let s = georef_schema("t6_zone");
    let aid = ArrayId::new(TenantId::new(1), "t6_zone");
    h.open(&aid, &s, 0xD1);
    let cells: Vec<ArrayPutCell> = (0..5)
        .flat_map(|x| (0..5).map(move |y| cell(x, y, (x * 5 + y) as f64)))
        .collect();
    h.put(&aid, cells, 1);
    h.flush(&aid);

    let slice = ArraySlice::new(vec![None, None]);
    let r = h.send(ArrayOp::Slice {
        array_id: aid.clone(),
        slice_msgpack: zerompk::to_msgpack_vec(&slice).unwrap(),
        attr_projection: vec![],
        limit: None,
        cell_filter: None,
        shard_bucket: None,
        system_time: nodedb_types::SystemTimeScope::Current,
        valid_at_ms: None,
        zone_msgpack: lon_lat_zone(&s),
        physical: false,
    });
    assert_eq!(r.status, Status::Ok, "zone slice failed: {r:?}");
    let rows = decode_slice_rows(r.payload.as_ref());
    assert_eq!(
        sorted_coords(&rows),
        vec![(1, 1), (1, 2), (2, 1), (2, 2)],
        "pixel centres 101.5..102.5°E, 5.5..6.5°N"
    );
}

#[test]
fn slice_all_versions_with_a_zone_keeps_only_the_cells_inside_it() {
    let mut h = Harness::new();
    let s = georef_schema("t6_zone_av");
    let aid = ArrayId::new(TenantId::new(1), "t6_zone_av");
    h.open(&aid, &s, 0xD2);
    let at = |x: i64, y: i64, v: f64, sys: i64| ArrayPutCell {
        system_from_ms: sys,
        ..cell(x, y, v)
    };
    h.put(&aid, vec![at(1, 1, 1.0, 100), at(4, 4, 9.0, 100)], 1);
    h.flush(&aid);
    h.put(&aid, vec![at(1, 1, 2.0, 200), at(4, 4, 8.0, 200)], 2);
    h.flush(&aid);

    let slice = ArraySlice::new(vec![None, None]);
    let r = h.send(ArrayOp::Slice {
        array_id: aid.clone(),
        slice_msgpack: zerompk::to_msgpack_vec(&slice).unwrap(),
        attr_projection: vec![],
        limit: None,
        cell_filter: None,
        shard_bucket: None,
        system_time: nodedb_types::SystemTimeScope::AllVersions,
        valid_at_ms: None,
        zone_msgpack: lon_lat_zone(&s),
        physical: false,
    });
    assert_eq!(r.status, Status::Ok, "zone audit slice failed: {r:?}");
    let rows = decode_slice_rows(r.payload.as_ref());
    let got: Vec<((i64, i64), f64)> = rows.iter().map(|r| (row_coords(r), row_v(r))).collect();
    assert_eq!(
        got,
        vec![((1, 1), 1.0), ((1, 1), 2.0)],
        "both versions of the cell inside the zone, none of the cell outside it"
    );
}

fn row_coords(row: &serde_json::Map<String, serde_json::Value>) -> (i64, i64) {
    (
        row["x"].as_i64().expect("x coord"),
        row["y"].as_i64().expect("y coord"),
    )
}

/// Over every bucket, the shard filter returns each cell exactly once.
#[test]
fn shard_buckets_partition_the_cells_of_a_full_range_array() {
    let mut h = Harness::new();
    let s = schema_full_range_2d("t6_buckets");
    let aid = ArrayId::new(TenantId::new(1), "t6_buckets");
    h.open(&aid, &s, 0xB1);
    let cells: Vec<ArrayPutCell> = (0..8)
        .flat_map(|x| (0..8).map(move |y| cell(x, y, (x * 8 + y) as f64)))
        .collect();
    h.put(&aid, cells, 1);
    h.flush(&aid);

    let prefix_bits = 8u8;
    let mut seen: Vec<String> = Vec::new();
    let mut non_empty = 0usize;
    for bucket in 0..(1u32 << prefix_bits) {
        let rows = slice_in_bucket(
            &mut h,
            &aid,
            Some(ShardBucket {
                bucket,
                prefix_bits,
            }),
        );
        if !rows.is_empty() {
            non_empty += 1;
        }
        seen.extend(rows.iter().map(|r| format!("{:?}", row_coords(r))));
    }
    assert_eq!(
        seen.len(),
        64,
        "every cell is returned by exactly one bucket"
    );
    seen.sort();
    seen.dedup();
    assert_eq!(seen.len(), 64, "no cell is returned by two buckets");
    assert!(non_empty >= 32, "64 tiles land in only {non_empty} buckets");
    assert_eq!(slice_in_bucket(&mut h, &aid, None).len(), 64);
}

/// Two tiles `2^bits` apart share one key, so they share one bucket, and
/// a read of that bucket returns both cells.
#[test]
fn tiles_that_share_a_key_route_together_and_both_cells_read_back() {
    let mut h = Harness::new();
    let s = schema_full_range_2d("t6_collide");
    let aid = ArrayId::new(TenantId::new(1), "t6_collide");
    h.open(&aid, &s, 0xB2);
    let far = 1i64 << nodedb_array::coord::bits_per_dim(2);
    let near_coord = [CoordValue::Int64(3), CoordValue::Int64(5)];
    let far_coord = [CoordValue::Int64(3 + far), CoordValue::Int64(5)];
    let key = nodedb_array::tile::cell_tile_prefix(&s, &near_coord).unwrap();
    assert_eq!(
        nodedb_array::tile::cell_tile_prefix(&s, &far_coord).unwrap(),
        key,
        "the fixture's two tiles share one key"
    );
    h.put(
        &aid,
        vec![cell_sur(3, 5, 1.0, 7), cell_sur(3 + far, 5, 2.0, 8)],
        1,
    );
    h.flush(&aid);

    let prefix_bits = 8u8;
    let owner = ShardBucket {
        bucket: nodedb_types::array_route::prefix_bucket(key, prefix_bits),
        prefix_bits,
    };
    let rows = slice_in_bucket(&mut h, &aid, Some(owner));
    assert_eq!(
        rows.len(),
        2,
        "both cells of the shared key read back: {rows:?}"
    );
    let other = ShardBucket {
        bucket: (owner.bucket + 1) % (1u32 << prefix_bits),
        prefix_bits,
    };
    assert!(slice_in_bucket(&mut h, &aid, Some(other)).is_empty());
}

#[test]
fn slice_limit_zero_returns_no_rows_current_and_all_versions() {
    let mut h = Harness::new();
    let s = schema_2d_f64("t6_limit0");
    let aid = ArrayId::new(TenantId::new(1), "t6_limit0");
    h.open(&aid, &s, 0xD3);
    h.put(&aid, vec![cell(0, 0, 1.0), cell(1, 1, 2.0)], 1);
    h.flush(&aid);

    let slice_bytes = zerompk::to_msgpack_vec(&ArraySlice::new(vec![None, None])).unwrap();
    for scope in [
        nodedb_types::SystemTimeScope::Current,
        nodedb_types::SystemTimeScope::AllVersions,
    ] {
        let r = h.send(ArrayOp::Slice {
            array_id: aid.clone(),
            slice_msgpack: slice_bytes.clone(),
            attr_projection: vec![],
            limit: Some(0),
            cell_filter: None,
            shard_bucket: None,
            system_time: scope,
            valid_at_ms: None,
            zone_msgpack: Vec::new(),
            physical: false,
        });
        assert_eq!(r.status, Status::Ok, "limit=Some(0) slice failed: {r:?}");
        assert!(
            decode_slice_rows(r.payload.as_ref()).is_empty(),
            "limit=Some(0) must return no rows for {scope:?}"
        );
    }
}

#[test]
fn slice_all_versions_bounded_limit_returns_earliest_across_prefixes() {
    let mut h = Harness::new();
    let s = schema_2d_f64("t6_bounded_av");
    let aid = ArrayId::new(TenantId::new(1), "t6_bounded_av");
    h.open(&aid, &s, 0xA8);
    let at = |x: i64, y: i64, v: f64, sys: i64| ArrayPutCell {
        system_from_ms: sys,
        ..cell(x, y, v)
    };
    // Write versions in ascending system time across 4 prefixes, with the
    // earliest timestamps on the highest Hilbert prefix and newest on prefix 0.
    h.put(&aid, vec![at(12, 12, 10.0, 10)], 1);
    h.put(&aid, vec![at(12, 12, 15.0, 15)], 2);
    h.flush(&aid);
    h.put(&aid, vec![at(8, 8, 20.0, 20)], 3);
    h.put(&aid, vec![at(4, 4, 30.0, 30)], 4);
    h.flush(&aid);
    h.put(&aid, vec![at(0, 0, 50.0, 50)], 5);
    h.put(&aid, vec![at(0, 0, 90.0, 90)], 6);

    let slice = ArraySlice::new(vec![None, None]);
    let r = h.send(ArrayOp::Slice {
        array_id: aid.clone(),
        slice_msgpack: zerompk::to_msgpack_vec(&slice).unwrap(),
        attr_projection: vec![],
        limit: Some(3),
        cell_filter: None,
        shard_bucket: None,
        system_time: nodedb_types::SystemTimeScope::AllVersions,
        valid_at_ms: None,
        zone_msgpack: Vec::new(),
        physical: false,
    });
    assert_eq!(
        r.status,
        Status::Ok,
        "bounded all-versions slice failed: {r:?}"
    );
    let rows = decode_slice_rows(r.payload.as_ref());
    let got: Vec<(i64, (i64, i64), f64)> = rows
        .iter()
        .map(|row| {
            (
                row["_ts_system"].as_i64().expect("_ts_system"),
                row_coords(row),
                row_v(row),
            )
        })
        .collect();
    assert_eq!(
        got,
        vec![
            (10, (12, 12), 10.0),
            (15, (12, 12), 15.0),
            (20, (8, 8), 20.0),
        ]
    );
}

/// Versions of one system time come in coordinate order. The tile that holds
/// `(0, 12)` comes after the tile that holds `(4, 0)` in the store.
#[test]
fn slice_all_versions_of_one_system_time_come_in_coordinate_order() {
    let mut h = Harness::new();
    let s = schema_2d_f64("t6_tie_av");
    let aid = ArrayId::new(TenantId::new(1), "t6_tie_av");
    h.open(&aid, &s, 0xAA);
    let at = |x: i64, y: i64, v: f64| ArrayPutCell {
        system_from_ms: 10,
        ..cell(x, y, v)
    };
    h.put(&aid, vec![at(12, 0, 3.0), at(4, 0, 2.0), at(0, 12, 1.0)], 1);
    h.flush(&aid);

    for (limit, expected) in [
        (Some(2), vec![(0, 12), (4, 0)]),
        (None, vec![(0, 12), (4, 0), (12, 0)]),
    ] {
        let r = h.send(ArrayOp::Slice {
            array_id: aid.clone(),
            slice_msgpack: zerompk::to_msgpack_vec(&ArraySlice::new(vec![None, None])).unwrap(),
            attr_projection: vec![],
            limit,
            cell_filter: None,
            shard_bucket: None,
            system_time: nodedb_types::SystemTimeScope::AllVersions,
            valid_at_ms: None,
            zone_msgpack: Vec::new(),
            physical: false,
        });
        assert_eq!(r.status, Status::Ok, "{r:?}");
        let rows = decode_slice_rows(r.payload.as_ref());
        let got: Vec<(i64, i64)> = rows.iter().map(row_coords).collect();
        assert_eq!(got, expected, "limit {limit:?}");
    }
}

#[test]
fn slice_all_versions_cell_filter_exclusions_do_not_consume_limit() {
    let mut h = Harness::new();
    let s = schema_2d_f64("t6_filter_av");
    let aid = ArrayId::new(TenantId::new(1), "t6_filter_av");
    h.open(&aid, &s, 0xA9);
    let at = |x: i64, y: i64, v: f64, sur: u32, sys: i64| ArrayPutCell {
        system_from_ms: sys,
        ..cell_sur(x, y, v, sur)
    };
    h.put(&aid, vec![at(0, 0, 1.0, 1, 10)], 1);
    h.put(&aid, vec![at(1, 1, 2.0, 2, 20)], 2);
    h.flush(&aid);
    h.put(&aid, vec![at(2, 2, 3.0, 3, 30)], 3);
    h.put(&aid, vec![at(3, 3, 4.0, 4, 40)], 4);

    let mut bm = SurrogateBitmap::new();
    bm.insert(Surrogate(2));
    bm.insert(Surrogate(4));

    let slice = ArraySlice::new(vec![None, None]);
    let r = h.send(ArrayOp::Slice {
        array_id: aid.clone(),
        slice_msgpack: zerompk::to_msgpack_vec(&slice).unwrap(),
        attr_projection: vec![],
        limit: Some(2),
        cell_filter: Some(bm),
        shard_bucket: None,
        system_time: nodedb_types::SystemTimeScope::AllVersions,
        valid_at_ms: None,
        zone_msgpack: Vec::new(),
        physical: false,
    });
    assert_eq!(
        r.status,
        Status::Ok,
        "filtered bounded all-versions failed: {r:?}"
    );
    let rows = decode_slice_rows(r.payload.as_ref());
    let got: Vec<(i64, f64)> = rows
        .iter()
        .map(|row| (row["_ts_system"].as_i64().expect("_ts_system"), row_v(row)))
        .collect();
    assert_eq!(got, vec![(20, 2.0), (40, 4.0)]);
}

#[test]
fn slice_all_versions_unbounded_exceeding_scan_budget_returns_resources_exhausted() {
    let mut h = Harness::new();
    let s = schema_2d_f64("t6_budget_av");
    let aid = ArrayId::new(TenantId::new(1), "t6_budget_av");
    h.open(&aid, &s, 0xAA);
    let at = |x: i64, y: i64, v: f64, sys: i64| ArrayPutCell {
        system_from_ms: sys,
        ..cell(x, y, v)
    };
    h.put(
        &aid,
        vec![
            at(0, 0, 1.0, 10),
            at(1, 1, 2.0, 20),
            at(2, 2, 3.0, 30),
            at(3, 3, 4.0, 40),
        ],
        1,
    );
    h.flush(&aid);
    h.core.query_tuning.max_scan_result_bytes = 64;

    let slice = ArraySlice::new(vec![None, None]);
    let r = h.send(ArrayOp::Slice {
        array_id: aid.clone(),
        slice_msgpack: zerompk::to_msgpack_vec(&slice).unwrap(),
        attr_projection: vec![],
        limit: None,
        cell_filter: None,
        shard_bucket: None,
        system_time: nodedb_types::SystemTimeScope::AllVersions,
        valid_at_ms: None,
        zone_msgpack: Vec::new(),
        physical: false,
    });
    assert_eq!(r.status, Status::Error);
    assert!(
        matches!(r.error_code.as_deref(), Some(ErrorCode::ResourcesExhausted)),
        "{:?}",
        r.error_code
    );
}
