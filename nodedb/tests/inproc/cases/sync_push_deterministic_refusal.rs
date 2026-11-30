// SPDX-License-Identifier: BUSL-1.1

//! End-to-end WebSocket sync pushes that fail deterministically on the Data
//! Plane (or CP resolve).
//!
//! Each engine rejects the invalid `seq = 1` frame with `AckStatus::Rejected`
//! and `applied_seq == 1`, keeps the session open, and applies the valid
//! `seq = 2` frame with `AckStatus::Applied` and `applied_seq == 2`.

use std::collections::HashMap;

use nodedb_codec::GorillaEncoder;
use nodedb_types::geometry::{Geometry, Srid, SridGeometry};
use nodedb_types::sync::wire::{
    AckStatus, ColumnarInsertAckMsg, ColumnarInsertMsg, KvPushAckMsg, KvPushMsg, KvPushOp,
    SpatialInsertAckMsg, SpatialInsertMsg, SyncMessageType, TimeseriesAckMsg, TimeseriesPushMsg,
    VectorInsertAckMsg, VectorInsertMsg,
};
use nodedb_types::value::Value;

use super::sync_push_support::{Harness, Ws, next_of, send};

async fn rw_session(h: &Harness, lite_id: &str) -> Ws {
    let (ws, ack) = h.lite_session(lite_id, &["readwrite"], lite_id, 1).await;
    assert_ne!(ack.producer_id, 0);
    ws
}

async fn send_and_decode<Req: zerompk::ToMessagePack, Ack: for<'a> zerompk::FromMessagePack<'a>>(
    ws: &mut Ws,
    req_ty: SyncMessageType,
    ack_ty: SyncMessageType,
    msg: &Req,
    seq: u64,
) -> Ack {
    send(ws, req_ty, msg).await;
    next_of(ws, ack_ty)
        .await
        .unwrap_or_else(|| panic!("push seq {seq} got no ack: session closed or stalled"))
        .decode_body()
        .expect("ack decodes")
}

fn columnar_msg(collection: &str, v: i64, seq: u64) -> ColumnarInsertMsg {
    let row = vec![Value::Integer(seq as i64), Value::Integer(v)];
    ColumnarInsertMsg {
        lite_id: "det-col".into(),
        collection: collection.into(),
        rows: vec![zerompk::to_msgpack_vec(&row).expect("encode row")],
        batch_id: seq,
        schema_bytes: Vec::new(),
        producer_id: 0,
        epoch: 0,
        seq,
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn columnar_deterministic_refusal_consumes_seq_and_admits_next() {
    let h = Harness::start().await;
    h.exec("CREATE COLLECTION det_col (id INT PRIMARY KEY, v SMALLINT) WITH (engine='columnar')")
        .await;
    h.exec("INSERT INTO det_col (id, v) VALUES (0, 1)").await;
    let mut ws = rw_session(&h, "det-col").await;

    let rejected: ColumnarInsertAckMsg = send_and_decode(
        &mut ws,
        SyncMessageType::ColumnarInsert,
        SyncMessageType::ColumnarInsertAck,
        &columnar_msg("det_col", 40_000, 1),
        1,
    )
    .await;
    assert!(
        matches!(rejected.status, AckStatus::Rejected { .. }),
        "{rejected:?}"
    );
    assert_eq!(rejected.applied_seq, 1);
    assert_eq!(rejected.accepted, 0);
    assert_eq!(rejected.rejected, 1);

    let applied: ColumnarInsertAckMsg = send_and_decode(
        &mut ws,
        SyncMessageType::ColumnarInsert,
        SyncMessageType::ColumnarInsertAck,
        &columnar_msg("det_col", 7, 2),
        2,
    )
    .await;
    assert_eq!(applied.status, AckStatus::Applied);
    assert_eq!(applied.applied_seq, 2);
    assert_eq!(applied.accepted, 1);
    assert_eq!(applied.rejected, 0);
}

fn timeseries_msg(collection: &str, ts_ms: i64, val: f64, seq: u64) -> TimeseriesPushMsg {
    let mut ts_enc = GorillaEncoder::new();
    ts_enc.encode(ts_ms, 0.0);
    let mut val_enc = GorillaEncoder::new();
    val_enc.encode(0, val);
    TimeseriesPushMsg {
        lite_id: "det-ts".into(),
        batch_id: seq,
        collection: collection.into(),
        ts_block: ts_enc.finish(),
        val_block: val_enc.finish(),
        series_block: 1u64.to_le_bytes().to_vec(),
        sample_count: 1,
        min_ts: ts_ms,
        max_ts: ts_ms,
        watermarks: HashMap::new(),
        producer_id: 0,
        epoch: 0,
        seq,
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn timeseries_deterministic_refusal_consumes_seq_and_admits_next() {
    let h = Harness::start().await;
    h.exec(
        "CREATE COLLECTION det_ts COLUMNS (id TEXT, ts BIGINT TIME_KEY, value FLOAT) \
         WITH (engine='timeseries')",
    )
    .await;
    let mut ws = rw_session(&h, "det-ts").await;

    let rejected: TimeseriesAckMsg = send_and_decode(
        &mut ws,
        SyncMessageType::TimeseriesPush,
        SyncMessageType::TimeseriesAck,
        &timeseries_msg("det_ts", 1_000, f64::NAN, 1),
        1,
    )
    .await;
    assert!(
        matches!(rejected.status, AckStatus::Rejected { .. }),
        "{rejected:?}"
    );
    assert_eq!(rejected.applied_seq, 1);
    assert_eq!(rejected.accepted, 0);
    assert_eq!(rejected.rejected, 1);

    let applied: TimeseriesAckMsg = send_and_decode(
        &mut ws,
        SyncMessageType::TimeseriesPush,
        SyncMessageType::TimeseriesAck,
        &timeseries_msg("det_ts", 2_000, 42.0, 2),
        2,
    )
    .await;
    assert_eq!(applied.status, AckStatus::Applied);
    assert_eq!(applied.applied_seq, 2);
    assert_eq!(applied.accepted, 1);
    assert_eq!(applied.rejected, 0);
}

fn kv_msg(collection: &str, key: &str, n: i64, seq: u64) -> KvPushMsg {
    let row = Value::Object(HashMap::from([
        ("key".into(), Value::String(key.into())),
        ("n".into(), Value::Integer(n)),
    ]));
    KvPushMsg {
        lite_id: "det-kv".into(),
        collection: collection.into(),
        key: key.as_bytes().to_vec(),
        op: KvPushOp::Put {
            row: nodedb_types::value_to_msgpack(&row).expect("encode row"),
            expire_at_ms: 0,
        },
        batch_id: seq,
        producer_id: 0,
        epoch: 0,
        seq,
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn kv_deterministic_refusal_consumes_seq_and_admits_next() {
    let h = Harness::start().await;
    h.exec("CREATE COLLECTION det_kv (key STRING PRIMARY KEY, n SMALLINT) WITH (engine='kv')")
        .await;
    let mut ws = rw_session(&h, "det-kv").await;

    let rejected: KvPushAckMsg = send_and_decode(
        &mut ws,
        SyncMessageType::KvPush,
        SyncMessageType::KvPushAck,
        &kv_msg("det_kv", "k1", 40_000, 1),
        1,
    )
    .await;
    assert!(
        matches!(rejected.status, AckStatus::Rejected { .. }),
        "{rejected:?}"
    );
    assert_eq!(rejected.applied_seq, 1);
    assert!(!rejected.accepted);

    let applied: KvPushAckMsg = send_and_decode(
        &mut ws,
        SyncMessageType::KvPush,
        SyncMessageType::KvPushAck,
        &kv_msg("det_kv", "k2", 7, 2),
        2,
    )
    .await;
    assert_eq!(applied.status, AckStatus::Applied);
    assert_eq!(applied.applied_seq, 2);
    assert!(applied.accepted);
}

fn vector_msg(collection: &str, id: &str, vec: Vec<f32>, seq: u64) -> VectorInsertMsg {
    let dim = vec.len();
    VectorInsertMsg {
        lite_id: "det-vec".into(),
        collection: collection.into(),
        id: id.into(),
        vector: vec,
        dim,
        field_name: "embedding".into(),
        batch_id: seq,
        producer_id: 0,
        epoch: 0,
        seq,
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn vector_deterministic_refusal_consumes_seq_and_admits_next() {
    let h = Harness::start().await;
    h.exec("CREATE COLLECTION det_vec TYPE document").await;
    h.exec("CREATE VECTOR INDEX idx_det_vec ON det_vec (embedding) METRIC cosine DIM 4")
        .await;
    let mut ws = rw_session(&h, "det-vec").await;

    let rejected: VectorInsertAckMsg = send_and_decode(
        &mut ws,
        SyncMessageType::VectorInsert,
        SyncMessageType::VectorInsertAck,
        &vector_msg("det_vec", "v1", vec![1.0, 2.0], 1),
        1,
    )
    .await;
    assert!(
        matches!(rejected.status, AckStatus::Rejected { .. }),
        "{rejected:?}"
    );
    assert_eq!(rejected.applied_seq, 1);
    assert!(!rejected.accepted);

    let applied: VectorInsertAckMsg = send_and_decode(
        &mut ws,
        SyncMessageType::VectorInsert,
        SyncMessageType::VectorInsertAck,
        &vector_msg("det_vec", "v2", vec![1.0, 2.0, 3.0, 4.0], 2),
        2,
    )
    .await;
    assert_eq!(applied.status, AckStatus::Applied);
    assert_eq!(applied.applied_seq, 2);
    assert!(applied.accepted);
}

fn spatial_msg(collection: &str, doc_id: &str, geom: SridGeometry, seq: u64) -> SpatialInsertMsg {
    SpatialInsertMsg {
        lite_id: "det-spatial".into(),
        collection: collection.into(),
        field: "loc".into(),
        doc_id: doc_id.into(),
        geometry_bytes: zerompk::to_msgpack_vec(&geom).expect("encode geometry"),
        batch_id: seq,
        producer_id: 0,
        epoch: 0,
        seq,
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn spatial_deterministic_refusal_consumes_seq_and_admits_next() {
    let h = Harness::start().await;
    h.exec("CREATE COLLECTION det_spatial COLUMNS (id TEXT, loc GEOMETRY) WITH (engine='spatial')")
        .await;
    let mut ws = rw_session(&h, "det-spatial").await;

    let invalid = SridGeometry::new(Srid::new(999).expect("srid"), Geometry::point(1.0, 2.0));
    let rejected: SpatialInsertAckMsg = send_and_decode(
        &mut ws,
        SyncMessageType::SpatialInsert,
        SyncMessageType::SpatialInsertAck,
        &spatial_msg("det_spatial", "s1", invalid, 1),
        1,
    )
    .await;
    assert!(
        matches!(rejected.status, AckStatus::Rejected { .. }),
        "{rejected:?}"
    );
    assert_eq!(rejected.applied_seq, 1);
    assert!(!rejected.accepted);

    let valid = SridGeometry::wgs84(Geometry::point(10.0, 20.0));
    let applied: SpatialInsertAckMsg = send_and_decode(
        &mut ws,
        SyncMessageType::SpatialInsert,
        SyncMessageType::SpatialInsertAck,
        &spatial_msg("det_spatial", "s2", valid, 2),
        2,
    )
    .await;
    assert_eq!(applied.status, AckStatus::Applied);
    assert_eq!(applied.applied_seq, 2);
    assert!(applied.accepted);
}
