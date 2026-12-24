// SPDX-License-Identifier: BUSL-1.1

//! The KV rows a spatial read takes, at the current state and at a cut.

use std::collections::HashMap;

use nodedb_bridge::buffer::RingBuffer;
use nodedb_types::{StorageKey, Surrogate, Value};

use super::super::cut_rows::{SpatialRow, SpatialRowRead};
use crate::data::executor::core_loop::CoreLoop;
use crate::data::executor::deadline::DeadlineCheck;
use crate::engine::kv::KvPutParams;

const TID: u64 = 1;
const COLLECTION: &str = "places";

fn make_core() -> (CoreLoop, tempfile::TempDir) {
    let dir = tempfile::tempdir().unwrap();
    let (_req_tx, req_rx) = RingBuffer::channel::<crate::bridge::dispatch::BridgeRequest>(64);
    let (resp_tx, _resp_rx) = RingBuffer::channel::<crate::bridge::dispatch::BridgeResponse>(64);
    let mut core = CoreLoop::open(
        crate::data::executor::core_loop::CoreOpenParams::unencrypted(
            0,
            req_rx,
            resp_tx,
            dir.path(),
            std::sync::Arc::new(nodedb_types::OrdinalClock::new()),
            crate::data::executor::core_loop::test_governor(),
        ),
    )
    .unwrap();
    core.epoch_system_ms = Some(1_000);
    (core, dir)
}

/// Put a row under `key` with a `name` column, in a write scope at `ordinal`.
fn put_at(core: &mut CoreLoop, key: &str, name: &str, surrogate: u32, ordinal: i64) {
    let body = Value::Object(HashMap::from([(
        "name".to_string(),
        Value::String(name.to_string()),
    )]));
    let value = nodedb_types::value_to_msgpack(&body).unwrap();
    let guard = core.kv_engine.open_write_scope(Some(ordinal));
    core.kv_engine
        .put(KvPutParams {
            database_id: 0,
            tenant_id: TID,
            collection: COLLECTION,
            key: key.as_bytes(),
            value: &value,
            ttl_ms: 0,
            now_ms: 1_000,
            surrogate: Surrogate::new(surrogate),
        })
        .unwrap();
    core.kv_engine.close_write_scope(guard);
}

fn read(core: &CoreLoop, at: Option<i64>) -> Vec<SpatialRow> {
    let deadline = DeadlineCheck::none();
    core.spatial_scan_rows(SpatialRowRead {
        database_id: 0,
        tid: TID,
        collection: COLLECTION,
        budget_bytes: 0,
        at,
        overlay_txn: None,
        deadline: &deadline,
    })
    .unwrap()
}

fn name_of(row: &SpatialRow) -> Option<Value> {
    crate::data::executor::doc_format::decode_document_value(&row.body)
        .unwrap()
        .get("name")
        .cloned()
}

#[test]
fn a_read_at_a_cut_returns_the_version_visible_there() {
    let (mut core, _dir) = make_core();
    put_at(&mut core, "cafe", "old", 7, 100);
    put_at(&mut core, "cafe", "new", 7, 200);

    for (at, name) in [(Some(150), "old"), (None, "new")] {
        let rows = read(&core, at);
        assert_eq!(rows.len(), 1, "cut {at:?}");
        assert_eq!(rows[0].identity.as_deref(), Some("cafe"));
        assert_eq!(rows[0].surrogate, Some(7));
        assert_eq!(name_of(&rows[0]), Some(Value::String(name.to_string())));
    }
    assert!(read(&core, Some(50)).is_empty());
}

#[test]
fn a_hex_looking_key_keeps_its_stored_surrogate() {
    let (mut core, _dir) = make_core();
    let key = StorageKey::for_surrogate(Surrogate::new(42)).to_string();
    put_at(&mut core, &key, "row", 7, 100);

    for at in [Some(150), None] {
        let rows = read(&core, at);
        assert_eq!(rows.len(), 1, "cut {at:?}");
        assert_eq!(rows[0].identity.as_deref(), Some(key.as_str()));
        assert_eq!(rows[0].surrogate, Some(7));
    }
}
