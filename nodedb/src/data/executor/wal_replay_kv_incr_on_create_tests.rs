// SPDX-License-Identifier: BUSL-1.1

//! WAL replay of `kv_incr` records under `KvTtlMode::OnCreate`: replay decides
//! whether the key is new at the live write's instant, never at the replay
//! clock, so it stores the value and expiry the live write stored.

use nodedb_physical::physical_plan::{KvCounterShape, KvTtlMode};
use nodedb_wal::{TombstoneSet, WalRecord};

use crate::bridge::dispatch::{BridgeRequest, BridgeResponse};
use crate::control::server::wal_dispatch_kv::encode::{KvIncrRecord, encode_kv_incr};
use crate::data::executor::core_loop::CoreLoop;
use crate::data::executor::core_loop::tests::make_core_with_dir;
use crate::types::{DatabaseId, TenantId, VShardId};
use crate::wal::manager::WalManager;

const TID: u64 = 1;

/// A core with the guards that keep it open.
struct Harness {
    core: CoreLoop,
    _req: nodedb_bridge::buffer::Producer<BridgeRequest>,
    _resp: nodedb_bridge::buffer::Consumer<BridgeResponse>,
    _dir: tempfile::TempDir,
}

fn harness() -> Harness {
    let dir = tempfile::tempdir().expect("tempdir");
    let (core, req, resp) = make_core_with_dir(dir.path());
    Harness {
        core,
        _req: req,
        _resp: resp,
        _dir: dir,
    }
}

/// An `OnCreate` window record written at `now_ms` with a `ttl_ms` window.
fn on_create_record(now_ms: u64, ttl_ms: u64) -> Vec<u8> {
    encode_kv_incr(KvIncrRecord {
        collection: "counters",
        key: b"window",
        delta: 1,
        ttl_ms,
        surrogate: 1,
        shape: &KvCounterShape::Raw,
        expire_at_ms: Some(now_ms + ttl_ms),
        declared: &[],
        ttl_mode: KvTtlMode::OnCreate,
    })
    .expect("encode kv_incr OnCreate record")
}

/// Append raw `kv_incr` records, in order, and read them back.
fn wal_records(entries: &[Vec<u8>]) -> Vec<WalRecord> {
    let dir = tempfile::tempdir().expect("wal tempdir");
    let wal = WalManager::open_for_testing(&dir.path().join("wal")).expect("open wal");
    for entry in entries {
        wal.appender(crate::wal::manager::NO_APPLY_KEY)
            .with_event_source(crate::event::EventSource::User)
            .append_put(
                TenantId::new(TID),
                VShardId::new(0),
                DatabaseId::DEFAULT,
                entry,
            )
            .expect("append raw kv_incr record");
    }
    wal.sync().expect("wal sync");
    wal.replay().expect("wal replay read")
}

/// The counter and its remaining TTL at `now_ms`.
fn window_at(core: &CoreLoop, now_ms: u64) -> (Option<Vec<u8>>, Option<i64>) {
    let did = DatabaseId::DEFAULT.as_u64();
    (
        core.kv_engine.get(did, TID, "counters", b"window", now_ms),
        core.kv_engine
            .get_ttl_ms(did, TID, "counters", b"window", now_ms),
    )
}

/// Two writes of one window, both long expired at the replay clock. The
/// second was live against the first when written, so replay counts on and
/// keeps the first write's expiry (6000), as the live writes did.
#[test]
fn replay_decides_new_at_the_write_instant_not_the_replay_clock() {
    let records = wal_records(&[
        on_create_record(1_000, 5_000),
        on_create_record(3_000, 5_000),
    ]);
    let mut h = harness();
    h.core.replay_kv_wal(&records, 1, &TombstoneSet::new());

    assert_eq!(
        window_at(&h.core, 3_000),
        (Some(b"2".to_vec()), Some(3_000))
    );
}

/// A write after the window expired starts a new window, at replay as it
/// did live.
#[test]
fn replay_rearms_a_window_expired_at_the_write_instant() {
    let records = wal_records(&[
        on_create_record(1_000, 5_000),
        on_create_record(7_000, 5_000),
    ]);
    let mut h = harness();
    h.core.replay_kv_wal(&records, 1, &TombstoneSet::new());

    assert_eq!(
        window_at(&h.core, 7_000),
        (Some(b"1".to_vec()), Some(5_000))
    );
}

/// A `Reset` increment of a counter live at the write instant counts on, even
/// when the counter expires before the record's ordinal.
#[test]
fn replay_reads_a_reset_increment_at_the_write_instant() {
    let record = encode_kv_incr(KvIncrRecord {
        collection: "counters",
        key: b"window",
        delta: 1,
        ttl_ms: 5_000,
        surrogate: 1,
        shape: &KvCounterShape::Raw,
        expire_at_ms: Some(1_999 + 5_000),
        declared: &[],
        ttl_mode: KvTtlMode::Reset,
    })
    .expect("encode kv_incr Reset record");
    let records = wal_records(&[record]);
    let mut h = harness();
    h.core
        .kv_engine
        .put(crate::engine::kv::KvPutParams {
            database_id: DatabaseId::DEFAULT.as_u64(),
            tenant_id: TID,
            collection: "counters",
            key: b"window",
            value: b"5",
            ttl_ms: 1_000,
            now_ms: 1_000,
            surrogate: nodedb_types::Surrogate::new(1),
        })
        .expect("seed counter");
    h.core.replay_kv_wal(&records, 1, &TombstoneSet::new());

    assert_eq!(window_at(&h.core, 1_999).0, Some(b"6".to_vec()));
}
