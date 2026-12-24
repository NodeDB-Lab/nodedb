use std::sync::Arc;

use crate::bridge::envelope::PhysicalPlan;
use crate::control::server::wal_dispatch::wal_append_if_write;
use crate::types::{DatabaseId, TenantId, VShardId};
use crate::wal::manager::WalManager;
use nodedb_physical::physical_plan::KvOp;
use nodedb_types::{QualifiedCollection, Surrogate};
use nodedb_wal::TombstoneSet;

use super::CoreLoop;

const TID: u64 = 1;

/// Holds the bridge endpoints + tempdir alive for the core's lifetime.
/// The tests drive replay directly and never tick the event loop.
struct CoreHarness {
    core: CoreLoop,
    _req_tx: nodedb_bridge::buffer::Producer<crate::bridge::dispatch::BridgeRequest>,
    _resp_rx: nodedb_bridge::buffer::Consumer<crate::bridge::dispatch::BridgeResponse>,
    _dir: tempfile::TempDir,
}

fn make_core() -> CoreHarness {
    use crate::bridge::dispatch::{BridgeRequest, BridgeResponse};
    use nodedb_bridge::buffer::RingBuffer;

    let dir = tempfile::tempdir().expect("tempdir");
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
    .expect("open core");
    CoreHarness {
        core,
        _req_tx: req_tx,
        _resp_rx: resp_rx,
        _dir: dir,
    }
}

/// Append each plan through the production autocommit WAL path
/// (`wal_append_if_write`), asserting every write plan produced a
/// durable record, before reading the records back.
fn append_via_autocommit(plans: &[PhysicalPlan]) -> (Vec<nodedb_wal::WalRecord>, Vec<u64>) {
    let dir = tempfile::tempdir().expect("wal tempdir");
    let wal = WalManager::open_for_testing(&dir.path().join("wal")).expect("open wal");
    let mut lsns = Vec::with_capacity(plans.len());
    for plan in plans {
        let outcome = wal_append_if_write(
            &wal,
            TenantId::new(TID),
            VShardId::new(0),
            DatabaseId::DEFAULT,
            plan,
        )
        .expect("wal append");
        assert!(
            outcome.lsn.is_some(),
            "kv sorted index writes must produce a durable WAL record"
        );
        lsns.push(outcome.lsn.expect("checked above").as_u64());
    }
    wal.sync().expect("wal sync");
    let records = wal.replay().expect("wal replay read");
    (records, lsns)
}

fn seed_put(collection: &str, key: &[u8], doc: serde_json::Value) -> PhysicalPlan {
    PhysicalPlan::Kv(KvOp::Put {
        declared_columns: nodedb_physical::physical_plan::KvDeclaredColumns::none(),
        collection: QualifiedCollection::new(DatabaseId::DEFAULT, collection),
        key: key.to_vec(),
        value: nodedb_types::json_to_msgpack(&doc).expect("encode seed doc"),
        ttl_ms: 0,
        surrogate: Surrogate::new(1),
        rls_write_check: nodedb_types::RlsWriteCheck::NoPolicyApplies,
        returning: None,
        rls_filters: Vec::new(),
        provenance: None,
    })
}

struct RegisterPlanArgs<'a> {
    collection: &'a str,
    index_name: &'a str,
    sort_columns: &'a [(&'a str, &'a str)],
    key_column: &'a str,
    window_type: &'a str,
    window_timestamp_column: &'a str,
    window_start_ms: u64,
    window_end_ms: u64,
}

fn register_plan(args: RegisterPlanArgs<'_>) -> PhysicalPlan {
    PhysicalPlan::Kv(KvOp::RegisterSortedIndex {
        collection: QualifiedCollection::new(DatabaseId::DEFAULT, args.collection),
        index_name: args.index_name.into(),
        sort_columns: args
            .sort_columns
            .iter()
            .map(|(n, d)| (n.to_string(), d.to_string()))
            .collect(),
        key_column: args.key_column.into(),
        window_type: args.window_type.into(),
        window_timestamp_column: args.window_timestamp_column.into(),
        window_start_ms: args.window_start_ms,
        window_end_ms: args.window_end_ms,
    })
}

#[test]
fn register_sorted_index_backfills_and_replay_ranks_match_live() {
    let plans = &[
        seed_put(
            "players",
            b"alice",
            serde_json::json!({ "player_id": "alice", "score": 100 }),
        ),
        seed_put(
            "players",
            b"bob",
            serde_json::json!({ "player_id": "bob", "score": 300 }),
        ),
        seed_put(
            "players",
            b"charlie",
            serde_json::json!({ "player_id": "charlie", "score": 200 }),
        ),
        register_plan(RegisterPlanArgs {
            collection: "players",
            index_name: "lb_score",
            sort_columns: &[("score", "DESC")],
            key_column: "player_id",
            window_type: "",
            window_timestamp_column: "",
            window_start_ms: 0,
            window_end_ms: 0,
        }),
    ];
    let (records, _lsns) = append_via_autocommit(plans);

    let mut h = make_core();
    h.core.replay_kv_wal(&records, 1, &TombstoneSet::new());

    // Same rank/top_k results the live registration + queries would have
    // produced (DESC by score: bob=1, charlie=2, alice=3).
    assert_eq!(
        h.core.kv_engine.sorted_index_rank(
            DatabaseId::DEFAULT.as_u64(),
            TID,
            "lb_score",
            b"bob",
            0
        ),
        Some(1)
    );
    assert_eq!(
        h.core.kv_engine.sorted_index_rank(
            DatabaseId::DEFAULT.as_u64(),
            TID,
            "lb_score",
            b"charlie",
            0
        ),
        Some(2)
    );
    assert_eq!(
        h.core.kv_engine.sorted_index_rank(
            DatabaseId::DEFAULT.as_u64(),
            TID,
            "lb_score",
            b"alice",
            0
        ),
        Some(3)
    );

    let top_k = h
        .core
        .kv_engine
        .sorted_index_top_k(DatabaseId::DEFAULT.as_u64(), TID, "lb_score", 3, 0)
        .expect("top_k must return entries after replay");
    assert_eq!(
        top_k,
        vec![
            (1, b"bob".to_vec()),
            (2, b"charlie".to_vec()),
            (3, b"alice".to_vec()),
        ],
        "top_k after replay must match what live registration + backfill would produce"
    );
}

#[test]
fn custom_window_bounds_survive_replay_as_original_absolute_instants() {
    let plans = &[
        seed_put(
            "events",
            b"e1",
            serde_json::json!({ "ts": 1_700_000_500_000i64, "score": 10 }),
        ),
        register_plan(RegisterPlanArgs {
            collection: "events",
            index_name: "lb_custom",
            sort_columns: &[("ts", "ASC")],
            key_column: "id",
            window_type: "CUSTOM",
            window_timestamp_column: "ts",
            window_start_ms: 1_700_000_000_000,
            window_end_ms: 1_700_100_000_000,
        }),
    ];
    let (records, _lsns) = append_via_autocommit(plans);

    let mut h = make_core();
    h.core.replay_kv_wal(&records, 1, &TombstoneSet::new());

    let def = h
        .core
        .kv_engine
        .sorted_index_def(DatabaseId::DEFAULT.as_u64(), TID, "lb_custom")
        .expect("custom-window index must exist after replay");
    match def.window.window_type {
        crate::engine::kv::sorted_index::window::WindowType::Custom { start_ms, end_ms } => {
            assert_eq!(
                start_ms, 1_700_000_000_000,
                "CUSTOM window start must replay as the original absolute instant, not derived from now_ms"
            );
            assert_eq!(
                end_ms, 1_700_100_000_000,
                "CUSTOM window end must replay as the original absolute instant, not derived from now_ms"
            );
        }
        ref other => panic!("expected Custom window after replay, got {other:?}"),
    }
}

#[test]
fn register_then_drop_leaves_no_entry_after_replay() {
    let plans = &[
        seed_put(
            "players",
            b"alice",
            serde_json::json!({ "player_id": "alice", "score": 100 }),
        ),
        register_plan(RegisterPlanArgs {
            collection: "players",
            index_name: "lb_score",
            sort_columns: &[("score", "DESC")],
            key_column: "player_id",
            window_type: "",
            window_timestamp_column: "",
            window_start_ms: 0,
            window_end_ms: 0,
        }),
        PhysicalPlan::Kv(KvOp::DropSortedIndex {
            index_name: "lb_score".into(),
        }),
    ];
    let (records, _lsns) = append_via_autocommit(plans);

    let mut h = make_core();
    h.core.replay_kv_wal(&records, 1, &TombstoneSet::new());

    assert!(
        h.core
            .kv_engine
            .sorted_index_def(DatabaseId::DEFAULT.as_u64(), TID, "lb_score")
            .is_none(),
        "a dropped sorted index must not exist after replay"
    );
    assert!(
        h.core
            .kv_engine
            .sorted_index_rank(DatabaseId::DEFAULT.as_u64(), TID, "lb_score", b"alice", 0)
            .is_none(),
        "queries against a dropped-then-replayed sorted index must find nothing"
    );
}

#[test]
fn tombstoned_collection_prevents_sorted_index_registration_on_replay() {
    let plans = &[
        seed_put(
            "players",
            b"alice",
            serde_json::json!({ "player_id": "alice", "score": 100 }),
        ),
        register_plan(RegisterPlanArgs {
            collection: "players",
            index_name: "lb_score",
            sort_columns: &[("score", "DESC")],
            key_column: "player_id",
            window_type: "",
            window_timestamp_column: "",
            window_start_ms: 0,
            window_end_ms: 0,
        }),
    ];
    let (records, lsns) = append_via_autocommit(plans);
    let register_lsn = lsns[1];

    // Simulate the collection having been tombstoned (e.g. truncated)
    // after the register record but before replay reads it: the
    // register record's LSN must be strictly less than the purge LSN
    // for `is_tombstoned` to gate it out.
    let mut tombstones = TombstoneSet::new();
    tombstones.insert(
        nodedb_types::CollectionKey::from_bare(DatabaseId::DEFAULT, "players"),
        TID,
        register_lsn + 1,
    );

    let mut h = make_core();
    h.core.replay_kv_wal(&records, 1, &tombstones);

    assert!(
        h.core
            .kv_engine
            .sorted_index_def(DatabaseId::DEFAULT.as_u64(), TID, "lb_score")
            .is_none(),
        "a sorted index whose collection is tombstoned must never be registered on replay, \
         which is exactly why the drop arm needs no tombstone gate of its own"
    );
}

/// A replayed registration backfills the rows live at the record's instant,
/// not at the replay clock.
#[test]
fn replayed_registration_backfills_at_the_record_instant() {
    const WRITTEN_MS: u64 = 1_000_000;
    let did = DatabaseId::DEFAULT.as_u64();
    let record = zerompk::to_msgpack_vec(&(
        "kv_register_sorted_index",
        "scores",
        "lb",
        vec![("score".to_string(), "DESC".to_string())],
        "id",
        "none",
        "",
        0u64,
        0u64,
    ))
    .expect("encode register record");
    let dir = tempfile::tempdir().expect("wal tempdir");
    let wal = WalManager::open_for_testing(&dir.path().join("wal")).expect("open wal");
    wal.appender(crate::wal::manager::NO_APPLY_KEY)
        .with_event_source(crate::event::EventSource::User)
        .with_system_ordinal(Some((WRITTEN_MS + 100) as i64 * nodedb_types::NANOS_PER_MS))
        .append_put(
            TenantId::new(TID),
            VShardId::new(0),
            DatabaseId::DEFAULT,
            &record,
        )
        .expect("append record");
    wal.sync().expect("wal sync");
    let records = wal.replay().expect("wal replay read");

    let mut h = make_core();
    let body = nodedb_types::json_to_msgpack(&serde_json::json!({ "id": "p1", "score": 10 }))
        .expect("encode row");
    h.core
        .kv_engine
        .put(crate::engine::kv::KvPutParams {
            database_id: did,
            tenant_id: TID,
            collection: "scores",
            key: b"p1",
            value: &body,
            ttl_ms: 500,
            now_ms: WRITTEN_MS,
            surrogate: Surrogate::new(1),
        })
        .expect("seed row");
    h.core.replay_kv_wal(&records, 1, &TombstoneSet::new());

    assert_eq!(
        h.core
            .kv_engine
            .sorted_index_count(did, TID, "lb", WRITTEN_MS + 100),
        Some(1)
    );
}
