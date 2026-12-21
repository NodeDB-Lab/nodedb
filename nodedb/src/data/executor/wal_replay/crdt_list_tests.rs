use std::sync::Arc;

use loro::{LoroDoc, LoroMap, LoroMovableList};
use nodedb_physical::physical_plan::CrdtOp;
use nodedb_wal::TombstoneSet;

use super::CoreLoop;
use crate::bridge::envelope::PhysicalPlan;
use crate::control::server::wal_dispatch::wal_append_if_write;
use crate::types::{DatabaseId, TenantId, VShardId};
use crate::wal::manager::WalManager;
use nodedb_types::{QualifiedCollection, Surrogate};

const TID: u64 = 1;
const COLLECTION: &str = "pages";
const DOCUMENT_ID: &str = "doc-1";
const DOCUMENT_SURROGATE: u32 = 41;

/// Holds the bridge endpoints + tempdir alive for the core's lifetime.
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

/// Build a `pages` collection snapshot containing one document with an
/// empty `blocks` `LoroMovableList`, wrapped as a `CrdtDelta` WAL payload
/// exactly as `append_crdt_delta` writes it. This seeds the container the
/// list ops mutate; it is durable via the same `CrdtDelta` path
/// `CrdtOp::Apply`/`ImportSnapshot` already use, deliberately not part of
/// what this unit is adding.
fn seed_empty_blocks_list_bytes() -> Vec<u8> {
    let state = LoroDoc::new();
    let coll = state.get_map(COLLECTION);
    let row = coll
        .insert_container(DOCUMENT_ID, LoroMap::new())
        .expect("insert row");
    row.insert_container("blocks", LoroMovableList::new())
        .expect("insert blocks list");
    state
        .export(loro::ExportMode::Snapshot)
        .expect("export snapshot")
}

/// A list insert of a block whose `id` field is `block_id`, with a
/// Decimal `price` that must keep its type and scale through replay.
fn list_insert_plan(index: usize, block_id: &str) -> PhysicalPlan {
    let block = std::collections::HashMap::from([
        (
            "id".to_string(),
            nodedb_types::Value::String(block_id.into()),
        ),
        (
            "price".to_string(),
            nodedb_types::Value::Decimal("12.50".parse().expect("decimal literal")),
        ),
    ]);
    PhysicalPlan::Crdt(CrdtOp::ListInsert {
        collection: QualifiedCollection::new(DatabaseId::DEFAULT, COLLECTION),
        document_id: DOCUMENT_ID.to_string(),
        list_path: "blocks".to_string(),
        index,
        fields: nodedb_physical::physical_plan::encode_fields_body(&block)
            .expect("block fields encode"),
        surrogate: Surrogate::new(DOCUMENT_SURROGATE),
    })
}

fn list_move_plan(from_index: usize, to_index: usize) -> PhysicalPlan {
    PhysicalPlan::Crdt(CrdtOp::ListMove {
        collection: QualifiedCollection::new(DatabaseId::DEFAULT, COLLECTION),
        document_id: DOCUMENT_ID.to_string(),
        list_path: "blocks".to_string(),
        from_index,
        to_index,
        surrogate: Surrogate::new(DOCUMENT_SURROGATE),
    })
}

fn list_delete_plan(index: usize) -> PhysicalPlan {
    PhysicalPlan::Crdt(CrdtOp::ListDelete {
        collection: QualifiedCollection::new(DatabaseId::DEFAULT, COLLECTION),
        document_id: DOCUMENT_ID.to_string(),
        list_path: "blocks".to_string(),
        index,
        surrogate: Surrogate::new(DOCUMENT_SURROGATE),
    })
}

#[test]
fn autocommit_list_insert_produces_durable_lsn() {
    let dir = tempfile::tempdir().expect("wal tempdir");
    let wal = WalManager::open_for_testing(&dir.path().join("wal")).expect("open wal");
    let plan = list_insert_plan(0, "blk-0");
    let outcome = wal_append_if_write(
        &wal,
        TenantId::new(TID),
        VShardId::new(0),
        DatabaseId::DEFAULT,
        &plan,
    )
    .expect("wal append");
    assert!(
        outcome.lsn.is_some(),
        "autocommit CrdtOp::ListInsert must be durably WAL-appended \
         (pre-fix: it fell through the catch-all and was never logged)"
    );
}

#[test]
fn list_insert_move_delete_reconstruct_identically_after_replay_from_empty() {
    let dir = tempfile::tempdir().expect("wal tempdir");
    let wal = WalManager::open_for_testing(&dir.path().join("wal")).expect("open wal");
    let tid = TenantId::new(TID);
    let vs = VShardId::new(0);
    let db = DatabaseId::DEFAULT;

    // Seed the empty `blocks` list via the existing `CrdtDelta` path
    // (durable, but out of scope for this unit).
    let seed_payload = crate::wal::CrdtDeltaWalPayload::new(
        seed_empty_blocks_list_bytes(),
        COLLECTION.to_string(),
        None,
        None,
        crate::wal::CrdtDeltaTarget::Collection,
    );
    let seed_bytes = seed_payload.encode().expect("encode seed");
    wal.appender(crate::wal::manager::NO_APPLY_KEY)
        .append_crdt_delta(tid, vs, db, &seed_bytes)
        .expect("append seed");

    // blocks: [] -> [blk-0] -> [blk-0, blk-1] -> [blk-1, blk-0] -> [blk-0]
    let plans = [
        list_insert_plan(0, "blk-0"),
        list_insert_plan(1, "blk-1"),
        list_move_plan(0, 1),
        list_delete_plan(0),
    ];
    for plan in &plans {
        let outcome = wal_append_if_write(&wal, tid, vs, db, plan).expect("wal append");
        assert!(
            outcome.lsn.is_some(),
            "every list op must be durably WAL-appended"
        );
    }
    wal.sync().expect("wal sync");
    let records = wal.replay().expect("wal replay read");

    let mut h = make_core();
    let tombstones = TombstoneSet::new();
    h.core.replay_crdt_wal_ordered(&records, 1, &tombstones);

    let engine = h.core.get_crdt_engine(db, tid).expect("engine");
    let len = engine
        .list_length(COLLECTION, DOCUMENT_ID, "blocks")
        .expect("list length");
    assert_eq!(
        len, 1,
        "list must have exactly one block after replay from empty \
         (pre-fix: ListInsert/ListMove/ListDelete were never WAL-logged, \
         so replay only restored the empty seed list)"
    );
    let remaining = engine
        .list_get(COLLECTION, DOCUMENT_ID, "blocks", 0)
        .expect("list get")
        .expect("block present");
    if let loro::LoroValue::Map(map) = remaining {
        assert_eq!(
            map.get("id"),
            Some(&loro::LoroValue::String("blk-0".into())),
            "surviving block must be blk-0: insert blk-0, insert blk-1, \
             move(0,1) -> [blk-1, blk-0], delete(0) removes blk-1"
        );
        let price = map
            .get("price")
            .map(nodedb_crdt::loro_value::loro_to_value)
            .transpose()
            .expect("price decodes");
        match price {
            Some(nodedb_types::Value::Decimal(price)) => {
                assert_eq!(price.to_string(), "12.50", "the scale survives replay");
            }
            other => panic!("price replays as a Decimal, got {other:?}"),
        }
    } else {
        panic!("expected a map block, got {remaining:?}");
    }
}

/// Proves the fix at the replay layer: a `Move` with distinct
/// `from_index`/`to_index` (3 and 1, neither `0`) reconstructs the exact
/// same list order after WAL replay from empty as it did live. Before the
/// fix, `CrdtListOpWalRecord` carried `from_index`/`to_index` as
/// `Option<u64>` and replay read them via `unwrap_or(0)` — a decoded
/// record missing either field would silently replay as `move(0, 0)`
/// instead of the logged `move(3, 1)`, silently corrupting the
/// reconstructed order. The non-optional enum variant makes that
/// collapse unrepresentable: this test pins the correct order through
/// replay.
#[test]
fn move_with_distinct_nonzero_indices_replays_to_same_order_as_live() {
    let dir = tempfile::tempdir().expect("wal tempdir");
    let wal = WalManager::open_for_testing(&dir.path().join("wal")).expect("open wal");
    let tid = TenantId::new(TID);
    let vs = VShardId::new(0);
    let db = DatabaseId::DEFAULT;

    let seed_payload = crate::wal::CrdtDeltaWalPayload::new(
        seed_empty_blocks_list_bytes(),
        COLLECTION.to_string(),
        None,
        None,
        crate::wal::CrdtDeltaTarget::Collection,
    );
    let seed_bytes = seed_payload.encode().expect("encode seed");
    wal.appender(crate::wal::manager::NO_APPLY_KEY)
        .append_crdt_delta(tid, vs, db, &seed_bytes)
        .expect("append seed");

    // blocks: [] -> [blk-0, blk-1, blk-2, blk-3] -> move(3, 1)
    // -> [blk-0, blk-3, blk-1, blk-2]
    let plans = [
        list_insert_plan(0, "blk-0"),
        list_insert_plan(1, "blk-1"),
        list_insert_plan(2, "blk-2"),
        list_insert_plan(3, "blk-3"),
        list_move_plan(3, 1),
    ];
    for plan in &plans {
        let outcome = wal_append_if_write(&wal, tid, vs, db, plan).expect("wal append");
        assert!(
            outcome.lsn.is_some(),
            "every list op must be durably WAL-appended"
        );
    }
    wal.sync().expect("wal sync");
    let records = wal.replay().expect("wal replay read");

    let mut h = make_core();
    let tombstones = TombstoneSet::new();
    h.core.replay_crdt_wal_ordered(&records, 1, &tombstones);

    let engine = h.core.get_crdt_engine(db, tid).expect("engine");
    let len = engine
        .list_length(COLLECTION, DOCUMENT_ID, "blocks")
        .expect("list length");
    assert_eq!(len, 4, "all four inserted blocks must survive the move");

    let expected_order = ["blk-0", "blk-3", "blk-1", "blk-2"];
    for (i, expected_id) in expected_order.iter().enumerate() {
        let cell = engine
            .list_get(COLLECTION, DOCUMENT_ID, "blocks", i)
            .expect("list get")
            .unwrap_or_else(|| panic!("block present at index {i}"));
        let loro::LoroValue::Map(map) = cell else {
            panic!("expected a map block at index {i}, got {cell:?}");
        };
        assert_eq!(
            map.get("id"),
            Some(&loro::LoroValue::String((*expected_id).into())),
            "index {i} must be {expected_id} after replaying move(3, 1); \
             a from_index/to_index collapse to 0 would instead leave the \
             list in insertion order [blk-0, blk-1, blk-2, blk-3]"
        );
    }
}
