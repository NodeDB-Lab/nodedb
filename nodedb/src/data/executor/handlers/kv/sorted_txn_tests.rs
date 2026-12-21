use super::*;
use crate::data::executor::core_loop::tests::{make_core_with_dir, make_default_task};
use crate::data::executor::handlers::transaction::stage_write::kv_row_identity;
use crate::engine::kv::KvPutParams;
use crate::engine::kv::sorted_index::key::{SortColumn, SortDirection, SortKeyEncoder};
use crate::engine::kv::sorted_index::window::WindowConfig;
use crate::engine::kv::test_support::row_surrogate;
use crate::types::TxnId;

fn scored(player_id: &str, score: i64) -> Vec<u8> {
    nodedb_types::json_to_msgpack(&serde_json::json!({
        "player_id": player_id,
        "score": score,
    }))
    .expect("encode leaderboard row")
}

fn put_at(core: &mut CoreLoop, player_id: &str, score: i64, ordinal: i64) {
    let guard = core.kv_engine.open_write_scope(Some(ordinal));
    core.kv_engine
        .put(KvPutParams {
            database_id: 0,
            tenant_id: 1,
            collection: "players",
            key: player_id.as_bytes(),
            value: &scored(player_id, score),
            ttl_ms: 0,
            now_ms: 1_000,
            surrogate: row_surrogate(player_id.as_bytes()),
        })
        .expect("a bound row writes");
    core.kv_engine.close_write_scope(guard);
}

/// The keys a top-k transaction read answers, in rank order.
fn txn_top_k(core: &CoreLoop, txn_id: TxnId, system_time: SystemTimeScope) -> Vec<String> {
    let mut task = make_default_task();
    task.request.txn_id = Some(txn_id);
    let read = SortedIndexRead::TopK { k: 10 };
    let response = core.execute_kv_sorted_index_txn_read(
        &task,
        SortedIndexTxnReadParams {
            did: 0,
            tid: 1,
            collection: "players",
            index_name: "lb",
            pending: None,
            read: &read,
            system_time: &system_time,
        },
    );
    let docs = crate::data::executor::response_codec::decode_response_to_docs(&response)
        .expect("rows decode");
    docs.into_iter()
        .map(|(_, bytes)| {
            let row = nodedb_types::value_from_msgpack(&bytes).expect("row decodes");
            let nodedb_types::Value::Object(map) = row else {
                panic!("a ranked row is a map: {row:?}");
            };
            match map.get("key") {
                Some(nodedb_types::Value::String(key)) => key.clone(),
                other => panic!("key: {other:?}"),
            }
        })
        .collect()
}

/// A sorted-index read inside a block ranks the rows visible at the
/// block's snapshot with the block's staged writes on top. A commit
/// after the snapshot is not ranked.
#[test]
fn a_txn_sorted_read_ranks_the_snapshot_and_its_staged_rows() {
    let dir = tempfile::tempdir().expect("tempdir");
    let (mut core, _tx, _rx) = make_core_with_dir(dir.path());
    core.kv_engine
        .register_sorted_index(
            0,
            1,
            "players",
            SortedIndexDef {
                name: "lb".into(),
                collection: "players".into(),
                key_column: "player_id".into(),
                encoder: SortKeyEncoder::new(vec![SortColumn {
                    name: "score".into(),
                    direction: SortDirection::Desc,
                }]),
                window: WindowConfig::none(),
            },
        )
        .expect("register sorted index");
    put_at(&mut core, "p1", 10, 100);
    put_at(&mut core, "p2", 20, 100);
    // A concurrent commit after the snapshot at 150.
    put_at(&mut core, "p1", 30, 200);
    put_at(&mut core, "p3", 5, 200);

    let txn_id = TxnId::new(7);
    let coll_key = (DatabaseId::new(0), TenantId::new(1), "players".to_string());
    core.txn_overlay_mut(txn_id)
        .insert_put(
            coll_key,
            row_surrogate(b"p4").as_u32(),
            &kv_row_identity(b"p4"),
            scored("p4", 25),
        )
        .unwrap();

    let snapshot = SystemTimeScope::TxnSnapshot {
        ordinal: 150,
        cut_marker: 0,
    };
    assert_eq!(
        txn_top_k(&core, txn_id, snapshot),
        vec!["p4".to_string(), "p2".to_string(), "p1".to_string()]
    );
    assert_eq!(
        txn_top_k(&core, txn_id, SystemTimeScope::Current),
        vec![
            "p1".to_string(),
            "p4".to_string(),
            "p2".to_string(),
            "p3".to_string()
        ]
    );
}
