use nodedb_types::SystemTimeScope;

use super::*;
use crate::data::executor::core_loop::tests::{make_core_with_dir, make_default_task};
use crate::engine::kv::KvPutParams;
use crate::engine::kv::sorted_index::key::{SortColumn, SortDirection, SortKeyEncoder};
use crate::engine::kv::sorted_index::manager::SortedIndexDef;
use crate::engine::kv::sorted_index::window::WindowConfig;
use crate::engine::kv::test_support::row_surrogate;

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

fn pinned(ordinal: i64) -> SystemTimeScope {
    SystemTimeScope::Pinned {
        ordinal,
        cut_marker: 0,
    }
}

/// The ranked keys a top-k read answers, as `(rank, key)` pairs.
fn top_k(core: &CoreLoop, system_time: SystemTimeScope) -> Vec<(u64, String)> {
    let response = core.dispatch_kv_sorted_read(
        &make_default_task(),
        0,
        1,
        &KvOp::SortedIndexTopK {
            index_name: "lb".into(),
            k: 10,
            system_time,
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
            let rank = match map.get("rank") {
                Some(nodedb_types::Value::Integer(rank)) => *rank as u64,
                other => panic!("rank: {other:?}"),
            };
            let key = match map.get("key") {
                Some(nodedb_types::Value::String(key)) => key.clone(),
                other => panic!("key: {other:?}"),
            };
            (rank, key)
        })
        .collect()
}

/// A top-k read at a cut ranks the rows visible at the cut. A current
/// read ranks the newest version of every row.
#[test]
fn a_sorted_index_read_at_a_cut_ranks_the_rows_visible_there() {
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
    // p1 overtakes p2, and p3 joins, after the cut at 150.
    put_at(&mut core, "p1", 30, 200);
    put_at(&mut core, "p3", 5, 200);

    assert_eq!(
        top_k(&core, pinned(150)),
        vec![(1, "p2".to_string()), (2, "p1".to_string())]
    );
    assert_eq!(top_k(&core, pinned(99)), Vec::new());
    let current = vec![
        (1, "p1".to_string()),
        (2, "p2".to_string()),
        (3, "p3".to_string()),
    ];
    assert_eq!(top_k(&core, SystemTimeScope::Current), current);
    assert_eq!(top_k(&core, pinned(200)), current);
}
