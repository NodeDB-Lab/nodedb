// SPDX-License-Identifier: BUSL-1.1

//! Tests verifying that sorted-index reads exclude expired-but-unreaped KV
//! keys across unwindowed, windowed, and duplicate-score indexes.

use crate::engine::kv::KvPutParams;
use crate::engine::kv::sorted_index::key::{SortColumn, SortDirection, SortKeyEncoder};
use crate::engine::kv::sorted_index::value::encode_int;
use crate::engine::kv::sorted_index::window::WindowConfig;
use crate::engine::kv::test_support::row_surrogate;

use super::*;

fn make_engine(base_ms: u64) -> KvEngine {
    KvEngine::new(base_ms, 16, 0.75, 4, 64, 1000, 1024)
}

fn leaderboard_def(collection: &str, name: &str) -> SortedIndexDef {
    SortedIndexDef {
        name: name.into(),
        collection: collection.into(),
        key_column: "player_id".into(),
        encoder: SortKeyEncoder::new(vec![SortColumn {
            name: "score".into(),
            direction: SortDirection::Desc,
        }]),
        window: WindowConfig::none(),
    }
}

fn mp_scored(player_id: &str, score: i64) -> Vec<u8> {
    nodedb_types::json_to_msgpack(&serde_json::json!({
        "player_id": player_id,
        "score": score,
    }))
    .expect("encode leaderboard row")
}

fn put_row(engine: &mut KvEngine, collection: &str, pk: &str, body: &[u8], ttl_ms: u64, now: u64) {
    engine
        .put(KvPutParams {
            database_id: 0,
            tenant_id: 1,
            collection,
            key: pk.as_bytes(),
            value: body,
            ttl_ms,
            now_ms: now,
            surrogate: row_surrogate(pk.as_bytes()),
        })
        .expect("put row");
}

#[test]
fn unwindowed_sorted_index_hides_expired_unreaped_leader_and_reranks_live_rows() {
    let t0 = 1_000_000;
    let mut engine = make_engine(t0);
    engine
        .register_sorted_index(0, 1, "scores", leaderboard_def("scores", "lb"))
        .expect("register");

    put_row(&mut engine, "scores", "p1", &mp_scored("p1", 300), 500, t0);
    put_row(&mut engine, "scores", "p2", &mp_scored("p2", 200), 0, t0);
    put_row(&mut engine, "scores", "p3", &mp_scored("p3", 100), 0, t0);

    // Before expiry (t0 + 499): all three live.
    let live_t = t0 + 499;
    assert_eq!(engine.sorted_index_rank(0, 1, "lb", b"p1", live_t), Some(1));
    assert_eq!(engine.sorted_index_rank(0, 1, "lb", b"p2", live_t), Some(2));
    assert_eq!(engine.sorted_index_count(0, 1, "lb", live_t), Some(3));
    assert!(
        engine
            .sorted_index_score(0, 1, "lb", b"p1", live_t)
            .is_some()
    );

    // At exact expiry boundary (t0 + 500) WITHOUT calling reap_due: p1 is hidden.
    let exp_t = t0 + 500;
    assert_eq!(engine.sorted_index_rank(0, 1, "lb", b"p1", exp_t), None);
    assert_eq!(engine.sorted_index_rank(0, 1, "lb", b"p2", exp_t), Some(1));
    assert_eq!(engine.sorted_index_rank(0, 1, "lb", b"p3", exp_t), Some(2));
    assert_eq!(
        engine.sorted_index_top_k(0, 1, "lb", 1, exp_t),
        Some(vec![(1, b"p2".to_vec())])
    );
    assert_eq!(
        engine.sorted_index_top_k(0, 1, "lb", 10, exp_t),
        Some(vec![(1, b"p2".to_vec()), (2, b"p3".to_vec())])
    );
    assert_eq!(engine.sorted_index_count(0, 1, "lb", exp_t), Some(2));
    assert_eq!(engine.sorted_index_score(0, 1, "lb", b"p1", exp_t), None);
    assert!(
        engine
            .sorted_index_score(0, 1, "lb", b"p2", exp_t)
            .is_some()
    );

    let lo = encode_int(100);
    let hi = encode_int(300);
    assert_eq!(
        engine.sorted_index_range(SortedIndexRangeParams {
            database_id: 0,
            tenant_id: 1,
            index_name: "lb",
            score_min: Some(&lo),
            score_max: Some(&hi),
            now_ms: exp_t,
        }),
        Some(vec![(1, b"p2".to_vec()), (2, b"p3".to_vec())])
    );

    // Range covering only expired p1 returns empty.
    let lo_only = encode_int(250);
    assert_eq!(
        engine.sorted_index_range(SortedIndexRangeParams {
            database_id: 0,
            tenant_id: 1,
            index_name: "lb",
            score_min: Some(&lo_only),
            score_max: Some(&hi),
            now_ms: exp_t,
        }),
        Some(Vec::new())
    );
}

#[test]
fn sorted_index_filtered_range_handles_duplicate_scores_with_expired_tie() {
    let t0 = 1_000_000;
    let mut engine = make_engine(t0);
    engine
        .register_sorted_index(0, 1, "scores", leaderboard_def("scores", "lb"))
        .expect("register");

    put_row(&mut engine, "scores", "a", &mp_scored("a", 500), 100, t0);
    put_row(&mut engine, "scores", "b", &mp_scored("b", 500), 0, t0);
    put_row(&mut engine, "scores", "c", &mp_scored("c", 500), 100, t0);
    put_row(&mut engine, "scores", "d", &mp_scored("d", 100), 0, t0);

    let after = t0 + 200;
    let score_500 = encode_int(500);
    assert_eq!(
        engine.sorted_index_range(SortedIndexRangeParams {
            database_id: 0,
            tenant_id: 1,
            index_name: "lb",
            score_min: Some(&score_500),
            score_max: Some(&score_500),
            now_ms: after,
        }),
        Some(vec![(1, b"b".to_vec())])
    );
    assert_eq!(engine.sorted_index_rank(0, 1, "lb", b"b", after), Some(1));
    assert_eq!(engine.sorted_index_rank(0, 1, "lb", b"d", after), Some(2));
    assert_eq!(engine.sorted_index_count(0, 1, "lb", after), Some(2));
}

#[test]
fn windowed_sorted_index_composes_window_bounds_with_ttl_liveness() {
    let t0 = 1_714_664_200_000;
    let mut engine = make_engine(t0);
    let def = SortedIndexDef {
        name: "lb_daily".into(),
        collection: "events".into(),
        key_column: "id".into(),
        encoder: SortKeyEncoder::new(vec![
            SortColumn {
                name: "score".into(),
                direction: SortDirection::Desc,
            },
            SortColumn {
                name: "ts".into(),
                direction: SortDirection::Asc,
            },
        ]),
        window: WindowConfig::daily("ts"),
    };
    engine
        .register_sorted_index(0, 1, "events", def)
        .expect("register windowed");

    let doc_expired_in_win =
        nodedb_types::json_to_msgpack(&serde_json::json!({ "id": "e1", "score": 500, "ts": t0 }))
            .unwrap();
    let doc_live_in_win =
        nodedb_types::json_to_msgpack(&serde_json::json!({ "id": "e2", "score": 300, "ts": t0 }))
            .unwrap();
    let doc_live_old_win = nodedb_types::json_to_msgpack(
        &serde_json::json!({ "id": "e3", "score": 900, "ts": t0 - 172_800_000 }),
    )
    .unwrap();

    put_row(&mut engine, "events", "e1", &doc_expired_in_win, 500, t0);
    put_row(&mut engine, "events", "e2", &doc_live_in_win, 0, t0);
    put_row(&mut engine, "events", "e3", &doc_live_old_win, 0, t0);

    let after = t0 + 1000;
    assert_eq!(
        engine.sorted_index_rank(0, 1, "lb_daily", b"e1", after),
        None
    );
    assert_eq!(
        engine.sorted_index_rank(0, 1, "lb_daily", b"e3", after),
        None
    );
    assert_eq!(
        engine.sorted_index_rank(0, 1, "lb_daily", b"e2", after),
        Some(1)
    );
    assert_eq!(
        engine.sorted_index_top_k(0, 1, "lb_daily", 5, after),
        Some(vec![(1, b"e2".to_vec())])
    );
    assert_eq!(engine.sorted_index_count(0, 1, "lb_daily", after), Some(1));
    assert_eq!(
        engine.sorted_index_score(0, 1, "lb_daily", b"e1", after),
        None
    );
}
