use super::super::key::SortKeyEncoder;
use super::super::key::{SortColumn, SortDirection};
use super::super::value::{encode_float, encode_int};
use super::super::window::WindowConfig;
use super::*;

/// 2024-05-02 15:36:40 UTC, a Thursday.
const NOW_MS: u64 = 1_714_664_200_000;
/// 2024-05-02 00:00:00 UTC.
const DAY_START_MS: u64 = 1_714_608_000_000;
/// Monday 2024-04-29 00:00:00 UTC.
const WEEK_START_MS: u64 = 1_714_348_800_000;
/// 2024-05-01 00:00:00 UTC.
const MONTH_START_MS: u64 = 1_714_521_600_000;

fn def(window: WindowConfig, ts_direction: SortDirection) -> SortedIndexDef {
    SortedIndexDef {
        name: "lb".into(),
        collection: "scores".into(),
        key_column: "player".into(),
        encoder: SortKeyEncoder::new(vec![
            SortColumn {
                name: "score".into(),
                direction: SortDirection::Desc,
            },
            SortColumn {
                name: "ts".into(),
                direction: ts_direction,
            },
        ]),
        window,
    }
}

/// A row with `ts` set to `ts`, or with no `ts` field when `None`.
fn row(player: &str, score: i64, ts: Option<serde_json::Value>) -> (Vec<u8>, Vec<u8>) {
    let mut doc = serde_json::json!({ "player": player, "score": score });
    if let Some(ts) = ts {
        doc["ts"] = ts;
    }
    let value = nodedb_types::json_to_msgpack(&doc).expect("encode row");
    (player.as_bytes().to_vec(), value)
}

fn ms(ts: u64) -> Option<serde_json::Value> {
    Some(serde_json::json!(ts))
}

fn build(def: SortedIndexDef, rows: Vec<(Vec<u8>, Vec<u8>)>) -> SortedIndex {
    SortedIndex::build(def, rows.into_iter()).0
}

fn pks(entries: &[(u32, Vec<u8>)]) -> Vec<(u32, &str)> {
    entries
        .iter()
        .map(|(rank, pk)| (*rank, std::str::from_utf8(pk).expect("utf-8 pk")))
        .collect()
}

/// `old` has the top score but a timestamp before the window start.
/// `fresh` and `late` are inside the window. Every windowed read must
/// hide `old` and rank the other two as if `old` did not exist.
fn assert_hides_old_keeps_fresh(idx: &SortedIndex, now_ms: u64) {
    assert_eq!(idx.count(now_ms), 2);
    assert_eq!(idx.rank(b"old", now_ms), None);
    assert_eq!(idx.rank(b"fresh", now_ms), Some(1));
    assert_eq!(idx.rank(b"late", now_ms), Some(2));
    assert_eq!(pks(&idx.top_k(10, now_ms)), vec![(1, "fresh"), (2, "late")]);
    assert_eq!(pks(&idx.top_k(1, now_ms)), vec![(1, "fresh")]);
    assert_eq!(
        pks(&idx.range(None, None, now_ms)),
        vec![(1, "fresh"), (2, "late")]
    );
    let score_200 = encode_int(200);
    let score_300 = encode_int(300);
    assert_eq!(
        pks(&idx.range(Some(&score_200), Some(&score_300), now_ms)),
        vec![(1, "fresh")]
    );
}

fn window_rows(start_ms: u64) -> Vec<(Vec<u8>, Vec<u8>)> {
    vec![
        row("old", 300, ms(start_ms - 1)),
        row("fresh", 200, ms(start_ms)),
        row("late", 100, ms(NOW_MS)),
    ]
}

#[test]
fn daily_window_hides_entries_before_today_utc_start() {
    let idx = build(
        def(WindowConfig::daily("ts"), SortDirection::Asc),
        window_rows(DAY_START_MS),
    );
    assert_hides_old_keeps_fresh(&idx, NOW_MS);
}

#[test]
fn daily_window_hides_entries_from_days_ago() {
    let idx = build(
        def(WindowConfig::daily("ts"), SortDirection::Asc),
        vec![
            row("old", 300, ms(DAY_START_MS - 30 * 86_400_000)),
            row("fresh", 200, ms(DAY_START_MS + 1)),
            row("late", 100, ms(NOW_MS)),
        ],
    );
    assert_hides_old_keeps_fresh(&idx, NOW_MS);
}

#[test]
fn weekly_window_starts_at_monday_utc() {
    let idx = build(
        def(WindowConfig::weekly("ts"), SortDirection::Asc),
        window_rows(WEEK_START_MS),
    );
    assert_hides_old_keeps_fresh(&idx, NOW_MS);
}

#[test]
fn monthly_window_starts_at_the_first_of_the_month_utc() {
    let idx = build(
        def(WindowConfig::monthly("ts"), SortDirection::Asc),
        window_rows(MONTH_START_MS),
    );
    assert_hides_old_keeps_fresh(&idx, NOW_MS);
}

#[test]
fn desc_timestamp_column_windows_the_same_as_asc() {
    let idx = build(
        def(WindowConfig::daily("ts"), SortDirection::Desc),
        window_rows(DAY_START_MS),
    );
    assert_hides_old_keeps_fresh(&idx, NOW_MS);
}

#[test]
fn float_timestamp_column_windows_by_its_value() {
    let start = DAY_START_MS as f64;
    let idx = build(
        def(WindowConfig::daily("ts"), SortDirection::Asc),
        vec![
            row("old", 300, Some(serde_json::json!(start - 0.5))),
            row("fresh", 200, Some(serde_json::json!(start + 0.5))),
            row("late", 100, Some(serde_json::json!(NOW_MS as f64 + 0.25))),
        ],
    );
    assert_hides_old_keeps_fresh(&idx, NOW_MS);
}

#[test]
fn float_timestamp_column_with_desc_direction_windows_by_its_value() {
    let start = DAY_START_MS as f64;
    let idx = build(
        def(WindowConfig::daily("ts"), SortDirection::Desc),
        vec![
            row("old", 300, Some(serde_json::json!(start - 0.5))),
            row("fresh", 200, Some(serde_json::json!(start + 0.5))),
            row("late", 100, Some(serde_json::json!(NOW_MS as f64 + 0.25))),
        ],
    );
    assert_hides_old_keeps_fresh(&idx, NOW_MS);
}

#[test]
fn iso_8601_string_timestamp_column_windows_by_its_instant() {
    let idx = build(
        def(WindowConfig::daily("ts"), SortDirection::Asc),
        vec![
            row("old", 300, Some(serde_json::json!("2024-05-01T23:59:59Z"))),
            row(
                "fresh",
                200,
                Some(serde_json::json!("2024-05-02T00:00:00Z")),
            ),
            row("late", 100, Some(serde_json::json!("2024-05-02T15:00:00Z"))),
        ],
    );
    assert_hides_old_keeps_fresh(&idx, NOW_MS);
}

#[test]
fn custom_window_shows_nothing_when_now_is_outside_it() {
    let (start, end) = (DAY_START_MS, DAY_START_MS + 3_600_000);
    let idx = build(
        def(WindowConfig::custom("ts", start, end), SortDirection::Asc),
        vec![
            row("a", 300, ms(start)),
            row("b", 200, ms(start + 1)),
            row("c", 100, ms(end + 1)),
        ],
    );
    for now_ms in [start - 1, end, end + 86_400_000] {
        assert_eq!(idx.count(now_ms), 0);
        assert!(idx.top_k(10, now_ms).is_empty());
        assert!(idx.range(None, None, now_ms).is_empty());
        for pk in [&b"a"[..], &b"b"[..], &b"c"[..]] {
            assert_eq!(idx.rank(pk, now_ms), None);
        }
    }
}

#[test]
fn custom_window_shows_only_entries_inside_its_range() {
    let (start, end) = (DAY_START_MS, DAY_START_MS + 3_600_000);
    let idx = build(
        def(WindowConfig::custom("ts", start, end), SortDirection::Asc),
        vec![
            row("before", 400, ms(start - 1)),
            row("first", 300, ms(start)),
            row("last", 200, ms(end - 1)),
            row("after", 100, ms(end)),
        ],
    );
    let now_ms = start + 60_000;
    assert_eq!(idx.count(now_ms), 2);
    assert_eq!(idx.rank(b"before", now_ms), None);
    assert_eq!(idx.rank(b"first", now_ms), Some(1));
    assert_eq!(idx.rank(b"last", now_ms), Some(2));
    assert_eq!(idx.rank(b"after", now_ms), None);
    assert_eq!(pks(&idx.top_k(10, now_ms)), vec![(1, "first"), (2, "last")]);
    assert_eq!(
        pks(&idx.range(None, None, now_ms)),
        vec![(1, "first"), (2, "last")]
    );
}

#[test]
fn entry_with_a_null_timestamp_is_outside_every_window() {
    let idx = build(
        def(WindowConfig::daily("ts"), SortDirection::Asc),
        vec![
            row("null_ts", 300, Some(serde_json::Value::Null)),
            row("fresh", 200, ms(DAY_START_MS)),
        ],
    );
    assert_eq!(idx.count(NOW_MS), 1);
    assert_eq!(idx.rank(b"null_ts", NOW_MS), None);
    assert_eq!(idx.rank(b"fresh", NOW_MS), Some(1));
    assert_eq!(pks(&idx.top_k(10, NOW_MS)), vec![(1, "fresh")]);
    assert_eq!(pks(&idx.range(None, None, NOW_MS)), vec![(1, "fresh")]);
}

#[test]
fn entry_without_a_timestamp_field_is_not_indexed() {
    let (idx, indexed) = SortedIndex::build(
        def(WindowConfig::daily("ts"), SortDirection::Asc),
        vec![row("no_ts", 300, None), row("fresh", 200, ms(DAY_START_MS))].into_iter(),
    );
    assert_eq!(indexed, 1);
    assert_eq!(idx.count(NOW_MS), 1);
    assert_eq!(idx.rank(b"no_ts", NOW_MS), None);
    assert_eq!(idx.rank(b"fresh", NOW_MS), Some(1));
}

#[test]
fn top_zero_of_a_windowed_index_is_empty() {
    let idx = build(
        def(WindowConfig::daily("ts"), SortDirection::Asc),
        window_rows(DAY_START_MS),
    );
    assert!(idx.top_k(0, NOW_MS).is_empty());
}

#[test]
fn unwindowed_index_shows_every_entry() {
    let idx = build(
        def(WindowConfig::none(), SortDirection::Asc),
        window_rows(DAY_START_MS),
    );
    assert_eq!(idx.count(NOW_MS), 3);
    assert_eq!(idx.rank(b"old", NOW_MS), Some(1));
}

/// A row keyed by backfill and the same row keyed by write maintenance
/// must get one sort key, for every value kind. A NULL sort column gets
/// no key on either path.
#[test]
fn backfill_and_write_path_build_identical_keys_for_every_value_kind() {
    use super::super::manager::SortedIndexManager;

    let kinds = [
        serde_json::json!(null),
        serde_json::json!(true),
        serde_json::json!(false),
        serde_json::json!(11),
        serde_json::json!(-11),
        serde_json::json!(u64::MAX),
        serde_json::json!(10.5),
        serde_json::json!(-0.0),
        serde_json::json!(""),
        serde_json::json!("a\u{0}b"),
        serde_json::json!([1, "two"]),
        serde_json::json!({"k": [null]}),
    ];
    let rows: Vec<(Vec<u8>, Vec<u8>)> = kinds
        .iter()
        .enumerate()
        .map(|(i, score)| {
            let doc = serde_json::json!({ "score": score, "ts": NOW_MS });
            let value = nodedb_types::json_to_msgpack(&doc).expect("encode row");
            (format!("pk{i}").into_bytes(), value)
        })
        .collect();

    let table = super::super::super::engine_helpers::table_key(0, 1, "scores");
    let unwindowed = || def(WindowConfig::none(), SortDirection::Desc);

    let mut backfilled = SortedIndexManager::new();
    let indexed = backfilled.register(0, 1, unwindowed(), rows.clone().into_iter());
    assert_eq!(
        indexed as usize,
        kinds.len() - 1,
        "every non-NULL value kind is indexed"
    );

    let mut written = SortedIndexManager::new();
    written.register(0, 1, unwindowed(), std::iter::empty());
    for (pk, value) in &rows {
        let doc = super::super::super::engine_helpers::decode_document(value);
        written.on_put(table, pk, doc.as_ref());
    }

    for ((pk, _), kind) in rows.iter().zip(&kinds) {
        let backfill_key = backfilled.score(0, 1, "lb", pk);
        assert_eq!(backfill_key.is_some(), !kind.is_null(), "key for {kind}");
        assert_eq!(backfill_key, written.score(0, 1, "lb", pk));
    }
}

/// The reported case: 11 must sort above 10.5 in one column.
#[test]
fn integer_and_float_scores_rank_by_numeric_value() {
    let rows = |scores: &[(&str, serde_json::Value)]| -> Vec<(Vec<u8>, Vec<u8>)> {
        scores
            .iter()
            .map(|(pk, score)| {
                let doc = serde_json::json!({ "score": score, "ts": NOW_MS });
                let value = nodedb_types::json_to_msgpack(&doc).expect("encode row");
                (pk.as_bytes().to_vec(), value)
            })
            .collect()
    };
    let scores = [
        ("eleven", serde_json::json!(11)),
        ("ten_half", serde_json::json!(10.5)),
        ("ten", serde_json::json!(10)),
        ("big_int", serde_json::json!((1i64 << 53) + 1)),
        ("big_float", serde_json::json!((1i64 << 53) as f64)),
    ];

    let mut desc = def(WindowConfig::none(), SortDirection::Asc);
    desc.encoder = SortKeyEncoder::new(vec![SortColumn {
        name: "score".into(),
        direction: SortDirection::Desc,
    }]);
    let idx = build(desc, rows(&scores[..]));
    assert_eq!(
        pks(&idx.top_k(10, NOW_MS)),
        vec![
            (1, "big_int"),
            (2, "big_float"),
            (3, "eleven"),
            (4, "ten_half"),
            (5, "ten")
        ]
    );

    let mut asc = def(WindowConfig::none(), SortDirection::Asc);
    asc.encoder = SortKeyEncoder::new(vec![SortColumn {
        name: "score".into(),
        direction: SortDirection::Asc,
    }]);
    let idx = build(asc, rows(&scores[..]));
    assert_eq!(
        pks(&idx.top_k(3, NOW_MS)),
        vec![(1, "ten"), (2, "ten_half"), (3, "eleven")]
    );

    // An inclusive [10.5, 11] range holds exactly 10.5 and 11.
    let entries = idx.range(Some(&encode_float(10.5)), Some(&encode_int(11)), NOW_MS);
    let mut in_range = pks(&entries);
    in_range.sort();
    assert_eq!(in_range, vec![(2, "ten_half"), (3, "eleven")]);
}

/// Stored `Value::Decimal` rows in both plain msgpack (decimal ext) and native
/// tagged encoding sort numerically and match integer/decimal `RANGE` bounds, on
/// both backfill (`register`) and live writes (`on_put_value`).
#[test]
fn decimal_scores_rank_numerically_and_match_numeric_range_bounds() {
    use super::super::manager::SortedIndexManager;
    use nodedb_types::Value;
    use rust_decimal::Decimal;
    use std::collections::HashMap;

    let encode_row = |score: &str, native: bool| -> Vec<u8> {
        let row = Value::Object(HashMap::from([(
            "score".to_string(),
            Value::Decimal(score.parse::<Decimal>().expect("decimal")),
        )]));
        if native {
            zerompk::to_msgpack_vec(&row).expect("native encode")
        } else {
            nodedb_types::value_to_msgpack(&row).expect("plain encode")
        }
    };

    let rows = vec![
        (b"k9".to_vec(), encode_row("9.00", false)),
        (b"k10".to_vec(), encode_row("10.00", true)),
        (b"k100".to_vec(), encode_row("100.00", false)),
    ];

    let mut asc = def(WindowConfig::none(), SortDirection::Asc);
    asc.encoder = SortKeyEncoder::new(vec![SortColumn {
        name: "score".into(),
        direction: SortDirection::Asc,
    }]);

    let idx = build(asc.clone(), rows.clone());
    assert_eq!(
        pks(&idx.top_k(5, NOW_MS)),
        vec![(1, "k9"), (2, "k10"), (3, "k100")]
    );
    let in_range = idx.range(Some(&encode_int(8)), Some(&encode_int(20)), NOW_MS);
    assert_eq!(pks(&in_range), vec![(1, "k9"), (2, "k10")]);

    let table = super::super::super::engine_helpers::table_key(0, 1, "scores");
    let mut live = SortedIndexManager::new();
    live.register(0, 1, asc, std::iter::empty());
    for (pk, bytes) in &rows {
        let doc = super::super::super::engine_helpers::decode_document_value(bytes);
        live.on_put_value(table, pk, doc.as_ref());
    }
    assert_eq!(
        pks(&live.top_k(0, 1, "lb", 5, NOW_MS).expect("top_k")),
        vec![(1, "k9"), (2, "k10"), (3, "k100")]
    );
    assert_eq!(
        pks(&live
            .range(
                0,
                1,
                "lb",
                Some(&encode_int(8)),
                Some(&encode_int(20)),
                NOW_MS
            )
            .expect("range")),
        vec![(1, "k9"), (2, "k10")]
    );
}
