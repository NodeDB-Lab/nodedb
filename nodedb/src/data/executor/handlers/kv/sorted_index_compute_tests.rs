use super::*;

#[test]
fn builds_unwindowed_def() {
    let sort_columns = vec![("score".to_string(), "DESC".to_string())];
    let def = build_sorted_index_def(BuildSortedIndexDefParams {
        collection: "players",
        index_name: "lb",
        sort_columns: &sort_columns,
        key_column: "player_id",
        window_type: "",
        window_timestamp_column: "",
        window_start_ms: 0,
        window_end_ms: 0,
    })
    .expect("build unwindowed def");
    assert_eq!(def.name, "lb");
    assert_eq!(def.collection, "players");
    assert!(def.window.is_unwindowed());
}

#[test]
fn custom_window_missing_timestamp_column_is_rejected() {
    let sort_columns = vec![("score".to_string(), "DESC".to_string())];
    let err = build_sorted_index_def(BuildSortedIndexDefParams {
        collection: "players",
        index_name: "lb",
        sort_columns: &sort_columns,
        key_column: "player_id",
        window_type: "CUSTOM",
        window_timestamp_column: "updated_at",
        window_start_ms: 1_000,
        window_end_ms: 2_000,
    })
    .expect_err("must reject missing timestamp column");
    match err {
        ErrorCode::RejectedPrevalidation { reason } => {
            assert!(reason.contains("updated_at"));
        }
        other => panic!("expected RejectedPrevalidation, got {other:?}"),
    }
}

#[test]
fn custom_window_preserves_exact_bounds() {
    let sort_columns = vec![("updated_at".to_string(), "ASC".to_string())];
    let def = build_sorted_index_def(BuildSortedIndexDefParams {
        collection: "players",
        index_name: "lb",
        sort_columns: &sort_columns,
        key_column: "player_id",
        window_type: "CUSTOM",
        window_timestamp_column: "updated_at",
        window_start_ms: 1_700_000_000_000,
        window_end_ms: 1_700_100_000_000,
    })
    .expect("build custom window def");
    match def.window.window_type {
        crate::engine::kv::sorted_index::window::WindowType::Custom { start_ms, end_ms } => {
            assert_eq!(start_ms, 1_700_000_000_000);
            assert_eq!(end_ms, 1_700_100_000_000);
        }
        other => panic!("expected Custom window, got {other:?}"),
    }
}
