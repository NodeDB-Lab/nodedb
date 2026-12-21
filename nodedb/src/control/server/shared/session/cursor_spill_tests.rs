use super::*;

fn rows(count: usize) -> Vec<String> {
    (0..count).map(|i| format!("row{i}")).collect()
}

#[test]
fn a_set_inside_the_cap_passes_through_whole() {
    let config = CursorSpillConfig {
        max_in_memory_rows: 100,
    };
    let kept = enforce_cursor_limit(rows(50), &config).expect("50 rows fit under 100");
    assert_eq!(kept.len(), 50);
}

#[test]
fn a_set_exactly_at_the_cap_passes_through_whole() {
    let config = CursorSpillConfig {
        max_in_memory_rows: 100,
    };
    let kept = enforce_cursor_limit(rows(100), &config).expect("the cap is inclusive");
    assert_eq!(kept.len(), 100);
}

#[test]
fn a_set_over_the_cap_is_refused_rather_than_shortened() {
    let config = CursorSpillConfig {
        max_in_memory_rows: 100,
    };
    let error = enforce_cursor_limit(rows(200), &config)
        .expect_err("an over-cap set must not resolve to a short cursor");
    assert_eq!(error.row_count, 200);
    assert_eq!(error.max_rows, 100);
    assert_eq!(error.sqlstate(), "54000");
}

#[test]
fn the_message_names_both_counts() {
    let error = CursorLimitExceeded {
        row_count: 200,
        max_rows: 100,
    };
    let rendered = error.to_string();
    assert!(rendered.contains("200"), "{rendered}");
    assert!(rendered.contains("100"), "{rendered}");
}
