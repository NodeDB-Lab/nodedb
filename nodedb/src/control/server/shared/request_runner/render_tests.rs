use super::*;

#[test]
fn mixed_verbs_fold_affected_counts() {
    let mut acc = DmlTagAccumulator::default();
    acc.fold("UPDATE", 1);
    acc.fold("DELETE", 2);
    assert_eq!(acc.finish(), Some((MIXED_VERB, Some(3))));
}

#[test]
fn truncate_followed_by_update_keeps_only_counted_rows() {
    let mut acc = DmlTagAccumulator::default();
    acc.fold("TRUNCATE", 0);
    acc.fold("UPDATE", 4);
    assert_eq!(acc.finish(), Some((MIXED_VERB, Some(4))));
}

#[test]
fn rollback_output_renders_rollback_execution_row() {
    let out = RequestOutput {
        statements: Vec::new(),
        rolled_back: true,
    };
    assert_eq!(
        render_request_rows_json(&out),
        vec![serde_json::json!({ "type": "execution", "tag": "ROLLBACK" })]
    );
}

#[test]
fn planned_table_columns_prefer_wider_data_task_over_empty_fallback() {
    use crate::control::server::response_shape::types::{DdlColType, ShapedRow, ShapedRows};
    use nodedb_types::Value;

    let empty_task = ShapedRows::from_rows(
        vec!["id".to_owned(), "note".to_owned()],
        vec![DdlColType::Text, DdlColType::Text],
        Vec::new(),
    );
    let mut row = ShapedRow::new();
    row.insert("id".to_owned(), Value::String("a".to_owned()));
    row.insert("note".to_owned(), Value::String("v1".to_owned()));
    row.insert("_ts_system".to_owned(), Value::Integer(100));
    let data_task = ShapedRows::from_rows(
        vec!["id".to_owned(), "note".to_owned(), "_ts_system".to_owned()],
        vec![DdlColType::Text, DdlColType::Text, DdlColType::Int8],
        vec![row],
    );

    let out = RequestOutput {
        statements: vec![StatementOutput::Planned(StatementAnswer {
            rows: vec![empty_task, data_task],
            tag: None,
            last_lsn: 0,
            warnings: Vec::new(),
        })],
        rolled_back: false,
    };
    let rendered = render_request_table_json(&out);
    assert_eq!(
        rendered.columns,
        Some(vec![
            "id".to_owned(),
            "note".to_owned(),
            "_ts_system".to_owned(),
        ])
    );
    assert_eq!(rendered.rows.len(), 1);
}
