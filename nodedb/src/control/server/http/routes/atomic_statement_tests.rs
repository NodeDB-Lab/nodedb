use super::*;
use crate::control::server::response_shape::types::{DmlOutcome, ShapedRows};

fn answer(tag: Option<FoldedTag>) -> StatementAnswer {
    StatementAnswer {
        rows: Vec::new(),
        warnings: Vec::new(),
        tag,
        last_lsn: 0,
    }
}

#[test]
fn a_counted_write_answers_one_affected_row() {
    let answered = answer_json_rows(answer(Some(FoldedTag::Dml(DmlOutcome {
        verb: "INSERT",
        affected: 2,
    }))));
    assert_eq!(answered.columns, None);
    assert_eq!(answered.rows, vec![serde_json::json!({ "affected": 2 })]);
}

#[test]
fn an_opaque_statement_answers_no_rows() {
    assert!(
        answer_json_rows(answer(Some(FoldedTag::Opaque)))
            .rows
            .is_empty()
    );
    assert!(answer_json_rows(answer(None)).rows.is_empty());
}

#[test]
fn zero_row_select_preserves_column_headers() {
    let answered = answer_json_rows(StatementAnswer {
        rows: vec![ShapedRows::from_rows(
            vec!["id".to_string(), "val".to_string()],
            ShapedRows::text_types(2),
            Vec::new(),
        )],
        warnings: Vec::new(),
        tag: None,
        last_lsn: 0,
    });
    assert_eq!(
        answered.columns,
        Some(vec!["id".to_string(), "val".to_string()])
    );
    assert!(answered.rows.is_empty());
}
