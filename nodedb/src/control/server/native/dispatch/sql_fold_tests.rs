use super::*;

#[test]
fn fold_preserves_create_and_commit_status_rows_beside_dml_tag() {
    let mut fold = NativeFold::default();
    fold.fold_frame(NativeResponse::status_row(1, "BEGIN"));
    fold.fold_frame(NativeResponse::status_row(1, "CREATE TABLE"));
    let mut ins = NativeResponse::ok(1);
    ins.command = Some("INSERT".to_owned());
    ins.rows_affected = Some(2);
    fold.fold_frame(ins);
    fold.fold_frame(NativeResponse::status_row(1, "COMMIT"));

    let out = fold.finish(1);
    assert_eq!(out.columns, Some(vec!["status".to_owned()]));
    assert_eq!(
        out.rows,
        Some(vec![
            vec![Value::String("BEGIN".to_owned())],
            vec![Value::String("CREATE TABLE".to_owned())],
            vec![Value::String("COMMIT".to_owned())],
        ])
    );
    assert_eq!(out.command.as_deref(), Some("INSERT"));
    assert_eq!(out.rows_affected, Some(2));
}

#[test]
fn fold_combines_multi_statement_row_sets() {
    let mut fold = NativeFold::default();
    let mut first = NativeResponse::ok(1);
    first.columns = Some(vec!["id".to_owned()]);
    first.rows = Some(vec![vec![Value::Integer(1)]]);
    let mut second = NativeResponse::ok(1);
    second.columns = Some(vec!["id".to_owned()]);
    second.rows = Some(vec![vec![Value::Integer(2)]]);
    fold.fold_frame(NativeResponse::status_row(1, "CREATE TABLE"));
    fold.fold_frame(first);
    fold.fold_frame(second);

    let out = fold.finish(1);
    assert_eq!(out.columns, Some(vec!["id".to_owned()]));
    assert_eq!(
        out.rows,
        Some(vec![vec![Value::Integer(1)], vec![Value::Integer(2)]])
    );
}

#[test]
fn answer_to_native_preserves_columns_on_zero_row_select_and_omits_them_for_plain_dml() {
    use crate::control::server::response_shape::types::{DdlColType, ShapedRows};
    use crate::control::server::shared::statement_exec::StatementAnswer;

    let empty_select = StatementAnswer {
        rows: vec![ShapedRows::from_rows(
            vec!["id".to_owned(), "name".to_owned()],
            vec![DdlColType::Int8, DdlColType::Text],
            Vec::new(),
        )],
        tag: None,
        last_lsn: 0,
        warnings: Vec::new(),
    };
    let select_frame = answer_to_native(7, empty_select);
    assert_eq!(
        select_frame.columns,
        Some(vec!["id".to_owned(), "name".to_owned()])
    );
    assert_eq!(select_frame.rows, Some(Vec::new()));

    let plain_dml = StatementAnswer {
        rows: Vec::new(),
        tag: None,
        last_lsn: 0,
        warnings: Vec::new(),
    };
    let dml_frame = answer_to_native(8, plain_dml);
    assert_eq!(dml_frame.columns, None);
    assert_eq!(dml_frame.rows, None);
}

#[test]
fn empty_task_columns_replaced_by_wider_data_task_and_never_shrunk() {
    use crate::control::server::response_shape::types::{DdlColType, ShapedRow, ShapedRows};
    use crate::control::server::shared::statement_exec::StatementAnswer;

    let empty_task = ShapedRows::from_rows(
        vec!["id".to_owned(), "note".to_owned()],
        vec![DdlColType::Text, DdlColType::Text],
        Vec::new(),
    );
    let mut wide_row = ShapedRow::new();
    wide_row.insert("id".to_owned(), Value::String("a".to_owned()));
    wide_row.insert("note".to_owned(), Value::String("v1".to_owned()));
    wide_row.insert("_ts_system".to_owned(), Value::Integer(100));
    wide_row.insert("_ts_valid_from".to_owned(), Value::Integer(i64::MIN));
    wide_row.insert("_ts_valid_until".to_owned(), Value::Integer(i64::MAX));
    let wide_task = ShapedRows::from_rows(
        vec![
            "id".to_owned(),
            "note".to_owned(),
            "_ts_system".to_owned(),
            "_ts_valid_from".to_owned(),
            "_ts_valid_until".to_owned(),
        ],
        vec![
            DdlColType::Text,
            DdlColType::Text,
            DdlColType::Int8,
            DdlColType::Int8,
            DdlColType::Int8,
        ],
        vec![wide_row],
    );
    let mut narrow_row = ShapedRow::new();
    narrow_row.insert("id".to_owned(), Value::String("b".to_owned()));
    narrow_row.insert("note".to_owned(), Value::String("v2".to_owned()));
    let narrow_data_task = ShapedRows::from_rows(
        vec!["id".to_owned(), "note".to_owned()],
        vec![DdlColType::Text, DdlColType::Text],
        vec![narrow_row],
    );

    let expected_cols = Some(vec![
        "id".to_owned(),
        "note".to_owned(),
        "_ts_system".to_owned(),
        "_ts_valid_from".to_owned(),
        "_ts_valid_until".to_owned(),
    ]);

    let answer = StatementAnswer {
        rows: vec![
            empty_task.clone(),
            wide_task.clone(),
            narrow_data_task.clone(),
        ],
        tag: None,
        last_lsn: 0,
        warnings: Vec::new(),
    };
    let frame = answer_to_native(9, answer);
    assert_eq!(frame.columns, expected_cols);
    assert_eq!(frame.rows.as_ref().map(Vec::len), Some(2));

    let mut fold = NativeFold::default();
    fold.fold_runner_output(RequestOutput {
        statements: vec![StatementOutput::Planned(StatementAnswer {
            rows: vec![empty_task, wide_task, narrow_data_task],
            tag: None,
            last_lsn: 0,
            warnings: Vec::new(),
        })],
        rolled_back: false,
    });
    let folded = fold.finish(10);
    assert_eq!(folded.columns, expected_cols);
    assert_eq!(folded.rows.as_ref().map(Vec::len), Some(2));
}
