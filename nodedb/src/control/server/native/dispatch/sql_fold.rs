// SPDX-License-Identifier: BUSL-1.1

//! Rendering one or more native SQL statement answers: columns and rows,
//! status rows, warnings, and command tags, or the error frame it stopped with.

use nodedb_types::Value;
use nodedb_types::protocol::NativeResponse;

use crate::control::server::native::sqlstate_code::sqlstate_error;
use crate::control::server::response_shape::types::FoldedTag;
use crate::control::server::shared::ddl::DdlResult;
use crate::control::server::shared::request_runner::{
    DmlTagAccumulator, RequestOutput, StatementOutput,
};
use crate::control::server::shared::statement_exec::{StatementAnswer, StatementError};

use super::{
    apply_dml_outcome, dml_fold_error_to_native, error_code_to_native, error_response_to_native,
    error_to_native, error_to_native_with_sqlstate, shape_error_to_native, to_native_columns_rows,
};

/// Merge column headers across tasks or frames: a data-bearing batch replaces
/// any fallback header from empty tasks and never shrinks once data-bearing
/// columns are latched. Empty tasks still latch a fallback header for zero-row
/// results.
fn merge_columns(
    target: &mut Option<Vec<String>>,
    from_rows: &mut bool,
    cols: Vec<String>,
    has_rows: bool,
) {
    if cols.is_empty() {
        return;
    }
    if has_rows {
        if !*from_rows || target.as_ref().is_none_or(|prev| cols.len() > prev.len()) {
            *target = Some(cols);
            *from_rows = true;
        }
    } else if !*from_rows && target.as_ref().is_none_or(|prev| cols.len() > prev.len()) {
        *target = Some(cols);
    }
}

/// Folds multiple native statement frames or [`RequestOutput`] answers into one
/// [`NativeResponse`], preserving status rows (`BEGIN`, `CREATE TABLE`, `COMMIT`)
/// whenever no query/returning row set is returned, and combining row sets and
/// DML tags cleanly across statements.
#[derive(Default)]
pub(super) struct NativeFold {
    data_columns: Option<Vec<String>>,
    data_columns_from_rows: bool,
    data_rows: Vec<Vec<Value>>,
    status_rows: Vec<Vec<Value>>,
    dml: DmlTagAccumulator,
    warnings: Vec<String>,
    watermark_lsn: u64,
}

impl NativeFold {
    /// Fold one single-statement [`NativeResponse`] frame into the batch.
    pub(super) fn fold_frame(&mut self, frame: NativeResponse) {
        self.watermark_lsn = self.watermark_lsn.max(frame.watermark_lsn);
        self.warnings.extend(frame.warnings);

        let is_status_only = frame.command.is_none()
            && frame
                .columns
                .as_deref()
                .is_some_and(|cols| cols.len() == 1 && cols[0] == "status");
        if is_status_only {
            if let Some(rows) = frame.rows {
                self.status_rows.extend(rows);
            }
            return;
        }

        let has_rows = frame.rows.as_ref().is_some_and(|rows| !rows.is_empty());
        if let Some(cols) = frame.columns {
            merge_columns(
                &mut self.data_columns,
                &mut self.data_columns_from_rows,
                cols,
                has_rows,
            );
        }
        if let Some(rows) = frame.rows {
            self.data_rows.extend(rows);
        }
        if let Some(cmd) = frame.command {
            self.dml.fold(&cmd, frame.rows_affected.unwrap_or(0));
        }
    }

    /// Fold structured output from [`RequestOutput`] into this accumulator.
    pub(super) fn fold_runner_output(&mut self, output: RequestOutput) {
        for stmt in output.statements {
            match stmt {
                StatementOutput::Ddl(results) => {
                    for res in results {
                        match res {
                            DdlResult::Status {
                                command,
                                rows_affected: Some(n),
                            } => self.dml.fold(&command, n),
                            DdlResult::Status {
                                command,
                                rows_affected: None,
                            } => self.status_rows.push(vec![Value::String(command)]),
                            DdlResult::Rows(mut shaped)
                            | DdlResult::Returning {
                                rows: mut shaped, ..
                            } => {
                                if let Some(notice) = shaped.notice.take() {
                                    self.warnings.push(notice);
                                }
                                let (cols, rows) = to_native_columns_rows(&shaped);
                                merge_columns(
                                    &mut self.data_columns,
                                    &mut self.data_columns_from_rows,
                                    cols,
                                    !rows.is_empty(),
                                );
                                self.data_rows.extend(rows);
                            }
                            DdlResult::Empty => {}
                        }
                    }
                }
                StatementOutput::Planned(answer) => {
                    self.watermark_lsn = self.watermark_lsn.max(answer.last_lsn);
                    self.warnings.extend(answer.warnings);
                    for shaped in &answer.rows {
                        let (cols, rows) = to_native_columns_rows(shaped);
                        merge_columns(
                            &mut self.data_columns,
                            &mut self.data_columns_from_rows,
                            cols,
                            !rows.is_empty(),
                        );
                        self.data_rows.extend(rows);
                    }
                    self.dml.fold_answer_tag(answer.tag);
                }
            }
        }
        if output.rolled_back && self.data_columns.is_none() && self.status_rows.is_empty() {
            self.status_rows
                .push(vec![Value::String("ROLLBACK".to_owned())]);
        }
    }

    /// Build the final [`NativeResponse`] frame for `seq`.
    pub(super) fn finish(self, seq: u64) -> NativeResponse {
        let mut r = NativeResponse::ok(seq);
        r.watermark_lsn = self.watermark_lsn;
        r.warnings = self.warnings;

        if let Some(cols) = self.data_columns {
            r.columns = Some(cols);
            r.rows = Some(self.data_rows);
        } else if !self.status_rows.is_empty() {
            r.columns = Some(vec!["status".to_owned()]);
            r.rows = Some(self.status_rows);
            r.rows_affected = Some(1);
        }

        if let Some((verb, count)) = self.dml.finish() {
            r.command = Some(verb.to_owned());
            r.rows_affected = count;
        }
        r
    }
}

/// The native frame for a statement's answer or error.
pub(super) fn statement_result_to_native(
    seq: u64,
    result: Result<StatementAnswer, StatementError>,
) -> NativeResponse {
    match result {
        Ok(answer) => answer_to_native(seq, answer),
        Err(error) => statement_error_to_native(seq, error),
    }
}

/// The native frame for a statement's answer. Data-bearing tasks replace
/// fallback headers from empty tasks and never shrink columns; empty tasks
/// still preserve column headers on zero-row results.
pub(super) fn answer_to_native(seq: u64, answer: StatementAnswer) -> NativeResponse {
    let mut r = NativeResponse::ok(seq);
    r.watermark_lsn = answer.last_lsn;
    r.warnings = answer.warnings;
    let mut columns = None;
    let mut columns_from_rows = false;
    let mut rows = Vec::new();
    for shaped in &answer.rows {
        let (task_columns, task_rows) = to_native_columns_rows(shaped);
        merge_columns(
            &mut columns,
            &mut columns_from_rows,
            task_columns,
            !task_rows.is_empty(),
        );
        rows.extend(task_rows);
    }
    if let Some(cols) = columns {
        r.columns = Some(cols);
        r.rows = Some(rows);
    }
    match answer.tag {
        Some(FoldedTag::Dml(outcome)) => apply_dml_outcome(&mut r, outcome),
        Some(FoldedTag::Opaque) | None => {}
    }
    r
}

/// The native error frame for why a statement stopped.
pub(super) fn statement_error_to_native(seq: u64, error: StatementError) -> NativeResponse {
    match error {
        StatementError::Error(error) => error_to_native(seq, &error),
        StatementError::Quota(error) => error_to_native_with_sqlstate(seq, "53400", &error),
        StatementError::TenantIsolation => {
            sqlstate_error(seq, "42501", "tenant isolation violation")
        }
        StatementError::Rejected(code) => error_code_to_native(seq, code.as_ref()),
        StatementError::Response(response) => error_response_to_native(seq, &response),
        StatementError::DmlFold(error) => dml_fold_error_to_native(seq, &error),
        StatementError::Shape(error) => shape_error_to_native(seq, &error),
    }
}

#[cfg(test)]
mod tests {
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
}
