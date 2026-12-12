// SPDX-License-Identifier: BUSL-1.1

//! Shared JSON / NDJSON / DML-tag rendering for [`super::execute::RequestOutput`].

use crate::control::server::response_shape::cell::row_to_wire_json;
use crate::control::server::response_shape::types::dml_outcome::MIXED_VERB;
use crate::control::server::response_shape::types::{DmlOutcome, FoldedTag};
use crate::control::server::shared::ddl::DdlResult;
use crate::control::server::shared::statement_exec::StatementAnswer;

use super::execute::{RequestOutput, StatementOutput};

/// Folds counted DML outcomes across multiple statements using the exact
/// single-request verb fold rule (`MIXED` when non-`INSERT`/`UPDATE` verbs differ).
#[derive(Debug, Default, Clone)]
pub(crate) struct DmlTagAccumulator {
    pub(crate) verb: Option<String>,
    pub(crate) affected: u64,
}

impl DmlTagAccumulator {
    /// Fold one count-bearing command verb and affected count.
    pub(crate) fn fold(&mut self, verb: &str, affected: u64) {
        let Some(current) = self.verb.as_deref() else {
            self.verb = Some(verb.to_owned());
            self.affected = if DmlOutcome::verb_carries_count(verb) {
                affected
            } else {
                0
            };
            return;
        };
        if current == verb {
            if DmlOutcome::verb_carries_count(verb) {
                self.affected = self.affected.saturating_add(affected);
            }
            return;
        }
        if matches!((current, verb), ("INSERT", "UPDATE") | ("UPDATE", "INSERT")) {
            self.verb = Some("INSERT".to_owned());
            self.affected = self.affected.saturating_add(affected);
            return;
        }
        let next_count = if DmlOutcome::verb_carries_count(verb) {
            affected
        } else {
            0
        };
        self.verb = Some(MIXED_VERB.to_owned());
        self.affected = self.affected.saturating_add(next_count);
    }

    /// Fold an arbitrary [`StatementAnswer`] tag if it produced a DML outcome.
    pub(crate) fn fold_answer_tag(&mut self, tag: Option<FoldedTag>) {
        if let Some(FoldedTag::Dml(outcome)) = tag {
            self.fold(outcome.verb, outcome.affected);
        }
    }

    /// Finished command verb and optional row count (`None` for `TRUNCATE`).
    pub(crate) fn finish(&self) -> Option<(&str, Option<u64>)> {
        let verb = self.verb.as_deref()?;
        let count = DmlOutcome::verb_carries_count(verb).then_some(self.affected);
        Some((verb, count))
    }
}

/// JSON rows and optional announced column headers rendered from DDL or
/// multi-statement execution.
pub(crate) struct RenderedRequestJson {
    pub(crate) columns: Option<Vec<String>>,
    pub(crate) rows: Vec<serde_json::Value>,
}

fn capture_columns(
    target: &mut Option<Vec<String>>,
    from_rows: &mut bool,
    columns: &[String],
    has_rows: bool,
) {
    if columns.is_empty() {
        return;
    }
    if has_rows {
        if !*from_rows
            || target
                .as_ref()
                .is_none_or(|prev| columns.len() > prev.len())
        {
            *target = Some(columns.to_vec());
            *from_rows = true;
        }
    } else if !*from_rows
        && target
            .as_ref()
            .is_none_or(|prev| columns.len() > prev.len())
    {
        *target = Some(columns.to_vec());
    }
}

fn ddl_status_json(command: &str, rows_affected: Option<u64>) -> serde_json::Value {
    let mut obj = serde_json::Map::new();
    obj.insert("type".into(), serde_json::json!("execution"));
    obj.insert("tag".into(), serde_json::json!(command));
    if let Some(n) = rows_affected {
        obj.insert("rows_affected".into(), serde_json::json!(n));
    }
    serde_json::Value::Object(obj)
}

/// Render a list of protocol-neutral [`DdlResult`] values into JSON rows and
/// optional column headers, preserving `#523` `rows_affected` on DDL status rows.
pub(crate) fn render_ddl_table_json(results: Vec<DdlResult>) -> RenderedRequestJson {
    let mut columns = None;
    let mut columns_from_rows = false;
    let mut rows = Vec::new();
    for result in results {
        match result {
            DdlResult::Status {
                command,
                rows_affected,
            } => {
                rows.push(ddl_status_json(&command, rows_affected));
            }
            DdlResult::Rows(shaped) | DdlResult::Returning { rows: shaped, .. } => {
                capture_columns(
                    &mut columns,
                    &mut columns_from_rows,
                    &shaped.columns,
                    !shaped.rows.is_empty(),
                );
                for row in &shaped.rows {
                    rows.push(serde_json::Value::Object(row_to_wire_json(row)));
                }
            }
            DdlResult::Empty => {
                rows.push(serde_json::json!({ "type": "empty" }));
            }
        }
    }
    RenderedRequestJson { columns, rows }
}

/// Render a list of protocol-neutral [`DdlResult`] values into JSON rows,
/// preserving `#523` `rows_affected` on DDL status rows.
pub(crate) fn render_ddl_results_json(results: Vec<DdlResult>) -> Vec<serde_json::Value> {
    render_ddl_table_json(results).rows
}

/// Convert a finished multi-statement [`RequestOutput`] into JSON rows and
/// optional column headers for HTTP `/v1/query` and WebSocket RPC:
///
/// - If any statement produced query or `RETURNING` data rows (or announced
///   column headers without preceding DDL statuses), return those headers and rows.
/// - Otherwise if DDL status rows were produced, return those (preserving `#523`
///   `rows_affected`), followed by any folded planned-DML `{"affected": n}` row.
/// - Otherwise if the batch was rolled back via a `ROLLBACK` wrapper, return a
///   single `{"type": "execution", "tag": "ROLLBACK"}` status object.
/// - Otherwise if planned DML writes ran, return one `[{"affected": n}]` row.
pub(crate) fn render_request_table_json(output: &RequestOutput) -> RenderedRequestJson {
    let mut data_columns = None;
    let mut data_columns_from_rows = false;
    let mut data_rows = Vec::new();
    let mut ddl_statuses = Vec::new();
    let mut dml_fold = DmlTagAccumulator::default();

    for stmt in &output.statements {
        match stmt {
            StatementOutput::Ddl(results) => {
                for res in results {
                    match res {
                        DdlResult::Rows(shaped) | DdlResult::Returning { rows: shaped, .. } => {
                            capture_columns(
                                &mut data_columns,
                                &mut data_columns_from_rows,
                                &shaped.columns,
                                !shaped.rows.is_empty(),
                            );
                            for row in &shaped.rows {
                                data_rows.push(serde_json::Value::Object(row_to_wire_json(row)));
                            }
                        }
                        DdlResult::Status {
                            command,
                            rows_affected,
                        } => {
                            ddl_statuses.push(ddl_status_json(command, *rows_affected));
                        }
                        DdlResult::Empty => {}
                    }
                }
            }
            StatementOutput::Planned(answer) => {
                for shaped in &answer.rows {
                    capture_columns(
                        &mut data_columns,
                        &mut data_columns_from_rows,
                        &shaped.columns,
                        !shaped.rows.is_empty(),
                    );
                }
                append_planned_rows(&mut data_rows, answer);
                if answer.rows.is_empty() {
                    dml_fold.fold_answer_tag(answer.tag);
                }
            }
        }
    }

    if !data_rows.is_empty() {
        return RenderedRequestJson {
            columns: data_columns,
            rows: data_rows,
        };
    }
    if !ddl_statuses.is_empty() {
        if let Some((_, Some(affected))) = dml_fold.finish() {
            ddl_statuses.push(serde_json::json!({ "affected": affected }));
        }
        return RenderedRequestJson {
            columns: None,
            rows: ddl_statuses,
        };
    }
    if data_columns.is_some() && !output.rolled_back {
        return RenderedRequestJson {
            columns: data_columns,
            rows: Vec::new(),
        };
    }
    if output.rolled_back {
        return RenderedRequestJson {
            columns: None,
            rows: vec![serde_json::json!({ "type": "execution", "tag": "ROLLBACK" })],
        };
    }
    if let Some((_, Some(affected))) = dml_fold.finish() {
        return RenderedRequestJson {
            columns: None,
            rows: vec![serde_json::json!({ "affected": affected })],
        };
    }
    if dml_fold.verb.is_some() {
        return RenderedRequestJson {
            columns: None,
            rows: vec![serde_json::json!({ "affected": 0 })],
        };
    }
    RenderedRequestJson {
        columns: None,
        rows: Vec::new(),
    }
}

/// Convert a finished multi-statement [`RequestOutput`] into JSON rows for
/// HTTP `/v1/query` and WebSocket RPC.
pub(crate) fn render_request_rows_json(output: &RequestOutput) -> Vec<serde_json::Value> {
    render_request_table_json(output).rows
}

fn append_planned_rows(out: &mut Vec<serde_json::Value>, answer: &StatementAnswer) {
    for shaped in &answer.rows {
        for row in &shaped.rows {
            out.push(serde_json::Value::Object(row_to_wire_json(row)));
        }
    }
}

/// Convert [`RequestOutput`] into newline-delimited JSON lines for `/v1/query/stream`.
pub(crate) fn render_output_ndjson(output: &RequestOutput) -> String {
    let mut ndjson = String::new();
    for row in render_request_rows_json(output) {
        ndjson.push_str(&row.to_string());
        ndjson.push('\n');
    }
    ndjson
}

#[cfg(test)]
mod tests {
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
}
