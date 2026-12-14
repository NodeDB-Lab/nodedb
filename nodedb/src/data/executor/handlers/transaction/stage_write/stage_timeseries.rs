// SPDX-License-Identifier: BUSL-1.1

//! Statement-time staging for `TimeseriesOp::Ingest`.
//!
//! A timeseries INSERT issued inside a `BEGIN..COMMIT` block is staged here,
//! one overlay `Put` per row, so a later same-transaction RAW timeseries
//! SELECT observes the newly inserted rows (read-your-own-writes) before
//! COMMIT. COMMIT resolves the buffered `TimeseriesOp::Ingest` plan into a
//! redo sub-record, which is the sole durable apply. The staged batch records
//! the instant it read as its default row timestamp, and resolve stamps the
//! batch's untimed rows with that instant, so every replica stores the rows
//! the statement decided.
//!
//! No memtable mutation at statement time: staging writes ONLY into the
//! per-transaction overlay (`txn_overlays`), never into `columnar_memtables`.
//! ROLLBACK is therefore handled entirely by dropping / rewinding the
//! transaction overlay (`TxnOverlay`'s journal, `MetaOp::DropTxnOverlay`) —
//! no undo-log entry is required, exactly like the columnar statement-time
//! staging path.
//!
//! Row-level security: the write policy decides every row here, at the
//! statement, before any overlay entry is written. Both payload shapes are
//! decided through the same helpers the Data-Plane ingest gate uses, on the
//! NORMALIZED row — the values that will be stored, not the values that were
//! submitted — so the statement-time decision and the COMMIT-time one are made
//! on a byte-identical image and can never disagree.
//!
//! Row identity: a timeseries row is identified internally by its `series_id`
//! (a hash of measurement + tags), which is not a cross-engine surrogate. For
//! staging, each row is keyed by the per-row `Surrogate` the planner minted
//! via `assign_fresh` (`convert_timeseries_ingest`) — a fresh unique id per
//! row so every staged INSERT occupies its own overlay slot. The overlay's
//! identity side-map holds that surrogate's decimal `RowIdentity`.
//!
//! Row body encoding: each row's `{field => value}` map is stored VERBATIM
//! (the exact column names the INSERT used) and encoded via
//! `nodedb_types::value_to_msgpack` — the same shape
//! `merge_overlay_into_timeseries_scan` decodes and re-emits. Verbatim keys are
//! deliberate: the residual time predicate the planner extracts into the
//! scan's `time_range` is NOT stripped from the serialized field-filters, so a
//! `WHERE ts >= …` scan still carries a `ts` `ScanFilter`. `ScanFilter::matches_binary`
//! returns `false` for a field absent from the row, so renaming the timestamp
//! column would make that residual filter drop every staged row. Keeping the
//! original key lets both the field-filter (`matches_binary` on `ts`) and the
//! merge's alias-aware time-range prune resolve correctly.

use nodedb_types::value::Value;
use nodedb_types::{RowIdentity, Surrogate};

use super::context::StageCtx;
use super::stage_timeseries_ilp::preview_target;
use crate::bridge::envelope::{ErrorCode, Response};
use crate::data::executor::core_loop::CoreLoop;
use crate::data::executor::handlers::timeseries::ParsedTsBatch;
use crate::data::executor::task::ExecutionTask;
use crate::types::TxnId;

/// Inputs for [`CoreLoop::stage_timeseries_insert`]. Bundled because the raw
/// parameter list exceeds the project's too-many-arguments bound.
pub(in crate::data::executor) struct StageTimeseriesInsertParams<'a> {
    pub task: &'a ExecutionTask,
    pub tid: u64,
    pub txn_id: TxnId,
    pub collection: &'a str,
    pub payload: &'a [u8],
    pub surrogates: &'a [Surrogate],
    pub format: &'a str,
    /// Compiled row-level-security WRITE predicate carried by the plan,
    /// decided here against the normalized row every payload shape produces.
    pub rls_write_check: &'a nodedb_types::RlsWriteCheck,
}

/// Borrowed inputs for the canonical line-protocol staging path. Bundled
/// because the raw parameter list exceeds the project's too-many-arguments
/// bound.
pub(super) struct CanonicalIlpStage<'a> {
    pub task: &'a ExecutionTask,
    pub tid: u64,
    pub txn_id: TxnId,
    pub collection: &'a str,
    pub payload: &'a [u8],
    pub surrogates: &'a [Surrogate],
    pub rls_write_check: &'a nodedb_types::RlsWriteCheck,
}

impl CoreLoop {
    /// Stage a `TimeseriesOp::Ingest` batch: decode the msgpack row maps and
    /// stage one overlay `Put` per row keyed by its surrogate, body stored
    /// verbatim. Returns the shared `stage_count_response` shape
    /// (`{"affected": N}`).
    pub(in crate::data::executor) fn stage_timeseries_insert(
        &mut self,
        params: StageTimeseriesInsertParams<'_>,
    ) -> Response {
        let StageTimeseriesInsertParams {
            task,
            tid,
            txn_id,
            collection,
            payload,
            surrogates,
            format,
            rls_write_check,
        } = params;

        let stage = CanonicalIlpStage {
            task,
            tid,
            txn_id,
            collection,
            payload,
            surrogates,
            rls_write_check,
        };
        if format == crate::engine::timeseries::resolved_ingest::RESOLVED_INGEST_FORMAT {
            return self.stage_resolved_timeseries(stage);
        }
        // The payload is normalized and parsed once. The gates, the preview
        // and the stamp all read this one parse.
        let text = match self.normalized_ts_payload(
            task.request.database_id,
            crate::types::TenantId::new(tid),
            collection,
            payload,
            format,
        ) {
            Ok(text) => text,
            Err(error) => return self.response_error(task, crate::Error::DataPlane(error)),
        };
        let batch = match ParsedTsBatch::parse(&text) {
            Ok(batch) => batch,
            Err(error) => {
                return self.response_error(
                    task,
                    crate::Error::DataPlane(ErrorCode::RejectedPrevalidation {
                        reason: format!("timeseries ingest: unparsable line protocol: {error}"),
                    }),
                );
            }
        };
        // A temporal column set the wrong way, or a value a declared DECIMAL,
        // UUID or BOOLEAN column does not take, refuses the statement before
        // anything is staged.
        if let Err(error) = self.admit_ts_ingest_lines(
            task.request.database_id,
            crate::types::TenantId::new(tid),
            collection,
            batch.lines(),
            format,
        ) {
            return self.response_error(task, error);
        }
        // The canonical line list always travels with one token per line.
        if format == "ilp-msgpack" {
            return self.stage_canonical_ilp_rows(stage, &batch);
        }
        // An ingest with no surrogates has no overlay key for its rows.
        if surrogates.is_empty() {
            return self.stage_unkeyed_timeseries(stage, &batch);
        }
        if format == "ilp" {
            return self.stage_raw_ilp_rows(stage, &batch);
        }

        let rows: Vec<Value> = match nodedb_types::value_from_msgpack(payload) {
            Ok(Value::Array(arr)) => arr,
            Ok(v @ Value::Object(_)) => vec![v],
            Ok(_) => {
                return self.response_error(
                    task,
                    ErrorCode::Internal {
                        detail: "timeseries insert: payload must be array or object".into(),
                    },
                );
            }
            Err(e) => {
                return self.response_error(
                    task,
                    ErrorCode::Internal {
                        detail: format!("timeseries insert: invalid payload: {e}"),
                    },
                );
            }
        };

        if rows.is_empty() {
            return self.response_error(
                task,
                ErrorCode::Internal {
                    detail: "empty payload".into(),
                },
            );
        }

        // The default timestamp of every untimed row in this batch. The write
        // policy decides against it here, and COMMIT resolve stamps the rows
        // with it, so the stored image is the one decided.
        let now_ms = self.ingest_stamp_ms();

        // Decide the whole batch before the first staged put, so a refusal
        // leaves the overlay untouched and reports no affected count.
        //
        // The decision runs on the payload rather than on the decoded rows
        // above, because the policy governs the row that will be STORED and the
        // ingest normalizes these values on the way there — a numeric-looking
        // string becomes a number, the time column becomes milliseconds under
        // the declared `TIME_KEY`. `admit_msgpack_rows` performs that exact
        // normalization, so this gate and the one COMMIT replay runs decide a
        // byte-identical image and cannot disagree.
        let ts_time_key = self.declared_ts_time_key(
            task.request.database_id,
            crate::types::TenantId::new(tid),
            collection,
        );
        let exact = self.declared_ts_exact_columns(
            task.request.database_id,
            crate::types::TenantId::new(tid),
            collection,
        );
        let msgpack_batch = crate::data::executor::handlers::timeseries::MsgpackBatch {
            payload,
            measurement: collection
                .split_once(':')
                .map(|(_, name)| name)
                .unwrap_or(collection),
            time_key: ts_time_key,
            default_timestamp_ms: now_ms,
            exact: &exact,
        };
        if let Err(error) = crate::data::executor::handlers::timeseries::admit_msgpack_rows(
            rls_write_check,
            crate::data::executor::handlers::timeseries::MsgpackBatch {
                payload: msgpack_batch.payload,
                measurement: msgpack_batch.measurement,
                time_key: msgpack_batch.time_key,
                default_timestamp_ms: msgpack_batch.default_timestamp_ms,
                exact: msgpack_batch.exact,
            },
            tid,
            collection,
            &self.crs_context(),
        ) {
            return self.response_error(task, error);
        }
        let (ilp_text, line_indices) =
            match crate::data::executor::handlers::timeseries::normalize_msgpack_to_ilp_with_lines(
                &msgpack_batch,
            ) {
                Ok(pair) => pair,
                Err(e) => return self.response_error(task, e),
            };
        // An untimed row takes the batch stamp in its staged body too, so a
        // read inside the transaction places it in time.
        let untimed: Vec<bool> = rows
            .iter()
            .map(|row| match row {
                Value::Object(fields) => !fields.iter().any(|(name, value)| {
                    crate::data::executor::handlers::timeseries::is_time_column(name, ts_time_key)
                        && !matches!(value, Value::Null)
                }),
                _ => false,
            })
            .collect();
        let check_key = (
            task.request.database_id,
            crate::types::TenantId::new(tid),
            collection.to_string(),
        );
        if self
            .judged_doc_config(&check_key)
            .is_some_and(|c| !c.check_constraints.is_empty())
        {
            let parsed = match crate::engine::timeseries::ilp::parse_batch(&ilp_text) {
                Ok(p) => p,
                Err(e) => {
                    return self.response_error(
                        task,
                        ErrorCode::DataException {
                            detail: format!("timeseries normalize parse failed: {e}"),
                        },
                    );
                }
            };
            if let Err(e) = self.check_timeseries_ilp_constraints(
                task.request.database_id.as_u64(),
                tid,
                collection,
                parsed.lines(),
                ts_time_key,
                now_ms,
            ) {
                return self.response_error(task, e);
            }
        }
        // A row the preview rejects is not staged: the statement reports it.
        let target = preview_target(&stage);
        let preview = match self.stage_preview(&target, &batch, now_ms) {
            Ok(preview) => preview,
            Err(error) => return self.response_error(task, error),
        };

        let time_column = self.ts_time_column(
            task.request.database_id,
            crate::types::TenantId::new(tid),
            collection,
        );
        let time_kind = self.ts_time_key_kind(
            task.request.database_id,
            crate::types::TenantId::new(tid),
            collection,
        );
        let now_cell = match time_kind.cell_value(now_ms) {
            Ok(cell) => cell,
            Err(error) => {
                return self.response_error(
                    task,
                    ErrorCode::Internal {
                        detail: format!("staged timeseries row time cell {now_ms}: {error}"),
                    },
                );
            }
        };

        let mut staged = 0usize;
        for (row_idx, row) in rows.iter().enumerate() {
            let Some(Some(line_idx)) = line_indices.get(row_idx).copied() else {
                continue;
            };
            if !matches!(row, Value::Object(_)) || !preview.accepts(line_idx) {
                continue;
            }

            let surrogate = match surrogates.get(row_idx).copied() {
                Some(s) => s,
                None => {
                    return self.response_error(
                        task,
                        ErrorCode::Internal {
                            detail: "timeseries insert: missing surrogate for staged row".into(),
                        },
                    );
                }
            };

            let mut row = row.clone();
            if untimed[row_idx]
                && let Value::Object(fields) = &mut row
            {
                fields.retain(|name, _| !name.eq_ignore_ascii_case(&time_column));
                fields.insert(time_column.clone(), now_cell.clone());
            }

            // Typed as a committed row reads it.
            let body = match self.staged_ts_body(
                task.request.database_id,
                crate::types::TenantId::new(tid),
                collection,
                row,
            ) {
                Ok(b) => b,
                Err(e) => return self.response_error(task, e),
            };

            let ctx = StageCtx::new(
                task,
                tid,
                txn_id,
                collection,
                RowIdentity::for_surrogate(surrogate),
                surrogate,
            );
            if let Err(e) = self.stage_put(&ctx, body) {
                return self.response_error(task, e);
            }
            staged += 1;
        }
        self.note_staged_ingest_now(task, tid, txn_id, collection, surrogates, now_ms);
        self.note_stage_preview(&target, preview.schema);
        self.stage_ts_count_response(task, staged, preview.rejected)
    }
}

#[cfg(test)]
mod tests {
    use std::collections::HashMap;

    use nodedb_types::{DatabaseId, RlsWriteCheck, TenantId};

    use super::*;
    use crate::bridge::envelope::Status;
    use crate::data::executor::core_loop::tests::{make_core_with_dir, make_default_task};
    use crate::data::executor::handlers::transaction::overlay::Staged;

    const TID: u64 = 1;

    #[test]
    fn msgpack_stage_aligns_preview_indices_across_empty_and_time_only_rows() {
        let dir = tempfile::tempdir().expect("tempdir");
        let (mut core, _tx, _rx) = make_core_with_dir(dir.path());
        let txn_id = TxnId::new(17);
        let mut req = make_default_task().request;
        req.txn_id = Some(txn_id);
        let task = ExecutionTask::new(req);

        // First batch establishes integer type for `val` in the preview schema chain.
        let seed_rows = Value::Array(vec![Value::Object(HashMap::from([
            ("ts".to_string(), Value::Integer(1_000)),
            ("val".to_string(), Value::Integer(1)),
        ]))]);
        let seed_payload = nodedb_types::value_to_msgpack(&seed_rows).expect("seed payload");
        let seed_resp = core.stage_timeseries_insert(StageTimeseriesInsertParams {
            task: &task,
            tid: TID,
            txn_id,
            collection: "metrics",
            payload: &seed_payload,
            surrogates: &[Surrogate::new(1)],
            format: "msgpack",
            rls_write_check: &RlsWriteCheck::NoPolicyApplies,
        });
        assert_eq!(seed_resp.status, Status::Ok, "{:?}", seed_resp.error_code);

        // Second batch contains:
        //   idx 0: empty map {} (skips ILP emission)
        //   idx 1: valid row (ILP line 0 -> accepted)
        //   idx 2: time-only + null field (skips ILP emission)
        //   idx 3: type-mismatch string for `val` (ILP line 1 -> rejected by preview)
        //   idx 4: valid row (ILP line 2 -> accepted)
        let batch_rows = Value::Array(vec![
            Value::Object(HashMap::new()),
            Value::Object(HashMap::from([
                ("ts".to_string(), Value::Integer(2_000)),
                ("val".to_string(), Value::Integer(10)),
            ])),
            Value::Object(HashMap::from([
                ("ts".to_string(), Value::Integer(2_500)),
                ("val".to_string(), Value::Null),
            ])),
            Value::Object(HashMap::from([
                ("ts".to_string(), Value::Integer(3_000)),
                ("val".to_string(), Value::String("bad".into())),
            ])),
            Value::Object(HashMap::from([
                ("ts".to_string(), Value::Integer(4_000)),
                ("val".to_string(), Value::Integer(20)),
            ])),
        ]);
        let batch_payload = nodedb_types::value_to_msgpack(&batch_rows).expect("batch payload");
        let surrogates = [
            Surrogate::new(10),
            Surrogate::new(11),
            Surrogate::new(12),
            Surrogate::new(13),
            Surrogate::new(14),
        ];
        let resp = core.stage_timeseries_insert(StageTimeseriesInsertParams {
            task: &task,
            tid: TID,
            txn_id,
            collection: "metrics",
            payload: &batch_payload,
            surrogates: &surrogates,
            format: "msgpack",
            rls_write_check: &RlsWriteCheck::NoPolicyApplies,
        });
        assert_eq!(resp.status, Status::Ok, "{:?}", resp.error_code);
        let counts: serde_json::Value =
            nodedb_types::json_from_msgpack(resp.payload.as_bytes()).expect("counts");
        assert_eq!(counts["affected"], serde_json::json!(2));
        assert_eq!(counts["rejected"], serde_json::json!(1));

        let coll_key = (
            DatabaseId::DEFAULT,
            TenantId::new(TID),
            "metrics".to_string(),
        );
        let overlay = core.txn_overlays.get(&txn_id).expect("overlay");
        assert!(
            overlay.get(&coll_key, 10).unwrap().is_none(),
            "empty map skipped"
        );
        assert!(
            overlay.get(&coll_key, 12).unwrap().is_none(),
            "time-only/null skipped"
        );
        assert!(
            overlay.get(&coll_key, 13).unwrap().is_none(),
            "preview-rejected row skipped"
        );

        for (surrogate, expected_val) in [(11u32, 10i64), (14u32, 20i64)] {
            let Some(Staged::Put(bytes)) = overlay
                .get(&coll_key, surrogate)
                .unwrap()
                .as_deref()
                .cloned()
            else {
                panic!("surrogate {surrogate} must be staged");
            };
            let Value::Object(row) = nodedb_types::decode_object(&bytes).expect("row") else {
                panic!("a staged row is an object");
            };
            assert_eq!(
                row.get("val"),
                Some(&Value::Integer(expected_val)),
                "{row:?}"
            );
        }
    }

    #[test]
    fn msgpack_stage_stamps_an_untimed_row_so_the_transaction_reads_it() {
        let dir = tempfile::tempdir().expect("tempdir");
        let (mut core, _tx, _rx) = make_core_with_dir(dir.path());
        core.epoch_system_ms = Some(1_700_000_000_123);
        let txn_id = TxnId::new(18);
        let mut req = make_default_task().request;
        req.txn_id = Some(txn_id);
        let task = ExecutionTask::new(req);

        let rows = Value::Array(vec![Value::Object(HashMap::from([(
            "val".to_string(),
            Value::Integer(7),
        )]))]);
        let payload = nodedb_types::value_to_msgpack(&rows).expect("payload");
        let resp = core.stage_timeseries_insert(StageTimeseriesInsertParams {
            task: &task,
            tid: TID,
            txn_id,
            collection: "metrics",
            payload: &payload,
            surrogates: &[Surrogate::new(20)],
            format: "msgpack",
            rls_write_check: &RlsWriteCheck::NoPolicyApplies,
        });
        assert_eq!(resp.status, Status::Ok, "{:?}", resp.error_code);

        let time_column = core.ts_time_column(DatabaseId::DEFAULT, TenantId::new(TID), "metrics");
        let coll_key = (
            DatabaseId::DEFAULT,
            TenantId::new(TID),
            "metrics".to_string(),
        );
        let overlay = core.txn_overlays.get(&txn_id).expect("overlay");
        let Some(Staged::Put(bytes)) = overlay.get(&coll_key, 20).unwrap().as_deref().cloned()
        else {
            panic!("the untimed row must be staged");
        };
        let Value::Object(row) = nodedb_types::decode_object(&bytes).expect("row") else {
            panic!("a staged row is an object");
        };
        assert_eq!(row.get("val"), Some(&Value::Integer(7)));
        assert_eq!(
            row.get(&time_column),
            Some(&Value::Integer(1_700_000_000_123)),
            "{row:?}"
        );
    }
}
