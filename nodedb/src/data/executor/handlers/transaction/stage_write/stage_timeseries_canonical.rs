// SPDX-License-Identifier: BUSL-1.1

//! Statement-time staging of a canonical line-protocol batch: the
//! `ilp-msgpack` list of lines, one surrogate token per line.
//!
//! The whole batch is parsed, route-checked, decided by the write policy and
//! prevalidated before any overlay entry is written. A cap failure part way
//! rewinds the overlay, so same-transaction reads never see a partial batch.

use std::collections::HashMap;

use nodedb_types::RowIdentity;
use nodedb_types::value::Value;

use super::context::StageCtx;
use super::stage_timeseries::CanonicalIlpStage;
use super::stage_timeseries_ilp::PreviewTarget;
use crate::bridge::envelope::{ErrorCode, Response};
use crate::data::executor::core_loop::CoreLoop;
use crate::data::executor::handlers::timeseries::ParsedTsBatch;

impl CoreLoop {
    /// Stage a canonical line list. `batch` is the admitted parse of the
    /// statement's payload, and the preview stamps from it.
    pub(super) fn stage_canonical_ilp_rows(
        &mut self,
        args: CanonicalIlpStage<'_>,
        batch: &ParsedTsBatch<'_>,
    ) -> Response {
        let CanonicalIlpStage {
            task,
            tid,
            txn_id,
            collection,
            payload,
            surrogates,
            rls_write_check,
        } = args;
        let lines: Vec<String> = match zerompk::from_msgpack::<Vec<String>>(payload) {
            Ok(lines) if !lines.is_empty() => lines,
            Ok(_) => {
                return self.response_error(
                    task,
                    ErrorCode::RejectedPrevalidation {
                        reason: "empty canonical ILP payload".into(),
                    },
                );
            }
            Err(error) => {
                return self.response_error(
                    task,
                    ErrorCode::RejectedPrevalidation {
                        reason: format!("invalid canonical ILP payload: {error}"),
                    },
                );
            }
        };
        let canonical = match zerompk::to_msgpack_vec(&lines) {
            Ok(bytes) => bytes,
            Err(error) => {
                return self.response_error(
                    task,
                    ErrorCode::Internal {
                        detail: format!("canonical ILP payload re-encode failed: {error}"),
                    },
                );
            }
        };
        if canonical != payload || lines.len() != surrogates.len() {
            return self.response_error(
                task,
                ErrorCode::RejectedPrevalidation {
                    reason: "canonical ILP row/token mismatch".into(),
                },
            );
        }

        // Parse and route-check the complete batch before either admission or
        // overlay mutation. Joining is safe after the physical-line rejection
        // and retains each original canonical row as exactly one parser line.
        if lines
            .iter()
            .any(|line| line.contains('\n') || line.contains('\r'))
        {
            return self.response_error(
                task,
                ErrorCode::RejectedPrevalidation {
                    reason: "canonical ILP payload contains multiple physical lines".into(),
                },
            );
        }
        let grouped_source = lines.join("\n");
        let parsed = match crate::engine::timeseries::ilp::parse_batch(&grouped_source) {
            Ok(parsed) if parsed.lines().len() == lines.len() => parsed,
            _ => {
                return self.response_error(
                    task,
                    ErrorCode::RejectedPrevalidation {
                        reason: "invalid canonical ILP row".into(),
                    },
                );
            }
        };
        if parsed
            .lines()
            .iter()
            .any(|row| row.measurement.as_ref() != collection)
        {
            return self.response_error(
                task,
                ErrorCode::RejectedPrevalidation {
                    reason: "canonical ILP measurement does not match routed collection".into(),
                },
            );
        }
        let now_ms = self.ingest_stamp_ms();
        // The write policy decides the parsed lines, through the very same
        // helper the Data-Plane ingest gate uses, so the statement-time
        // decision and the COMMIT-time one are made on a byte-identical image.
        // It runs before prevalidation and before any overlay mutation, so a
        // refusal leaves nothing behind.
        let ts_time_key = self.declared_ts_time_key(
            task.request.database_id,
            crate::types::TenantId::new(tid),
            collection,
        );
        if let Err(error) = crate::data::executor::handlers::timeseries::admit_ilp_lines(
            rls_write_check,
            parsed.lines(),
            ts_time_key,
            now_ms,
            tid,
            collection,
            &self.crs_context(),
        ) {
            return self.response_error(task, error);
        }
        if let Err(error) = self.check_timeseries_ilp_constraints(
            task.request.database_id.as_u64(),
            tid,
            collection,
            parsed.lines(),
            ts_time_key,
            now_ms,
        ) {
            return self.response_error(task, error);
        }

        if let Err(error) = self.prevalidate_deferred_ilp_ingest(
            task,
            crate::types::TenantId::new(tid),
            collection,
            parsed.lines(),
        ) {
            return self.response_error(task, error);
        }
        let target = PreviewTarget {
            task,
            tid,
            txn_id,
            collection,
        };
        let preview = match self.stage_preview(&target, batch, now_ms) {
            Ok(preview) => preview,
            Err(error) => return self.response_error(task, error),
        };

        // A staged row is read back by name, so the line's timestamp must be
        // keyed under the collection's own time column — the same name the
        // base scan and the overlay merge resolve — and typed by that
        // column's kind, so a predicate literal coerced for the column
        // compares against the staged cell exactly as against a base cell.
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

        // Encode every row before mutating an overlay.
        let mut images = Vec::with_capacity(lines.len());
        for row in parsed.lines() {
            let mut object = HashMap::new();
            for (name, value) in &row.tags {
                object.insert(name.to_string(), Value::String(value.to_string()));
            }
            for (name, value) in &row.fields {
                let value = match value {
                    crate::engine::timeseries::ilp::FieldValue::Float(value) => {
                        Value::Float(*value)
                    }
                    crate::engine::timeseries::ilp::FieldValue::Int(value) => {
                        Value::Integer(*value)
                    }
                    // Overlay values are only scan-visible staging data; preserve
                    // a u64 outside Value's signed range as text. Base apply uses
                    // the untouched raw ILP line and retains the real unsigned value.
                    crate::engine::timeseries::ilp::FieldValue::UInt(value) => {
                        Value::String(value.to_string())
                    }
                    crate::engine::timeseries::ilp::FieldValue::Str(value) => {
                        Value::String(value.to_string())
                    }
                    crate::engine::timeseries::ilp::FieldValue::Bool(value) => Value::Bool(*value),
                };
                object.insert(name.to_string(), value);
            }
            // An untimed line takes the batch stamp, as COMMIT installs it.
            let millis = row.timestamp_ns.map_or(now_ms, |ns| ns / 1_000_000);
            let cell = match time_kind.cell_value(millis) {
                Ok(cell) => cell,
                Err(error) => {
                    return self.response_error(
                        task,
                        ErrorCode::Internal {
                            detail: format!(
                                "canonical ILP overlay row time cell {millis}: {error}"
                            ),
                        },
                    );
                }
            };
            if row.timestamp_ns.is_some() {
                object.insert(time_column.clone(), cell);
            } else {
                object.entry(time_column.clone()).or_insert(cell);
            }
            images.push(Value::Object(object));
        }

        let mut encoded_rows = Vec::with_capacity(images.len());
        for image in images {
            // Typed as a committed row reads it.
            let body = match self.staged_ts_body(
                task.request.database_id,
                crate::types::TenantId::new(tid),
                collection,
                image,
            ) {
                Ok(body) => body,
                Err(error) => return self.response_error(task, error),
            };
            encoded_rows.push(body);
        }
        // `stage_put` mutates one row at a time. Preserve the complete
        // preimage so a later cap failure cannot expose a partial ILP batch to
        // same-transaction reads or Calvin resolve.
        let prior_marker = self
            .txn_overlays
            .get(&txn_id)
            .map(|overlay| overlay.journal_len());
        let accepted = surrogates.iter().copied().zip(encoded_rows).enumerate();
        for (_, (surrogate, body)) in accepted.filter(|(line, _)| preview.accepts(*line)) {
            let ctx = StageCtx::new(
                task,
                tid,
                txn_id,
                collection,
                RowIdentity::for_surrogate(surrogate),
                surrogate,
            );
            if let Err(error) = self.stage_put(&ctx, body) {
                // A rollback error leaves the overlay unusable, and the
                // transaction can only roll back: it outranks the stage error.
                if let Err(rollback) = self.rollback_canonical_ilp_stage(txn_id, prior_marker) {
                    return self.response_error(task, rollback);
                }
                return self.response_error(task, error);
            }
        }
        self.note_staged_ingest_now(task, tid, txn_id, collection, surrogates, now_ms);
        let rejected = preview.rejected;
        self.note_stage_preview(&target, preview.schema);
        self.stage_ts_count_response(task, lines.len().saturating_sub(rejected), rejected)
    }
}

#[cfg(test)]
#[path = "stage_timeseries_canonical_tests.rs"]
mod tests;
