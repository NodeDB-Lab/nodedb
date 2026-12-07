// SPDX-License-Identifier: BUSL-1.1

//! Statement-time row-level-security enforcement for the columnar family's
//! staged writes.
//!
//! Staging is where an in-transaction statement's row image is produced and
//! made visible, so it is where the write policy has to decide it — the same
//! rule the document and key-value staging paths follow. COMMIT replay gates
//! the durable apply as well, and that stays: this is defence in depth, not a
//! replacement. What it adds is that a statement whose image the policy refuses
//! fails AT THE STATEMENT rather than reporting `{"affected": N}` and exposing
//! the refused row to the transaction's own reads until COMMIT fails.
//!
//! Every helper here decides the WHOLE set before the caller mutates any
//! overlay, so a refusal leaves the overlay exactly as it was.

use nodedb_physical::physical_plan::UpdateValue;
use nodedb_types::Surrogate;
use nodedb_types::columnar::ColumnarSchema;
use nodedb_types::value::Value;

use crate::bridge::envelope::{ErrorCode, Response};
use crate::data::executor::core_loop::CoreLoop;
use crate::data::executor::handlers::columnar_write::{ndb_field_to_value, row_values_to_object};
use crate::data::executor::handlers::rls_write_gate::admit_columnar_row;
use crate::data::executor::handlers::transaction::overlay::{Staged, decode_staged_row};
use crate::data::executor::handlers::upsert::apply_on_conflict_updates;
use crate::data::executor::task::ExecutionTask;
use crate::types::{TenantId, TxnId};

impl CoreLoop {
    /// Decide a set of schema-ordered columnar rows against the compiled write
    /// policy.
    pub(super) fn stage_admit_columnar_rows<'a>(
        &self,
        task: &ExecutionTask,
        rls_write_check: &nodedb_types::RlsWriteCheck,
        rows: impl IntoIterator<Item = &'a [Value]>,
        schema: &ColumnarSchema,
        tid: u64,
        collection: &str,
    ) -> Result<(), Response> {
        if matches!(
            rls_write_check.decision(),
            nodedb_types::WriteGateDecision::AdmitAll
        ) {
            return Ok(());
        }
        for row in rows {
            if let Err(error) = admit_columnar_row(
                rls_write_check,
                row,
                schema,
                tid,
                collection,
                &self.crs_context(),
            ) {
                return Err(self.response_error(task, error));
            }
        }
        Ok(())
    }

    /// Read any live prior row for `pk_bytes` under `BASE ∪ OVERLAY`.
    pub(super) fn staged_columnar_prior_row(
        &self,
        txn_id: TxnId,
        engine_key: &(nodedb_types::DatabaseId, TenantId, String),
        surrogate: Surrogate,
        pk_bytes: &[u8],
    ) -> Result<Option<Vec<Value>>, ErrorCode> {
        let staged = self
            .staged_row(txn_id, engine_key, surrogate.0)
            .map_err(ErrorCode::from)?;
        match staged {
            Some(Staged::Tombstone) => Ok(None),
            Some(Staged::Put(body)) => Ok(decode_staged_row(&body)),
            None if !self.stage_base_visible(txn_id, engine_key) => Ok(None),
            None => self
                .read_columnar_row_by_pk(engine_key, pk_bytes)
                .map_err(ErrorCode::from),
        }
    }

    /// Merge incoming `values` with `prior` under `on_conflict_updates`.
    pub(super) fn merge_staged_columnar_image(
        &self,
        engine_key: &(nodedb_types::DatabaseId, TenantId, String),
        schema: &ColumnarSchema,
        prior: Option<&[Value]>,
        values: Vec<Value>,
        on_conflict_updates: &[(String, UpdateValue)],
    ) -> Result<Vec<Value>, ErrorCode> {
        if on_conflict_updates.is_empty() {
            return Ok(values);
        }
        let Some(prior) = prior else {
            return Ok(values);
        };

        let existing = row_values_to_object(schema, prior);
        let excluded = row_values_to_object(schema, &values);
        let merged = apply_on_conflict_updates(
            existing,
            &excluded,
            on_conflict_updates,
            &self.crs_context(),
        )
        .map_err(ErrorCode::from)?;
        let Value::Object(merged) = merged else {
            return Err(ErrorCode::Internal {
                detail: "merged ON CONFLICT value was not an object".into(),
            });
        };
        let mut merged = schema
            .columns
            .iter()
            .map(|col| ndb_field_to_value(merged.get(&col.name), col))
            .collect::<Result<Vec<Value>, crate::Error>>()
            .map_err(ErrorCode::from)?;
        // The merged row is a new version: it carries this insert's stamp,
        // never the prior row's.
        crate::data::executor::handlers::columnar_write::keep_fresh_system_stamp(
            schema,
            &values,
            &mut merged,
        );
        crate::data::executor::ingest_valid_time::check_merged_interval(
            &engine_key.2,
            schema,
            &merged,
        )
        .map_err(|e| ErrorCode::from(crate::Error::from(e)))?;
        Ok(merged)
    }
}
