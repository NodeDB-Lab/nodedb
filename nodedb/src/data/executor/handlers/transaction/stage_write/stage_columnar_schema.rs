// SPDX-License-Identifier: BUSL-1.1

//! The schema a transaction's staged columnar DML lays its rows out in.
//!
//! It is the live engine's schema, then each column the transaction added
//! and has not committed. No live engine holds such a column, so a
//! ROLLBACK leaves no trace of it.

use nodedb_types::columnar::ColumnarSchema;
use nodedb_types::value::Value;
use nodedb_types::{
    DatabaseId, RlsWriteCheck, RowIdentity, Surrogate, WriteGateDecision, value_to_pk_string,
};

use crate::bridge::envelope::{ErrorCode, Response};
use crate::data::executor::core_loop::CoreLoop;
use crate::data::executor::task::ExecutionTask;
use crate::types::{TenantId, TxnId};

/// Arguments for [`CoreLoop::stage_admit_displaced_columnar_pks`].
pub(super) struct StageDisplacedPkCheck<'a> {
    pub task: &'a ExecutionTask,
    pub rls_write_check: &'a RlsWriteCheck,
    pub txn_id: TxnId,
    pub coll_key: &'a (DatabaseId, TenantId, String),
    pub schema: &'a ColumnarSchema,
    pub base_rows: &'a [(u32, Vec<Value>)],
    pub new_rows: &'a [(u32, Vec<Value>)],
    pub tid: u64,
    pub collection: &'a str,
}

impl CoreLoop {
    /// Fetch transaction `txn_id`'s staged-row schema for `collection`,
    /// enforcing the same PRIMARY KEY requirement the durable columnar
    /// mutation handlers enforce (`execute_columnar_update` /
    /// `execute_columnar_delete`). A no-PK columnar UPDATE/DELETE fails at
    /// the statement inside a transaction, as it fails in autocommit and at
    /// COMMIT replay.
    pub(super) fn columnar_engine_schema(
        &self,
        task: &ExecutionTask,
        tid: u64,
        txn_id: TxnId,
        collection: &str,
    ) -> Result<ColumnarSchema, Response> {
        let engine_key = (
            task.request.database_id,
            TenantId::new(tid),
            collection.to_string(),
        );
        let schema = match self.columnar_txn_schema(&engine_key, Some(txn_id)) {
            Ok(Some(schema)) => schema,
            Ok(None) => {
                return Err(self.response_error(
                    task,
                    ErrorCode::Internal {
                        detail: format!("columnar engine not found for collection '{collection}'"),
                    },
                ));
            }
            Err(e) => return Err(self.response_error(task, e)),
        };
        if !schema.columns.iter().any(|c| c.primary_key) {
            return Err(self.response_error(
                task,
                ErrorCode::Internal {
                    detail: "columnar UPDATE/DELETE requires a PRIMARY KEY column".into(),
                },
            ));
        }
        Ok(schema)
    }
}

/// The key bytes of a staged row laid out in `schema`, the transaction's
/// staged-row schema, as `engine` keys its rows.
///
/// `schema` is the engine's schema followed by the transaction's pending
/// columns. A schema narrower than the engine's is an internal error.
pub(super) fn staged_row_pk(
    engine: &nodedb_columnar::MutationEngine,
    schema: &ColumnarSchema,
    values: &[nodedb_types::Value],
) -> Result<Vec<u8>, ErrorCode> {
    let width = engine.schema().columns.len();
    let trailing = schema
        .columns
        .len()
        .checked_sub(width)
        .ok_or_else(|| ErrorCode::Internal {
            detail: format!(
                "columnar insert: the staged-row schema holds {} columns, fewer than the \
                     engine's {width}",
                schema.columns.len()
            ),
        })?;
    engine
        .encode_pk_from_extended_row(values, trailing)
        .map_err(|e| ErrorCode::Internal {
            detail: format!("columnar insert: pk encode failed: {e}"),
        })
}

/// The client identity of a columnar row: the value of a single-column
/// primary key when it stringifies, else the decimal surrogate. A composite
/// key has no one-value string form, so its row takes the surrogate.
pub(super) fn columnar_row_identity(
    schema: &ColumnarSchema,
    row: &[Value],
    surrogate: u32,
) -> RowIdentity {
    let mut key_columns = schema
        .columns
        .iter()
        .enumerate()
        .filter(|(_, c)| c.primary_key);
    let single = match (key_columns.next(), key_columns.next()) {
        (Some((idx, _)), None) => Some(idx),
        _ => None,
    };
    single
        .and_then(|idx| row.get(idx))
        .and_then(value_to_pk_string)
        .map(RowIdentity::from_user_key)
        .unwrap_or_else(|| RowIdentity::for_surrogate(Surrogate::new(surrogate)))
}

impl CoreLoop {
    /// Admit any live base/staged row displaced when an `UPDATE` changes a
    /// row's primary key.
    pub(super) fn stage_admit_displaced_columnar_pks(
        &self,
        params: StageDisplacedPkCheck<'_>,
    ) -> Result<(), Response> {
        let StageDisplacedPkCheck {
            task,
            rls_write_check,
            txn_id,
            coll_key,
            schema,
            base_rows,
            new_rows,
            tid,
            collection,
        } = params;
        if matches!(rls_write_check.decision(), WriteGateDecision::AdmitAll) {
            return Ok(());
        }
        let Some(engine) = self.columnar_engines.get(coll_key) else {
            return Ok(());
        };
        let mut displaced = Vec::new();
        for ((_, old_row), (_, new_row)) in base_rows.iter().zip(new_rows) {
            let old_pk =
                staged_row_pk(engine, schema, old_row).map_err(|e| self.response_error(task, e))?;
            let new_pk =
                staged_row_pk(engine, schema, new_row).map_err(|e| self.response_error(task, e))?;
            if new_pk != old_pk {
                match self.staged_columnar_prior_row(txn_id, coll_key, Surrogate::ZERO, &new_pk) {
                    Ok(Some(row)) => displaced.push(row),
                    Ok(None) => {}
                    Err(e) => return Err(self.response_error(task, e)),
                }
            }
        }
        self.stage_admit_columnar_rows(
            task,
            rls_write_check,
            displaced.iter().map(Vec::as_slice),
            schema,
            tid,
            collection,
        )
    }
}
