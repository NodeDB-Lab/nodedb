// SPDX-License-Identifier: BUSL-1.1

//! The schema a transaction's staged columnar DML lays its rows out in.
//!
//! It is the live engine's schema, then each column the transaction added
//! and has not committed. No live engine holds such a column, so a
//! ROLLBACK leaves no trace of it.

use nodedb_types::columnar::ColumnarSchema;

use crate::bridge::envelope::{ErrorCode, Response};
use crate::data::executor::core_loop::CoreLoop;
use crate::data::executor::task::ExecutionTask;
use crate::types::{TenantId, TxnId};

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
