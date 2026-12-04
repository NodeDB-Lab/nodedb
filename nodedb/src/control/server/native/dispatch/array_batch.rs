// SPDX-License-Identifier: BUSL-1.1

//! Native transport for `ArrayPutBatch`: decode the columnar cells and hand
//! them to the shared array bulk-load core, which checks, chunks and
//! dispatches them as `COPY <array> FROM STDIN` does. The frame cap bounds
//! one request.
//!
//! Inside a transaction block the request stages into the caller's
//! transaction; outside one it runs in an implicit transaction that commits
//! atomically at the end, so a bad cell rolls back the batch and commits
//! 0 cells.
//!
//! As for the edge batch opcodes, the tenant quota is checked first, and a
//! configured `max_batch_size` caps the cells of one request.

use nodedb_types::protocol::{ArrayPutBatch, NativeResponse, TextFields};

use crate::control::server::shared::ddl::DdlResult;
use crate::control::server::shared::ddl::neutral::collection::copy_from::{
    ArrayLoadCtx, ArrayLoader, LoadInput, run_array_load_in_txn,
};
use crate::control::server::shared::session::DmlTxnCtx;

use super::batch_admission::{batch_size_refusal, decode_batch};
use super::sql_planned::{autocommit_sync_database, mirror_confirmed};
use super::{DispatchCtx, ddl_result_to_native, error_to_native};

/// The cells of `batch`: the length of its longest column. A batch whose
/// columns differ in length counts its longest, and the load refuses it.
fn cell_count(batch: &ArrayPutBatch) -> usize {
    batch
        .dims
        .iter()
        .chain(&batch.attrs)
        .map(Vec::len)
        .max()
        .unwrap_or(0)
}

/// Load the request's cells into the array `collection` names. Answers the
/// row count as a `COPY` status.
pub(crate) async fn handle_array_put_batch(
    ctx: &DispatchCtx<'_>,
    seq: u64,
    fields: &TextFields,
) -> NativeResponse {
    let (array, batch) = match decode_batch::<ArrayPutBatch>(ctx, "ArrayPutBatch", seq, fields) {
        Ok(decoded) => decoded,
        Err(response) => return *response,
    };
    if let Some(refusal) = batch_size_refusal(ctx, seq, "max_batch_size(cells)", cell_count(&batch))
    {
        return refusal;
    }
    if ctx.sessions.is_read_only_transaction(ctx.peer_addr) {
        return error_to_native(
            seq,
            &crate::Error::ReadOnlyTransaction {
                statement: "INSERT INTO ARRAY".to_owned(),
            },
        );
    }
    let txn_ctx = DmlTxnCtx {
        sessions: ctx.sessions,
        session_id: ctx.peer_addr.into(),
    };
    let load = ArrayLoadCtx {
        state: ctx.state,
        identity: ctx.identity,
        database_id: ctx.database_id(),
        txn_ctx: &txn_ctx,
    };
    let _request = ctx.state.tenant_request_guard(ctx.tenant_id());
    let mut state = (array, &batch);
    let result = run_array_load_in_txn(&load, &mut state, |(array, batch), load_ctx| {
        Box::pin(async move {
            let mut loader = ArrayLoader::open(load_ctx, array, LoadInput::Cells)?;
            loader
                .feed_cells(load_ctx, &batch.dims, &batch.attrs)
                .await?;
            loader.finish(load_ctx).await
        })
    })
    .await
    .map(|rows| {
        vec![DdlResult::Status {
            command: "COPY".to_string(),
            rows_affected: Some(rows),
        }]
    });
    let sync_database = autocommit_sync_database(ctx);
    mirror_confirmed(ctx, seq, sync_database, ddl_result_to_native(seq, result)).await
}

#[cfg(test)]
mod tests {
    use nodedb_types::Value;

    use super::*;

    fn column(len: usize) -> Vec<Value> {
        vec![Value::Integer(0); len]
    }

    #[test]
    fn a_batch_counts_the_cells_of_its_columns() {
        let batch = ArrayPutBatch {
            dims: vec![column(3), column(3)],
            attrs: vec![column(3)],
        };
        assert_eq!(cell_count(&batch), 3);
    }

    #[test]
    fn a_short_first_column_cannot_hide_a_long_one_from_the_cap() {
        let batch = ArrayPutBatch {
            dims: vec![column(1)],
            attrs: vec![column(500)],
        };
        assert_eq!(cell_count(&batch), 500);
    }

    #[test]
    fn a_batch_without_columns_counts_no_cells() {
        let batch = ArrayPutBatch {
            dims: vec![],
            attrs: vec![],
        };
        assert_eq!(cell_count(&batch), 0);
    }
}
